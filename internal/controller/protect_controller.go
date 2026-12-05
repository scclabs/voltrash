/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/voltrash/internal/trash"
)

// ProtectReconciler proactively switches dynamically provisioned PersistentVolumes
// from Delete to Retain while their PersistentVolumeClaim is Bound, so deleting
// the claim moves the backing volume into the trash instead of hard-deleting it.
type ProtectReconciler struct {
	client.Client
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch

// Reconcile ensures a Bound PVC's backing PersistentVolume is protected (or
// unmanaged when opted out via trash=skip) and migrates legacy trash=true PVCs.
func (r *ProtectReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		// A stale cached object; the newer version triggers another pass.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return res, err
}

func (r *ProtectReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, req.NamespacedName, pvc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		if trash.IsTrashed(pvc.Labels) {
			deleted, err := r.deletePVCWithPreconditions(ctx, pvc)
			if err != nil {
				return ctrl.Result{}, err
			}
			if deleted {
				log.Info("Deleted pending legacy trashed PersistentVolumeClaim", "name", pvc.Name, "namespace", pvc.Namespace)
			}
		}
		return ctrl.Result{}, nil
	}

	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: pvc.Namespace}, ns); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, pv); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	if trash.IsSkipped(pvc.Labels) || trash.IsSkipped(ns.Labels) {
		if err := r.unmanagePV(ctx, pv, pvc); err != nil {
			return ctrl.Result{}, err
		}
	} else if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete || trash.IsManaged(pv.Labels) {
		if err := r.managePV(ctx, pv, pvc, ns); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !trash.IsTrashed(pvc.Labels) {
		return ctrl.Result{}, nil
	}
	if trash.IsManaged(pv.Labels) {
		return ctrl.Result{}, r.migrateLegacyTrashedPVC(ctx, pvc, pv)
	}
	// A legacy trashed PVC whose volume voltrash does not manage (static Retain
	// volume or opted-out namespace) keeps its legacy semantics: it is deleted
	// once its expiry passes.
	if expire, ok := trash.ExpireAt(pvc); ok {
		if wait := time.Until(expire); wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}
	deleted, err := r.deletePVCWithPreconditions(ctx, pvc)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleted {
		log.Info("Deleted expired legacy trashed PersistentVolumeClaim", "name", pvc.Name, "namespace", pvc.Namespace, "volume", pv.Name)
	}
	return ctrl.Result{}, nil
}

// managePV switches a Delete PV to Retain and records the namespace UID of its
// claim. It is idempotent and only writes when something changed.
func (r *ProtectReconciler) managePV(ctx context.Context, pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, ns *corev1.Namespace) error {
	if trash.IsTrashed(pv.Labels) {
		return nil
	}
	wasManaged := trash.IsManaged(pv.Labels)
	if wasManaged && pv.Annotations[trash.AnnotationNamespaceUID] == string(ns.UID) {
		return nil
	}
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}
	if !wasManaged {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		pv.Labels[trash.LabelManaged] = trash.ValueTrue
		pv.Annotations[trash.AnnotationOriginalReclaimPolicy] = string(corev1.PersistentVolumeReclaimDelete)
	}
	pv.Annotations[trash.AnnotationNamespaceUID] = string(ns.UID)
	if err := r.Update(ctx, pv); err != nil {
		return err
	}
	if !wasManaged {
		logf.FromContext(ctx).Info("Protected PersistentVolume", "name", pv.Name, "claim", pvc.Name, "namespace", pvc.Namespace)
	}
	return nil
}

func (r *ProtectReconciler) unmanagePV(ctx context.Context, pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) error {
	if !trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) {
		return nil
	}
	log := logf.FromContext(ctx)
	pv.Spec.PersistentVolumeReclaimPolicy = trash.OriginalReclaimPolicy(pv.Annotations)
	delete(pv.Labels, trash.LabelManaged)
	delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)
	delete(pv.Annotations, trash.AnnotationNamespaceUID)
	if err := r.Update(ctx, pv); err != nil {
		return err
	}
	log.Info("Removed trash protection from PersistentVolume", "name", pv.Name, "claim", pvc.Name, "namespace", pvc.Namespace)
	return nil
}

func (r *ProtectReconciler) migrateLegacyTrashedPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) error {
	log := logf.FromContext(ctx)
	changed := false
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}
	if expire, ok := trash.ExpireAt(pvc); ok && pv.Annotations[trash.AnnotationExpireAt] == "" {
		pv.Annotations[trash.AnnotationExpireAt] = expire.UTC().Format(time.RFC3339)
		changed = true
	}
	if raw := pvc.Annotations[trash.AnnotationTrashedAt]; raw != "" && pv.Annotations[trash.AnnotationTrashedAt] == "" {
		pv.Annotations[trash.AnnotationTrashedAt] = raw
		changed = true
	}
	if changed {
		if err := r.Update(ctx, pv); err != nil {
			return err
		}
	}
	deleted, err := r.deletePVCWithPreconditions(ctx, pvc)
	if err != nil {
		return err
	}
	if deleted {
		log.Info("Deleted legacy trashed PersistentVolumeClaim", "name", pvc.Name, "namespace", pvc.Namespace, "volume", pv.Name)
	}
	return nil
}

func (r *ProtectReconciler) deletePVCWithPreconditions(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (bool, error) {
	err := r.Delete(ctx, pvc, client.Preconditions{UID: &pvc.UID, ResourceVersion: &pvc.ResourceVersion})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (r *ProtectReconciler) claimsInNamespace(ctx context.Context, o client.Object) []reconcile.Request {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, list, client.InNamespace(o.GetName())); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: list.Items[i].Namespace,
			Name:      list.Items[i].Name,
		}})
	}
	return out
}

// SetupWithManager registers ProtectReconciler with the Manager.
func (r *ProtectReconciler) SetupWithManager(mgr ctrl.Manager) error {
	nsSkipChanged := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return trash.IsSkipped(e.ObjectOld.GetLabels()) != trash.IsSkipped(e.ObjectNew.GetLabels())
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolumeClaim{}).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.claimsInNamespace), builder.WithPredicates(nsSkipChanged)).
		Named("voltrash-protect").
		Complete(r)
}
