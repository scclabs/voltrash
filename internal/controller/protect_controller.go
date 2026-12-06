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
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/controller"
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
	MaxConcurrentReconciles int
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
			deleted, err := deleteWithPreconditions(ctx, r.Client, pvc, true)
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

	// Verify the PV is actually bound to this exact PVC before modifying it,
	// preventing cross-claim or stale-reference manipulation.
	if !pvBoundToClaim(pv, pvc) {
		if pv.Status.Phase != corev1.VolumeBound &&
			(pv.Spec.ClaimRef == nil || (pv.Spec.ClaimRef.Namespace == pvc.Namespace && pv.Spec.ClaimRef.Name == pvc.Name && pv.Spec.ClaimRef.UID == pvc.UID)) {
			return ctrl.Result{RequeueAfter: 500 * time.Millisecond}, nil
		}
		return ctrl.Result{}, nil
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
	deleted, err := deleteWithPreconditions(ctx, r.Client, pvc, true)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleted {
		log.Info("Deleted expired legacy trashed PersistentVolumeClaim", "name", pvc.Name, "namespace", pvc.Namespace, "volume", pv.Name)
	}
	return ctrl.Result{}, nil
}

func pvBoundToClaim(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) bool {
	return pv.Status.Phase == corev1.VolumeBound &&
		pv.Spec.ClaimRef != nil &&
		pv.Spec.ClaimRef.Namespace == pvc.Namespace &&
		pv.Spec.ClaimRef.Name == pvc.Name &&
		pv.Spec.ClaimRef.UID == pvc.UID
}

// managePV switches a Delete PV to Retain and records the namespace UID of its
// claim. It is idempotent and only patches when something changed.
func (r *ProtectReconciler) managePV(ctx context.Context, pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, ns *corev1.Namespace) error {
	if trash.IsTrashed(pv.Labels) {
		return nil
	}
	wasManaged := trash.IsManaged(pv.Labels)
	needsPolicy := pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain
	needsOrigPolicy := !wasManaged || pv.Annotations[trash.AnnotationOriginalReclaimPolicy] == ""
	needsNSUID := pv.Annotations[trash.AnnotationNamespaceUID] != string(ns.UID)
	if wasManaged && !needsPolicy && !needsOrigPolicy && !needsNSUID {
		return nil
	}

	orig := pv.DeepCopy()
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}
	if !wasManaged || needsPolicy {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		pv.Labels[trash.LabelManaged] = trash.ValueTrue
	}
	if needsOrigPolicy {
		pv.Annotations[trash.AnnotationOriginalReclaimPolicy] = string(corev1.PersistentVolumeReclaimDelete)
	}
	pv.Annotations[trash.AnnotationNamespaceUID] = string(ns.UID)
	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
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
	orig := pv.DeepCopy()
	pv.Spec.PersistentVolumeReclaimPolicy = trash.OriginalReclaimPolicy(pv.Annotations)
	delete(pv.Labels, trash.LabelManaged)
	delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)
	delete(pv.Annotations, trash.AnnotationNamespaceUID)
	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
		return err
	}
	log.Info("Removed trash protection from PersistentVolume", "name", pv.Name, "claim", pvc.Name, "namespace", pvc.Namespace)
	return nil
}

func (r *ProtectReconciler) migrateLegacyTrashedPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) error {
	log := logf.FromContext(ctx)
	orig := pv.DeepCopy()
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
		if err := patchPV(ctx, r.Client, orig, pv); err != nil {
			return err
		}
	}
	deleted, err := deleteWithPreconditions(ctx, r.Client, pvc, true)
	if err != nil {
		return err
	}
	if deleted {
		log.Info("Deleted legacy trashed PersistentVolumeClaim", "name", pvc.Name, "namespace", pvc.Namespace, "volume", pv.Name)
	}
	return nil
}

func patchPV(ctx context.Context, c client.Client, orig, pv *corev1.PersistentVolume) error {
	return c.Patch(ctx, pv, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

func deleteWithPreconditions(ctx context.Context, c client.Client, obj client.Object, ignoreConflict bool) (bool, error) {
	uid := obj.GetUID()
	rv := obj.GetResourceVersion()
	err := c.Delete(ctx, obj, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	if apierrors.IsNotFound(err) || (ignoreConflict && apierrors.IsConflict(err)) {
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
		pvc := &list.Items[i]
		if !isPVCRelevant(pvc) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: pvc.Namespace,
			Name:      pvc.Name,
		}})
	}
	return out
}

func isPVCRelevant(pvc *corev1.PersistentVolumeClaim) bool {
	if !pvc.DeletionTimestamp.IsZero() {
		return false
	}
	return (pvc.Status.Phase == corev1.ClaimBound && pvc.Spec.VolumeName != "") || trash.IsTrashed(pvc.Labels)
}

func pvcChangedRelevant(oldPVC, newPVC *corev1.PersistentVolumeClaim) bool {
	if oldPVC.Status.Phase != newPVC.Status.Phase ||
		oldPVC.Spec.VolumeName != newPVC.Spec.VolumeName ||
		trash.IsSkipped(oldPVC.Labels) != trash.IsSkipped(newPVC.Labels) ||
		trash.IsTrashed(oldPVC.Labels) != trash.IsTrashed(newPVC.Labels) {
		return true
	}
	if trash.IsTrashed(newPVC.Labels) {
		return oldPVC.Annotations[trash.AnnotationExpireAt] != newPVC.Annotations[trash.AnnotationExpireAt] ||
			oldPVC.Labels[trash.AnnotationExpireAt] != newPVC.Labels[trash.AnnotationExpireAt]
	}
	return false
}

func maxConcurrent(n int) int {
	if n > 0 {
		return n
	}
	return 1
}

// SetupWithManager registers ProtectReconciler with the Manager.
func (r *ProtectReconciler) SetupWithManager(mgr ctrl.Manager) error {
	pvcPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
			return ok && isPVCRelevant(pvc)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 || !newPVC.DeletionTimestamp.IsZero() {
				return false
			}
			if oldPVC.ResourceVersion == newPVC.ResourceVersion {
				return false
			}
			return pvcChangedRelevant(oldPVC, newPVC)
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool {
			pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
			return ok && isPVCRelevant(pvc)
		},
	}

	nsSkipChanged := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion() &&
				trash.IsSkipped(e.ObjectOld.GetLabels()) != trash.IsSkipped(e.ObjectNew.GetLabels())
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolumeClaim{}, builder.WithPredicates(pvcPredicate)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.claimsInNamespace), builder.WithPredicates(nsSkipChanged)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-protect").
		Complete(r)
}
