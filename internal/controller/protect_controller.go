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

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	eventReasonProtected   = "Protected"
	eventReasonUnprotected = "Unprotected"
	eventActionProtect     = "Protect"
	eventActionUnprotect   = "Unprotect"
)

// ProtectReconciler proactively switches dynamically provisioned PersistentVolumes
// from Delete to Retain while Bound, so deleting the claim moves the backing
// volume into the trash instead of hard-deleting it.
type ProtectReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for rare live PVC existence checks
	// when a trash=skip PVC disappears from the label-filtered cache. Falls
	// back to Client when nil (e.g. unit tests).
	APIReader               client.Reader
	Recorder                events.EventRecorder
	MaxConcurrentReconciles int
	IncludeStorageClasses   map[string]struct{}
	ExcludeStorageClasses   map[string]struct{}
	ExcludeNamespaces       map[string]struct{}
	NamespaceSelector       labels.Selector
}

func (r *ProtectReconciler) recordNormal(regarding client.Object, reason, action, note string, args ...any) {
	if r.Recorder == nil || regarding == nil {
		return
	}
	r.Recorder.Eventf(regarding, nil, corev1.EventTypeNormal, reason, action, note, args...)
}

func (r *ProtectReconciler) isStorageClassFiltered(scName string) bool {
	if _, excluded := r.ExcludeStorageClasses[scName]; excluded {
		return true
	}
	if len(r.IncludeStorageClasses) > 0 {
		if _, included := r.IncludeStorageClasses[scName]; !included {
			return true
		}
	}
	return false
}

func (r *ProtectReconciler) isNamespaceExcluded(nsName string) bool {
	_, excluded := r.ExcludeNamespaces[nsName]
	return excluded
}

func (r *ProtectReconciler) isNamespaceSkipped(ns client.Object) bool {
	if ns == nil {
		return false
	}
	if r.isNamespaceExcluded(ns.GetName()) || trash.IsSkipped(ns.GetLabels()) {
		return true
	}
	if r.NamespaceSelector != nil && !r.NamespaceSelector.Empty() {
		return !r.NamespaceSelector.Matches(labels.Set(ns.GetLabels()))
	}
	return false
}

func (r *ProtectReconciler) isPVScopeExcluded(pv *corev1.PersistentVolume) bool {
	if r.isStorageClassFiltered(pv.Spec.StorageClassName) {
		return true
	}
	return pv.Spec.ClaimRef != nil && r.isNamespaceExcluded(pv.Spec.ClaimRef.Namespace)
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

// Reconcile ensures a Bound PersistentVolume is protected (or unmanaged when
// opted out via scope filters or trash=skip on its claim, namespace, or storage class).
func (r *ProtectReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return reconcileWithConflictRetry(ctrl.Result{}, r.reconcile(ctx, req))
}

func (r *ProtectReconciler) reconcile(ctx context.Context, req ctrl.Request) error {
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, req.NamespacedName, pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !pv.DeletionTimestamp.IsZero() ||
		pv.Status.Phase != corev1.VolumeBound ||
		pv.Spec.ClaimRef == nil ||
		pv.Spec.ClaimRef.Namespace == "" ||
		pv.Spec.ClaimRef.Name == "" ||
		trash.IsTrashed(pv.Labels) {
		return nil
	}

	ref := pv.Spec.ClaimRef
	ns := newNamespaceMeta()
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Namespace}, ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !ns.DeletionTimestamp.IsZero() || ns.UID == "" {
		return nil
	}

	skipped := r.isStorageClassFiltered(pv.Spec.StorageClassName) || r.isNamespaceSkipped(ns)
	if !skipped && pv.Spec.StorageClassName != "" {
		sc := newStorageClassMeta()
		err := r.Get(ctx, types.NamespacedName{Name: pv.Spec.StorageClassName}, sc)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil {
			skipped = trash.IsSkipped(sc.Labels)
		}
	}
	if !skipped {
		pvc := newPVCMeta()
		err := r.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, pvc)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil && pvc.UID == ref.UID {
			if !pvc.DeletionTimestamp.IsZero() {
				// Leave terminating claims unchanged so an opted-out claim stays
				// unmanaged while waiting on pvc-protection and an already
				// protected claim is not unexpectedly unmanaged mid-deletion.
				return nil
			}
			skipped = trash.IsSkipped(pvc.Labels)
		}
	}

	if skipped {
		return r.unmanagePV(ctx, pv)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete || trash.IsManaged(pv.Labels) {
		return r.managePV(ctx, pv, ns.UID)
	}
	return nil
}

// managePV switches a Delete PV to Retain and records the namespace UID of its
// claim. It is idempotent and only patches when something changed.
func (r *ProtectReconciler) managePV(ctx context.Context, pv *corev1.PersistentVolume, nsUID types.UID) error {
	if trash.IsTrashed(pv.Labels) {
		return nil
	}
	wasManaged := trash.IsManaged(pv.Labels)
	needsPolicy := pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain
	needsOrigPolicy := !wasManaged || pv.Annotations[trash.AnnotationOriginalReclaimPolicy] == ""
	needsNSUID := pv.Annotations[trash.AnnotationNamespaceUID] != string(nsUID)
	if wasManaged && !needsPolicy && !needsOrigPolicy && !needsNSUID {
		return nil
	}

	patch := pvMergePatch{}
	if !wasManaged || needsPolicy {
		patch.Spec = &pvMergeSpec{
			PersistentVolumeReclaimPolicy: new(corev1.PersistentVolumeReclaimRetain),
		}
		patch.Metadata.Labels = map[string]*string{
			trash.LabelManaged: new(trash.ValueTrue),
		}
	}
	ann := make(map[string]*string, 2)
	if needsOrigPolicy {
		ann[trash.AnnotationOriginalReclaimPolicy] = new(string(corev1.PersistentVolumeReclaimDelete))
	}
	if needsNSUID {
		ann[trash.AnnotationNamespaceUID] = new(string(nsUID))
	}
	if len(ann) > 0 {
		patch.Metadata.Annotations = ann
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	if !wasManaged {
		metrics.RecordOperation(metrics.OpProtect, metrics.ResultSuccess)
		r.recordNormal(updatedPV, eventReasonProtected, eventActionProtect,
			"Protected PersistentVolume with Retain reclaim policy for claim %s/%s",
			pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.Name)
		logf.FromContext(ctx).Info("Protected PersistentVolume",
			"name", pv.Name, "claim", pv.Spec.ClaimRef.Name, "namespace", pv.Spec.ClaimRef.Namespace)
	}
	return nil
}

func (r *ProtectReconciler) unmanagePV(ctx context.Context, pv *corev1.PersistentVolume) error {
	if !trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) {
		return nil
	}
	restoredPolicy := trash.OriginalReclaimPolicy(pv.Annotations)
	patch := pvMergePatch{
		Metadata: pvMergeMetadata{
			Labels: map[string]*string{
				trash.LabelManaged: nil,
			},
			Annotations: map[string]*string{
				trash.AnnotationOriginalReclaimPolicy: nil,
				trash.AnnotationNamespaceUID:          nil,
			},
		},
		Spec: &pvMergeSpec{
			PersistentVolumeReclaimPolicy: new(restoredPolicy),
		},
	}
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	metrics.RecordOperation(metrics.OpUnprotect, metrics.ResultSuccess)
	r.recordNormal(updatedPV, eventReasonUnprotected, eventActionUnprotect,
		"Removed trash protection and restored reclaim policy %s", restoredPolicy)
	logf.FromContext(ctx).Info("Removed trash protection from PersistentVolume",
		"name", pv.Name, "claim", pv.Spec.ClaimRef.Name, "namespace", pv.Spec.ClaimRef.Namespace)
	return nil
}

func pvNeedsProtect(pv *corev1.PersistentVolume) bool {
	if !pv.DeletionTimestamp.IsZero() ||
		pv.Status.Phase != corev1.VolumeBound ||
		pv.Spec.ClaimRef == nil ||
		pv.Spec.ClaimRef.Namespace == "" ||
		pv.Spec.ClaimRef.Name == "" ||
		trash.IsTrashed(pv.Labels) {
		return false
	}
	if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete {
		return true
	}
	return trash.IsManaged(pv.Labels) &&
		(pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
			pv.Annotations[trash.AnnotationOriginalReclaimPolicy] == "" ||
			pv.Annotations[trash.AnnotationNamespaceUID] == "")
}

func (r *ProtectReconciler) pvNeedsProtect(pv *corev1.PersistentVolume) bool {
	if !pv.DeletionTimestamp.IsZero() ||
		pv.Status.Phase != corev1.VolumeBound ||
		pv.Spec.ClaimRef == nil ||
		pv.Spec.ClaimRef.Namespace == "" ||
		pv.Spec.ClaimRef.Name == "" ||
		trash.IsTrashed(pv.Labels) {
		return false
	}
	if r.isPVScopeExcluded(pv) {
		return trash.IsManaged(pv.Labels)
	}
	return pvNeedsProtect(pv)
}

func (r *ProtectReconciler) matchingBoundPVsForClaim(ctx context.Context, ns, name string, uid types.UID) []string {
	list := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, list, client.MatchingFields{IndexPVByClaim: ns + "/" + name}); err != nil {
		return nil
	}
	var out []string
	for i := range list.Items {
		pv := &list.Items[i]
		if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.UID == uid && !trash.IsTrashed(pv.Labels) {
			out = append(out, pv.Name)
		}
	}
	return out
}

func (r *ProtectReconciler) onSkipPVCCreate(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if e.Object == nil || !trash.IsSkipped(e.Object.GetLabels()) {
		return
	}
	for _, pvName := range r.matchingBoundPVsForClaim(ctx, e.Object.GetNamespace(), e.Object.GetName(), e.Object.GetUID()) {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pvName}})
	}
}

// onSkipPVCDelete fires when a PVC leaves the trash=skip label-filtered cache,
// either because the user removed the skip label or because the PVC was deleted.
// A single live metadata lookup distinguishes the two so a deleted skip-PVC is
// never accidentally re-protected before its PV transitions to Released.
func (r *ProtectReconciler) onSkipPVCDelete(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if e.Object == nil {
		return
	}
	pvNames := r.matchingBoundPVsForClaim(ctx, e.Object.GetNamespace(), e.Object.GetName(), e.Object.GetUID())
	if len(pvNames) == 0 {
		return
	}
	live := newPVCMeta()
	err := apiReaderOrClient(r.APIReader, r.Client).Get(ctx, types.NamespacedName{
		Namespace: e.Object.GetNamespace(),
		Name:      e.Object.GetName(),
	}, live)
	if err != nil || live.UID != e.Object.GetUID() || !live.DeletionTimestamp.IsZero() || trash.IsSkipped(live.Labels) {
		return
	}
	for _, pvName := range pvNames {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pvName}})
	}
}

func (r *ProtectReconciler) pvsInNamespace(ctx context.Context, o client.Object) []reconcile.Request {
	list := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, list, client.MatchingFields{IndexPVByClaimNamespace: o.GetName()}); err != nil {
		return nil
	}
	skipped := r.isNamespaceSkipped(o)
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		pv := &list.Items[i]
		if trash.IsTrashed(pv.Labels) {
			continue
		}
		if skipped && !trash.IsManaged(pv.Labels) {
			continue
		}
		if !skipped && (pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || r.isStorageClassFiltered(pv.Spec.StorageClassName)) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: pv.Name}})
	}
	return out
}

func (r *ProtectReconciler) enqueuePVsInStorageClass(
	ctx context.Context,
	scName string,
	skipped bool,
	q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if scName == "" || r.isStorageClassFiltered(scName) {
		return
	}
	list := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, list, client.MatchingFields{IndexPVByStorageClass: scName}); err != nil {
		return
	}
	for i := range list.Items {
		pv := &list.Items[i]
		if trash.IsTrashed(pv.Labels) {
			continue
		}
		if skipped && !trash.IsManaged(pv.Labels) {
			continue
		}
		if !skipped && pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			continue
		}
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pv.Name}})
	}
}

// SetupWithManager registers ProtectReconciler and its PV field indexes with the Manager.
func (r *ProtectReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := setupProtectFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}

	pvPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pv, ok := e.Object.(*corev1.PersistentVolume)
			return ok && r.pvNeedsProtect(pv)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPV, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			newPV, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 || oldPV.ResourceVersion == newPV.ResourceVersion {
				return false
			}
			if !newPV.DeletionTimestamp.IsZero() ||
				newPV.Status.Phase != corev1.VolumeBound ||
				newPV.Spec.ClaimRef == nil ||
				trash.IsTrashed(newPV.Labels) {
				return false
			}
			return r.pvNeedsProtect(newPV) || trash.IsTrashed(oldPV.Labels)
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool {
			pv, ok := e.Object.(*corev1.PersistentVolume)
			return ok && r.pvNeedsProtect(pv)
		},
	}

	skipPVCHandler := handler.Funcs{
		CreateFunc: r.onSkipPVCCreate,
		DeleteFunc: r.onSkipPVCDelete,
	}

	nsSkipPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return r.isNamespaceSkipped(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion() &&
				r.isNamespaceSkipped(e.ObjectOld) != r.isNamespaceSkipped(e.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	scSkipPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return trash.IsSkipped(e.Object.GetLabels())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion() &&
				trash.IsSkipped(e.ObjectOld.GetLabels()) != trash.IsSkipped(e.ObjectNew.GetLabels())
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return trash.IsSkipped(e.Object.GetLabels())
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	scHandler := handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.Object != nil {
				r.enqueuePVsInStorageClass(ctx, e.Object.GetName(), trash.IsSkipped(e.Object.GetLabels()), q)
			}
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.ObjectNew != nil {
				r.enqueuePVsInStorageClass(ctx, e.ObjectNew.GetName(), trash.IsSkipped(e.ObjectNew.GetLabels()), q)
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.Object != nil {
				r.enqueuePVsInStorageClass(ctx, e.Object.GetName(), false, q)
			}
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolume{}, builder.WithPredicates(pvPredicate)).
		Watches(&corev1.PersistentVolumeClaim{}, skipPVCHandler, builder.OnlyMetadata).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.pvsInNamespace), builder.OnlyMetadata, builder.WithPredicates(nsSkipPredicate)).
		Watches(&storagev1.StorageClass{}, scHandler, builder.OnlyMetadata, builder.WithPredicates(scSkipPredicate)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-protect").
		Complete(r)
}
