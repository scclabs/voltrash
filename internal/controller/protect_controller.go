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
	"sync"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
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

	maxPendingSkipChecks = 10000
)

type pendingSkipVerify struct {
	namespace string
	claimName string
	claimUID  types.UID
}

// ProtectReconciler proactively switches Bound Delete PersistentVolumes
// to Retain while Bound, so deleting the claim moves the backing volume
// into the trash instead of hard-deleting it.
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

	pvIndexer toolscache.Indexer

	skipVerifyMu sync.Mutex
	skipVerify   map[string]pendingSkipVerify
}

func (r *ProtectReconciler) enqueueSkipVerify(pvName string, info pendingSkipVerify) bool {
	r.skipVerifyMu.Lock()
	defer r.skipVerifyMu.Unlock()
	if r.skipVerify == nil {
		r.skipVerify = make(map[string]pendingSkipVerify)
	}
	if _, exists := r.skipVerify[pvName]; exists || len(r.skipVerify) < maxPendingSkipChecks {
		r.skipVerify[pvName] = info
		return true
	}
	return false
}

func (r *ProtectReconciler) popSkipVerify(pvName string) (pendingSkipVerify, bool) {
	r.skipVerifyMu.Lock()
	info, ok := r.skipVerify[pvName]
	if ok {
		delete(r.skipVerify, pvName)
	}
	r.skipVerifyMu.Unlock()
	return info, ok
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

func isBoundNonTrashedPV(pv *corev1.PersistentVolume) bool {
	return pv.DeletionTimestamp.IsZero() &&
		pv.Status.Phase == corev1.VolumeBound &&
		pv.Spec.ClaimRef != nil &&
		pv.Spec.ClaimRef.Namespace != "" &&
		pv.Spec.ClaimRef.Name != "" &&
		!trash.IsTrashed(pv.Labels)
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
	pendingSkip, hasPendingSkip := r.popSkipVerify(req.Name)

	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, req.NamespacedName, pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !isBoundNonTrashedPV(pv) {
		return nil
	}

	ref := pv.Spec.ClaimRef
	// If this reconcile was triggered by a trash=skip PVC leaving the filtered
	// cache, verify via a single metadata-only APIReader lookup whether the PVC
	// is still live with the skip label removed (re-protect) vs deleted/terminating
	// (leave unmanaged so hard-delete / skip deletion never gets re-protected).
	if hasPendingSkip && pendingSkip.namespace == ref.Namespace && pendingSkip.claimName == ref.Name && pendingSkip.claimUID == ref.UID {
		live := newPVCMeta()
		err := apiReaderOrClient(r.APIReader, r.Client).Get(ctx, types.NamespacedName{
			Namespace: ref.Namespace,
			Name:      ref.Name,
		}, live)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			// Re-record verification on transient API error so retry performs it.
			r.enqueueSkipVerify(pv.Name, pendingSkip)
			return err
		}
		if live.UID != ref.UID || !live.DeletionTimestamp.IsZero() || trash.IsSkipped(live.Labels) {
			return nil
		}
	}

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
		pvc := &corev1.PersistentVolumeClaim{}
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

	var patch pvMergePatch
	if !wasManaged || needsPolicy {
		patch.reclaimPolicy = corev1.PersistentVolumeReclaimRetain
		patch.labels = []kvPatch{kvSet(trash.LabelManaged, trash.ValueTrue)}
	}
	if needsOrigPolicy {
		patch.annotations = append(patch.annotations, kvSet(trash.AnnotationOriginalReclaimPolicy, string(corev1.PersistentVolumeReclaimDelete)))
	}
	if needsNSUID {
		patch.annotations = append(patch.annotations, kvSet(trash.AnnotationNamespaceUID, string(nsUID)))
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	if !wasManaged {
		metrics.RecordOperation(metrics.OpProtect, metrics.ResultSuccess)
		recordEvent(r.Recorder, updatedPV, nil, corev1.EventTypeNormal, eventReasonProtected, eventActionProtect,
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
		labels: []kvPatch{kvDelete(trash.LabelManaged)},
		annotations: []kvPatch{
			kvDelete(trash.AnnotationOriginalReclaimPolicy),
			kvDelete(trash.AnnotationNamespaceUID),
		},
		reclaimPolicy: restoredPolicy,
	}
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	metrics.RecordOperation(metrics.OpUnprotect, metrics.ResultSuccess)
	recordEvent(r.Recorder, updatedPV, nil, corev1.EventTypeNormal, eventReasonUnprotected, eventActionUnprotect,
		"Removed trash protection and restored reclaim policy %s", restoredPolicy)
	logf.FromContext(ctx).Info("Removed trash protection from PersistentVolume",
		"name", pv.Name, "claim", pv.Spec.ClaimRef.Name, "namespace", pv.Spec.ClaimRef.Namespace)
	return nil
}

func pvNeedsProtect(pv *corev1.PersistentVolume) bool {
	if !isBoundNonTrashedPV(pv) {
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
	if !isBoundNonTrashedPV(pv) {
		return false
	}
	if r.isPVScopeExcluded(pv) {
		return trash.IsManaged(pv.Labels)
	}
	return pvNeedsProtect(pv)
}

func protectPVChanged(oldPV, newPV *corev1.PersistentVolume) bool {
	return oldPV.Status.Phase != newPV.Status.Phase ||
		oldPV.Spec.StorageClassName != newPV.Spec.StorageClassName ||
		oldPV.Spec.PersistentVolumeReclaimPolicy != newPV.Spec.PersistentVolumeReclaimPolicy ||
		trash.IsManaged(oldPV.Labels) != trash.IsManaged(newPV.Labels) ||
		trash.IsTrashed(oldPV.Labels) != trash.IsTrashed(newPV.Labels) ||
		!claimRefEqual(oldPV.Spec.ClaimRef, newPV.Spec.ClaimRef) ||
		oldPV.Annotations[trash.AnnotationOriginalReclaimPolicy] != newPV.Annotations[trash.AnnotationOriginalReclaimPolicy] ||
		oldPV.Annotations[trash.AnnotationNamespaceUID] != newPV.Annotations[trash.AnnotationNamespaceUID]
}

// matchingBoundPVForSkipPVC resolves a skip-labeled PVC directly to its backing
// PV in O(1) using pvc.Spec.VolumeName (eliminating IndexPVByClaim across 100k PVs)
// and verifies the PV's ClaimRef identity so cross-namespace PVC spoofing fails closed.
func (r *ProtectReconciler) matchingBoundPVForSkipPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (string, bool) {
	if pvc == nil || pvc.Spec.VolumeName == "" {
		return "", false
	}
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, pv); err != nil {
		return "", false
	}
	if !isBoundNonTrashedPV(pv) {
		return "", false
	}
	if pv.Spec.ClaimRef.Namespace != pvc.Namespace || pv.Spec.ClaimRef.Name != pvc.Name || pv.Spec.ClaimRef.UID != pvc.UID {
		return "", false
	}
	return pv.Name, true
}

func (r *ProtectReconciler) onSkipPVCCreate(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
	if !ok || !trash.IsSkipped(pvc.Labels) {
		return
	}
	if pvName, matched := r.matchingBoundPVForSkipPVC(ctx, pvc); matched {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pvName}})
	}
}

func (r *ProtectReconciler) onSkipPVCUpdate(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
	newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
	if !ok1 || !ok2 || !trash.IsSkipped(newPVC.Labels) {
		return
	}
	if oldPVC.Spec.VolumeName != newPVC.Spec.VolumeName && newPVC.Spec.VolumeName != "" {
		if pvName, matched := r.matchingBoundPVForSkipPVC(ctx, newPVC); matched {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pvName}})
		}
	}
}

// onSkipPVCDelete fires when a PVC leaves the trash=skip label-filtered cache,
// either because the user removed the skip label or because the PVC was deleted.
// It records a non-blocking skip-verification hint and enqueues the backing PV
// so the live APIReader check runs asynchronously on controller worker goroutines
// rather than blocking the PVC informer dispatch goroutine.
func (r *ProtectReconciler) onSkipPVCDelete(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
	if !ok {
		return
	}
	pvName, matched := r.matchingBoundPVForSkipPVC(ctx, pvc)
	if !matched {
		return
	}
	if r.enqueueSkipVerify(pvName, pendingSkipVerify{
		namespace: pvc.Namespace,
		claimName: pvc.Name,
		claimUID:  pvc.UID,
	}) {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: pvName}})
	}
}

func lookupPVsByIndex(ctx context.Context, indexer toolscache.Indexer, c client.Reader, field, value string) ([]*corev1.PersistentVolume, error) {
	if indexer != nil {
		if _, ok := indexer.GetIndexers()[field]; ok {
			raws, err := indexer.ByIndex(field, value)
			if err != nil {
				return nil, err
			}
			out := make([]*corev1.PersistentVolume, 0, len(raws))
			for _, raw := range raws {
				if pv, ok := raw.(*corev1.PersistentVolume); ok {
					out = append(out, pv)
				}
			}
			return out, nil
		}
	}
	list := &corev1.PersistentVolumeList{}
	if err := c.List(ctx, list, client.MatchingFields{field: value}); err != nil {
		return nil, err
	}
	out := make([]*corev1.PersistentVolume, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}

func (r *ProtectReconciler) pvsInNamespace(ctx context.Context, o client.Object) []reconcile.Request {
	pvs, err := lookupPVsByIndex(ctx, r.pvIndexer, r.Client, IndexPVByClaimNamespace, o.GetName())
	if err != nil {
		return nil
	}
	skipped := r.isNamespaceSkipped(o)
	out := make([]reconcile.Request, 0, len(pvs))
	for _, pv := range pvs {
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
	pvs, err := lookupPVsByIndex(ctx, r.pvIndexer, r.Client, IndexPVByStorageClass, scName)
	if err != nil {
		return
	}
	for _, pv := range pvs {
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

func (r *ProtectReconciler) pvUpdatePredicate(oldPV, newPV *corev1.PersistentVolume) bool {
	if oldPV.ResourceVersion != "" && oldPV.ResourceVersion == newPV.ResourceVersion {
		return false
	}
	if !isBoundNonTrashedPV(newPV) {
		return false
	}
	// Drop self-triggered managed -> unmanaged transitions on the same Bound claim
	// so unmanagePV never races a concurrent trash=skip PVC deletion or hard-delete.
	if trash.IsManaged(oldPV.Labels) && !trash.IsManaged(newPV.Labels) &&
		oldPV.Status.Phase == corev1.VolumeBound &&
		claimRefEqual(oldPV.Spec.ClaimRef, newPV.Spec.ClaimRef) {
		return false
	}
	if !protectPVChanged(oldPV, newPV) {
		return false
	}
	return r.pvNeedsProtect(newPV) || trash.IsTrashed(oldPV.Labels)
}

// SetupWithManager registers ProtectReconciler and its PV indexes with the Manager.
func (r *ProtectReconciler) SetupWithManager(mgr ctrl.Manager) error {
	pvIndexer, err := registerPVIndexes(context.Background(), mgr.GetCache(), mgr.GetFieldIndexer(), map[string]client.IndexerFunc{
		IndexPVByClaimNamespace: IndexPVByClaimNamespaceFunc,
		IndexPVByStorageClass:   IndexPVByStorageClassFunc,
	})
	if err != nil {
		return err
	}
	r.pvIndexer = pvIndexer

	pvPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pv, ok := e.Object.(*corev1.PersistentVolume)
			return ok && r.pvNeedsProtect(pv)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPV, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			newPV, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			return ok1 && ok2 && r.pvUpdatePredicate(oldPV, newPV)
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool {
			pv, ok := e.Object.(*corev1.PersistentVolume)
			return ok && r.pvNeedsProtect(pv)
		},
	}

	skipPVCHandler := handler.Funcs{
		CreateFunc: r.onSkipPVCCreate,
		UpdateFunc: r.onSkipPVCUpdate,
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
		Watches(&corev1.PersistentVolumeClaim{}, skipPVCHandler).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.pvsInNamespace), builder.OnlyMetadata, builder.WithPredicates(nsSkipPredicate)).
		Watches(&storagev1.StorageClass{}, scHandler, builder.OnlyMetadata, builder.WithPredicates(scSkipPredicate)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-protect").
		Complete(r)
}
