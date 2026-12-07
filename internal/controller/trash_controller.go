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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	eventReasonRestoreConflict = "RestoreConflict"
	eventReasonRestoreInvalid  = "RestoreInvalid"
	eventActionRestore         = "Restore"
)

// TrashReconciler manages the lifecycle of Released managed PersistentVolumes:
// intake into trash, creating a one-shot TrashedVolume view, restoring on user
// request, and releasing expired volumes back to their original reclaim policy.
type TrashReconciler struct {
	client.Client
	DefaultRetention        time.Duration
	Recorder                events.EventRecorder
	Now                     func() time.Time
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *TrashReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *TrashReconciler) retention(ctx context.Context, ns string) (time.Duration, error) {
	return trash.Retention(ctx, r.Client, ns, r.DefaultRetention)
}

func (r *TrashReconciler) recordRestoreWarning(regarding, related client.Object, reason, note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(regarding, related, corev1.EventTypeWarning, reason, eventActionRestore, note, args...)
}

// Reconcile drives intake, view creation, restoration, and expiry for a managed PV.
func (r *TrashReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		// A stale cached object; the newer version triggers another pass.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return res, err
}

func (r *TrashReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, req.NamespacedName, pv); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !trash.IsManaged(pv.Labels) || !pv.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// A trashed PV that became Bound has finished restoring: delete the
	// TrashedVolume first (crash-safe) and clear trash markers while keeping
	// Retain protection active for future deletions.
	if pv.Status.Phase == corev1.VolumeBound {
		if !trash.IsTrashed(pv.Labels) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.finishRestore(ctx, pv)
	}

	if pv.Spec.ClaimRef == nil {
		return ctrl.Result{}, nil
	}
	if pv.Status.Phase != corev1.VolumeReleased && (pv.Status.Phase != corev1.VolumeAvailable || !trash.IsTrashed(pv.Labels)) {
		return ctrl.Result{}, nil
	}

	var tv *voltrashv1alpha1.TrashedVolume
	if pv.Status.Phase == corev1.VolumeReleased && (!trash.IsTrashed(pv.Labels) || pv.Annotations[trash.AnnotationTrashedVolume] == "") {
		var err error
		tv, err = r.intakeAndEnsureView(ctx, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		var err error
		tv, err = r.getTrashedVolume(ctx, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	var err error
	tv, err = r.validateTrashedVolume(ctx, pv, tv)
	if err != nil {
		return ctrl.Result{}, err
	}

	if tv != nil && tv.Spec.Restore {
		return r.reconcileRestore(ctx, pv, tv)
	}
	if pv.Status.Phase == corev1.VolumeAvailable {
		// The restore was abandoned (its TrashedVolume is gone, e.g. with the
		// namespace) while the PV was reserved for the target claim name.
		return ctrl.Result{}, r.releaseAbandonedRestore(ctx, pv)
	}

	return r.reconcileExpiry(ctx, pv, tv)
}

// intakeAndEnsureView marks a Released PV as trashed and performs one-shot
// TrashedVolume creation in a single PV Patch, halving API writes on intake.
func (r *TrashReconciler) intakeAndEnsureView(ctx context.Context, pv *corev1.PersistentVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	log := logf.FromContext(ctx)
	now := r.now()
	orig := pv.DeepCopy()

	needsIntake := !trash.IsTrashed(pv.Labels)
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	if pv.Annotations == nil {
		pv.Annotations = map[string]string{}
	}

	if needsIntake {
		expire, ok := trash.ExpireAtFrom(pv.Annotations)
		if !ok {
			d, err := r.retention(ctx, pv.Spec.ClaimRef.Namespace)
			if err != nil {
				return nil, err
			}
			expire = now.Add(d)
		}
		pv.Labels[trash.LabelTrash] = trash.ValueTrue
		if pv.Annotations[trash.AnnotationTrashedAt] == "" {
			pv.Annotations[trash.AnnotationTrashedAt] = now.UTC().Format(time.RFC3339)
		}
		pv.Annotations[trash.AnnotationExpireAt] = expire.UTC().Format(time.RFC3339)
		if pv.Spec.ClaimRef.UID != "" {
			pv.Annotations[trash.AnnotationClaimUID] = string(pv.Spec.ClaimRef.UID)
		}
	}

	var tv *voltrashv1alpha1.TrashedVolume
	if pv.Annotations[trash.AnnotationTrashedVolume] == "" {
		var err error
		tv, err = r.ensureViewObject(ctx, pv)
		if err != nil {
			return nil, err
		}
	}

	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
		return nil, err
	}
	if needsIntake {
		log.Info("Moved Released PersistentVolume into trash",
			"name", pv.Name,
			"namespace", pv.Spec.ClaimRef.Namespace,
			"claim", pv.Spec.ClaimRef.Name,
			"expireAt", pv.Annotations[trash.AnnotationExpireAt])
	}
	return tv, nil
}

func (r *TrashReconciler) ensureViewObject(ctx context.Context, pv *corev1.PersistentVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	log := logf.FromContext(ctx)
	tvName := trash.TrashedVolumeName(pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID)

	ns := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: pv.Spec.ClaimRef.Namespace}, ns)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}

	// Only the namespace the claim lived in gets a view: a namespace deleted and
	// recreated under the same name has a different UID.
	sameNamespace := err == nil && ns.UID != "" && string(ns.UID) == pv.Annotations[trash.AnnotationNamespaceUID]
	if !sameNamespace || !ns.DeletionTimestamp.IsZero() {
		if err == nil {
			log.Info("Skipped TrashedVolume for PersistentVolume from another namespace incarnation",
				"name", tvName, "namespace", ns.Name, "volume", pv.Name)
		}
		pv.Annotations[trash.AnnotationTrashedVolume] = tvName
		pv.Annotations[trash.AnnotationTrashedVolumeUID] = string(trash.AbandonedUID)
		return nil, nil
	}

	candidate := buildTrashedVolume(pv, tvName)
	createErr := r.Create(ctx, candidate)
	if createErr == nil {
		log.Info("Created TrashedVolume for PersistentVolume", "name", tvName, "namespace", candidate.Namespace, "volume", pv.Name)
		pv.Annotations[trash.AnnotationTrashedVolume] = tvName
		pv.Annotations[trash.AnnotationTrashedVolumeUID] = string(candidate.UID)
		return candidate, nil
	}
	if apierrors.IsAlreadyExists(createErr) {
		existing := &voltrashv1alpha1.TrashedVolume{}
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: pv.Spec.ClaimRef.Namespace, Name: tvName}, existing); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil, createErr
			}
			return nil, getErr
		}
		if isAuthenticView(existing, pv) {
			pv.Annotations[trash.AnnotationTrashedVolume] = tvName
			pv.Annotations[trash.AnnotationTrashedVolumeUID] = string(existing.UID)
			return existing, nil
		}
		r.recordRestoreWarning(existing, pv, eventReasonRestoreInvalid,
			"Rejected pre-existing conflicting TrashedVolume %s for PersistentVolume %s", tvName, pv.Name)
		log.Info("Blocked conflicting pre-existing TrashedVolume", "name", tvName, "namespace", existing.Namespace, "volume", pv.Name)
		pv.Annotations[trash.AnnotationTrashedVolume] = tvName
		pv.Annotations[trash.AnnotationTrashedVolumeUID] = string(trash.AbandonedUID)
		return nil, nil
	}
	if apierrors.IsNotFound(createErr) || apierrors.IsForbidden(createErr) {
		pv.Annotations[trash.AnnotationTrashedVolume] = tvName
		pv.Annotations[trash.AnnotationTrashedVolumeUID] = string(trash.AbandonedUID)
		return nil, nil
	}
	return nil, createErr
}

func isAuthenticView(tv *voltrashv1alpha1.TrashedVolume, pv *corev1.PersistentVolume) bool {
	return !tv.Spec.Restore &&
		tv.Spec.VolumeName == pv.Name &&
		tv.Spec.ClaimName == pv.Spec.ClaimRef.Name &&
		tv.Spec.StorageClassName == pv.Spec.StorageClassName &&
		tv.Spec.Capacity.Equal(pv.Spec.Capacity[corev1.ResourceStorage])
}

func buildTrashedVolume(pv *corev1.PersistentVolume, tvName string) *voltrashv1alpha1.TrashedVolume {
	trashedAt, _ := time.Parse(time.RFC3339, pv.Annotations[trash.AnnotationTrashedAt])
	expireAt, _ := trash.ExpireAtFrom(pv.Annotations)

	spec := voltrashv1alpha1.TrashedVolumeSpec{
		ClaimName:        pv.Spec.ClaimRef.Name,
		VolumeName:       pv.Name,
		Capacity:         pv.Spec.Capacity[corev1.ResourceStorage],
		StorageClassName: pv.Spec.StorageClassName,
		AccessModes:      slices.Clone(pv.Spec.AccessModes),
		TrashedAt:        metav1.NewTime(trashedAt),
		ExpireAt:         metav1.NewTime(expireAt),
		Restore:          false,
	}
	if pv.Spec.VolumeMode != nil {
		spec.VolumeMode = *pv.Spec.VolumeMode
	}

	return &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      tvName,
			Namespace: pv.Spec.ClaimRef.Namespace,
		},
		Spec: spec,
	}
}

func (r *TrashReconciler) getTrashedVolume(ctx context.Context, pv *corev1.PersistentVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	tvName := pv.Annotations[trash.AnnotationTrashedVolume]
	if tvName == "" || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return nil, nil
	}
	tv := &voltrashv1alpha1.TrashedVolume{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: pv.Spec.ClaimRef.Namespace, Name: tvName}, tv); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return tv, nil
}

// validateTrashedVolume verifies ownership of tv for pv. When invalid/unowned,
// it emits RestoreInvalid if restore was requested and returns nil so the caller
// can proceed to releaseAbandonedRestore or reconcileExpiry without deleting tv.
func (r *TrashReconciler) validateTrashedVolume(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	if tv == nil {
		return nil, nil
	}
	valid, err := r.validateRestoreTarget(ctx, pv, tv)
	if err != nil {
		return nil, err
	}
	if valid {
		return tv, nil
	}
	if tv.Spec.Restore {
		r.recordRestoreWarning(tv, pv, eventReasonRestoreInvalid,
			"TrashedVolume does not match PersistentVolume %s", pv.Name)
		logf.FromContext(ctx).Info("Rejected restoration for invalid TrashedVolume",
			"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
	}
	return nil, nil
}

// validateRestoreTarget enforces namespace-UID, PV ownership, and view-UID
// invariants so forged or cross-namespace TrashedVolumes can never hijack a PV.
func (r *TrashReconciler) validateRestoreTarget(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (bool, error) {
	if !trash.IsManaged(pv.Labels) || !trash.IsTrashed(pv.Labels) || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return false, nil
	}
	if tv.Namespace != pv.Spec.ClaimRef.Namespace || tv.Spec.VolumeName != pv.Name {
		return false, nil
	}
	if tv.Name != pv.Annotations[trash.AnnotationTrashedVolume] {
		return false, nil
	}
	if expectedUID := pv.Annotations[trash.AnnotationTrashedVolumeUID]; expectedUID != "" && string(tv.UID) != expectedUID {
		return false, nil
	}
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: tv.Namespace}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if !ns.DeletionTimestamp.IsZero() || ns.UID == "" || string(ns.UID) != pv.Annotations[trash.AnnotationNamespaceUID] {
		return false, nil
	}
	return true, nil
}

func (r *TrashReconciler) reconcileRestore(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	valid, err := r.validateRestoreTarget(ctx, pv, tv)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !valid {
		r.recordRestoreWarning(tv, pv, eventReasonRestoreInvalid,
			"TrashedVolume does not match PersistentVolume %s", pv.Name)
		log.Info("Rejected restoration for invalid TrashedVolume", "name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
		return ctrl.Result{}, nil
	}

	target := trash.RestoreTarget(tv.Spec.ClaimName, tv.Spec.RestoreClaimName)

	existing := &corev1.PersistentVolumeClaim{}
	err = r.Get(ctx, types.NamespacedName{Namespace: tv.Namespace, Name: target}, existing)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	pvcExists := err == nil

	var restoredUID types.UID
	if pvcExists {
		if existing.Annotations[trash.AnnotationRestoredFrom] != tv.Name || existing.Spec.VolumeName != pv.Name {
			r.recordRestoreWarning(tv, pv, eventReasonRestoreConflict,
				"PersistentVolumeClaim %s already exists; set spec.restoreClaimName or delete the existing claim", target)
			log.Info("Postponed restoring TrashedVolume due to PersistentVolumeClaim name conflict",
				"name", tv.Name, "namespace", tv.Namespace, "target", target)
			return ctrl.Result{}, nil
		}
		restoredUID = existing.UID
	}

	hasBoundOther, err := r.deleteStaleRestoredClaims(ctx, tv, target)
	if err != nil {
		return ctrl.Result{}, err
	}
	if hasBoundOther {
		return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
	}

	if claimRefNeedsAlign(pv.Spec.ClaimRef, tv.Namespace, target, restoredUID) {
		orig := pv.DeepCopy()
		pv.Spec.ClaimRef = &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "PersistentVolumeClaim",
			Namespace:  tv.Namespace,
			Name:       target,
		}
		if err := patchPV(ctx, r.Client, orig, pv); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("Aligned PersistentVolume claimRef for restoration", "name", pv.Name, "namespace", tv.Namespace, "target", target)
	}

	if !pvcExists {
		pvc := buildRestoredPVC(pv, tv, target)
		if err := r.Create(ctx, pvc); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
			}
			return ctrl.Result{}, err
		}
		log.Info("Created restored PersistentVolumeClaim", "name", target, "namespace", tv.Namespace, "volume", pv.Name)
	}

	return ctrl.Result{}, nil
}

// releaseAbandonedRestore points the claimRef of a PV reserved for a restore
// back at its deleted claim, so the PV controller marks it Released again. A
// PV left Available would bind to any claim of the reserved name, e.g. in a
// recreated namespace, and would never be reclaimed on expiry.
func (r *TrashReconciler) releaseAbandonedRestore(ctx context.Context, pv *corev1.PersistentVolume) error {
	uid := types.UID(pv.Annotations[trash.AnnotationClaimUID])
	if uid == "" {
		uid = trash.AbandonedUID
	}
	if pv.Spec.ClaimRef.UID == uid {
		return nil
	}
	orig := pv.DeepCopy()
	pv.Spec.ClaimRef.UID = uid
	pv.Spec.ClaimRef.ResourceVersion = ""
	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Released PersistentVolume of abandoned restoration",
		"name", pv.Name, "namespace", pv.Spec.ClaimRef.Namespace, "claim", pv.Spec.ClaimRef.Name)
	return nil
}

// deleteStaleRestoredClaims deletes unbound claims created for an earlier
// restoreClaimName of the TrashedVolume using an O(1) field index lookup.
// It reports true if another restored claim is already Bound so the caller can
// wait for the PV phase transition instead of overwriting claimRef.
func (r *TrashReconciler) deleteStaleRestoredClaims(ctx context.Context, tv *voltrashv1alpha1.TrashedVolume, target string) (bool, error) {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, list, client.InNamespace(tv.Namespace), client.MatchingFields{IndexPVCRestoredFrom: tv.Name}); err != nil {
		return false, err
	}
	for i := range list.Items {
		pvc := &list.Items[i]
		if pvc.Name == target {
			continue
		}
		if pvc.Status.Phase == corev1.ClaimBound {
			return true, nil
		}
		if !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		deleted, err := deleteWithPreconditions(ctx, r.Client, pvc, true)
		if err != nil {
			return false, err
		}
		if deleted {
			logf.FromContext(ctx).Info("Deleted stale restored PersistentVolumeClaim",
				"name", pvc.Name, "namespace", pvc.Namespace, "target", target)
		}
	}
	return false, nil
}

func claimRefNeedsAlign(ref *corev1.ObjectReference, ns, target string, restoredUID types.UID) bool {
	if ref == nil || ref.Namespace != ns || ref.Name != target {
		return true
	}
	if ref.UID == "" {
		return ref.ResourceVersion != ""
	}
	// Preserve the UID once kube-controller-manager binds the recreated PVC
	// before transitioning pv.Status.Phase to Bound.
	return restoredUID == "" || ref.UID != restoredUID
}

func buildRestoredPVC(pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume, target string) *corev1.PersistentVolumeClaim {
	sc := pv.Spec.StorageClassName
	capacity := pv.Spec.Capacity[corev1.ResourceStorage]
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      target,
			Namespace: tv.Namespace,
			Annotations: map[string]string{
				trash.AnnotationRestoredFrom: tv.Name,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      slices.Clone(pv.Spec.AccessModes),
			StorageClassName: &sc,
			VolumeName:       pv.Name,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: capacity.DeepCopy(),
				},
			},
		},
	}
	if pv.Spec.VolumeMode != nil {
		vm := *pv.Spec.VolumeMode
		pvc.Spec.VolumeMode = &vm
	}
	return pvc
}

func (r *TrashReconciler) finishRestore(ctx context.Context, pv *corev1.PersistentVolume) error {
	log := logf.FromContext(ctx)

	tv, err := r.getTrashedVolume(ctx, pv)
	if err != nil {
		return err
	}
	if tv != nil {
		valid, err := r.validateRestoreTarget(ctx, pv, tv)
		if err != nil {
			return err
		}
		if valid {
			if _, err := deleteWithPreconditions(ctx, r.Client, tv, false); err != nil {
				return err
			}
		}
	}

	orig := pv.DeepCopy()
	delete(pv.Labels, trash.LabelTrash)
	delete(pv.Annotations, trash.AnnotationTrashedAt)
	delete(pv.Annotations, trash.AnnotationExpireAt)
	delete(pv.Annotations, trash.AnnotationTrashedVolume)
	delete(pv.Annotations, trash.AnnotationTrashedVolumeUID)
	delete(pv.Annotations, trash.AnnotationClaimUID)
	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
		return err
	}
	log.Info("Completed restoration of PersistentVolume", "name", pv.Name)
	return nil
}

func (r *TrashReconciler) reconcileExpiry(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if pv.Status.Phase != corev1.VolumeReleased {
		log.Info("Skipped expiry for non-Released PersistentVolume", "name", pv.Name, "phase", pv.Status.Phase)
		return ctrl.Result{}, nil
	}

	now := r.now()
	expire, ok := trash.ExpireAtFrom(pv.Annotations)
	if !ok {
		d, err := r.retention(ctx, pv.Spec.ClaimRef.Namespace)
		if err != nil {
			return ctrl.Result{}, err
		}
		expire = now.Add(d)
		orig := pv.DeepCopy()
		if pv.Annotations == nil {
			pv.Annotations = map[string]string{}
		}
		pv.Annotations[trash.AnnotationExpireAt] = expire.UTC().Format(time.RFC3339)
		if err := patchPV(ctx, r.Client, orig, pv); err != nil {
			return ctrl.Result{}, err
		}
	}

	if wait := expire.Sub(now); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	// Delete the TrashedVolume with preconditions first so a concurrent
	// restore=true patch fails with Conflict and aborts expiry.
	if tv != nil {
		if _, err := deleteWithPreconditions(ctx, r.Client, tv, false); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := pv.DeepCopy()
	pv.Spec.PersistentVolumeReclaimPolicy = trash.OriginalReclaimPolicy(pv.Annotations)
	delete(pv.Labels, trash.LabelManaged)
	delete(pv.Labels, trash.LabelTrash)
	delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)
	delete(pv.Annotations, trash.AnnotationTrashedAt)
	delete(pv.Annotations, trash.AnnotationExpireAt)
	delete(pv.Annotations, trash.AnnotationTrashedVolume)
	delete(pv.Annotations, trash.AnnotationTrashedVolumeUID)
	delete(pv.Annotations, trash.AnnotationClaimUID)
	delete(pv.Annotations, trash.AnnotationNamespaceUID)
	if err := patchPV(ctx, r.Client, orig, pv); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("Released expired PersistentVolume for reclamation",
		"name", pv.Name,
		"reclaimPolicy", pv.Spec.PersistentVolumeReclaimPolicy)
	return ctrl.Result{}, nil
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

func (r *TrashReconciler) byTrashedVolume(_ context.Context, o client.Object) []reconcile.Request {
	tv, ok := o.(*voltrashv1alpha1.TrashedVolume)
	if !ok || tv.Spec.VolumeName == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: tv.Spec.VolumeName}}}
}

// byConflictingClaimDelete wakes restoring TrashedVolumes when a conflicting
// PVC in the same namespace is removed using an O(1) field index lookup.
func (r *TrashReconciler) byConflictingClaimDelete(ctx context.Context, o client.Object) []reconcile.Request {
	pvc, ok := o.(*corev1.PersistentVolumeClaim)
	if !ok {
		return nil
	}
	list := &voltrashv1alpha1.TrashedVolumeList{}
	if err := r.List(ctx, list, client.InNamespace(pvc.Namespace), client.MatchingFields{IndexTrashedVolumeRestoreTarget: pvc.Name}); err != nil {
		return nil
	}
	if len(list.Items) == 0 {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tv := &list.Items[i]
		if tv.Spec.VolumeName != "" {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: tv.Spec.VolumeName}})
		}
	}
	return out
}

func isRelevantTrashPV(o client.Object) bool {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !trash.IsManaged(pv.Labels) || !pv.DeletionTimestamp.IsZero() {
		return false
	}
	return pv.Status.Phase == corev1.VolumeReleased || trash.IsTrashed(pv.Labels)
}

// SetupWithManager registers TrashReconciler and its field indexes with the Manager.
func (r *TrashReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := SetupFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}

	managedPV := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isRelevantTrashPV(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion() &&
				isRelevantTrashPV(e.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool { return isRelevantTrashPV(e.Object) },
	}
	tvPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			tv, ok := e.Object.(*voltrashv1alpha1.TrashedVolume)
			return ok && tv.Spec.Restore
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldTV, ok1 := e.ObjectOld.(*voltrashv1alpha1.TrashedVolume)
			newTV, ok2 := e.ObjectNew.(*voltrashv1alpha1.TrashedVolume)
			return ok1 && ok2 && (oldTV.Spec.Restore != newTV.Spec.Restore || oldTV.Spec.RestoreClaimName != newTV.Spec.RestoreClaimName)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	pvcDeleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolume{}, builder.WithPredicates(managedPV)).
		Watches(&voltrashv1alpha1.TrashedVolume{}, handler.EnqueueRequestsFromMapFunc(r.byTrashedVolume), builder.WithPredicates(tvPredicate)).
		Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(r.byConflictingClaimDelete), builder.WithPredicates(pvcDeleted)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-trash").
		Complete(r)
}
