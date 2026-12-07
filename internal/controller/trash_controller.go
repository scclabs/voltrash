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
	"sync"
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

	maxTrackedConflicts = 10000
)

var conflictBackoffSchedule = [...]time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	15 * time.Second,
	30 * time.Second,
}

type conflictState struct {
	target   string
	attempts int
}

// TrashReconciler manages the lifecycle of Released managed PersistentVolumes:
// intake into trash, creating a one-shot TrashedVolume view, restoring on user
// request, and releasing expired volumes back to their original reclaim policy.
type TrashReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for live PVC checks during active
	// restoration and stale-cache guards on expiry. Falls back to Client when nil.
	APIReader               client.Reader
	DefaultRetention        time.Duration
	Recorder                events.EventRecorder
	Now                     func() time.Time
	MaxConcurrentReconciles int

	conflictMu sync.Mutex
	conflicts  map[string]conflictState
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *TrashReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *TrashReconciler) recordRestoreWarning(regarding, related client.Object, reason, note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(regarding, related, corev1.EventTypeWarning, reason, eventActionRestore, note, args...)
}

func (r *TrashReconciler) recordConflict(pvName, target string) (time.Duration, bool) {
	r.conflictMu.Lock()
	defer r.conflictMu.Unlock()

	st, ok := r.conflicts[pvName]
	if !ok || st.target != target {
		if r.conflicts == nil {
			r.conflicts = make(map[string]conflictState)
		}
		if ok || len(r.conflicts) < maxTrackedConflicts {
			r.conflicts[pvName] = conflictState{target: target, attempts: 1}
		}
		return conflictBackoffSchedule[0], true
	}

	idx := min(st.attempts, len(conflictBackoffSchedule)-1)
	if st.attempts < len(conflictBackoffSchedule) {
		st.attempts++
		r.conflicts[pvName] = st
	}
	return conflictBackoffSchedule[idx], false
}

func (r *TrashReconciler) clearConflict(pvName string) {
	r.conflictMu.Lock()
	delete(r.conflicts, pvName)
	r.conflictMu.Unlock()
}

// Reconcile drives intake, view creation, restoration, and expiry for a managed PV.
func (r *TrashReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return reconcileWithConflictRetry(r.reconcile(ctx, req))
}

func (r *TrashReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, req.NamespacedName, pv); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearConflict(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !trash.IsManaged(pv.Labels) || !pv.DeletionTimestamp.IsZero() {
		r.clearConflict(pv.Name)
		return ctrl.Result{}, nil
	}

	// A trashed PV that became Bound has finished restoring: delete the
	// TrashedVolume first (crash-safe) and clear trash markers while keeping
	// Retain protection active for future deletions.
	if pv.Status.Phase == corev1.VolumeBound {
		r.clearConflict(pv.Name)
		if !trash.IsTrashed(pv.Labels) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.finishRestore(ctx, pv)
	}

	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return ctrl.Result{}, nil
	}
	if pv.Status.Phase != corev1.VolumeReleased && (pv.Status.Phase != corev1.VolumeAvailable || !trash.IsTrashed(pv.Labels)) {
		return ctrl.Result{}, nil
	}

	var (
		tv       *voltrashv1alpha1.TrashedVolume
		ns       *metav1.PartialObjectMetadata
		nsLoaded bool
		err      error
	)
	if pv.Status.Phase == corev1.VolumeReleased && (!trash.IsTrashed(pv.Labels) || pv.Annotations[trash.AnnotationTrashedVolume] == "") {
		pv, tv, ns, err = r.intakeAndEnsureView(ctx, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
		nsLoaded = true
		if tv == nil && hasRealTrashedVolume(pv.Annotations) {
			tv, err = r.getTrashedVolume(ctx, r.Client, pv)
			if err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		tv, err = r.getTrashedVolume(ctx, r.Client, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	tv, ns, nsLoaded, err = r.validateTrashedVolume(ctx, pv, tv, ns, nsLoaded)
	if err != nil {
		return ctrl.Result{}, err
	}

	if tv != nil && tv.Spec.Restore {
		return r.executeRestore(ctx, pv, tv)
	}

	r.clearConflict(pv.Name)

	// Any non-restoring trashed PV whose claimRef UID was cleared (in either
	// Available or Released phase) must be locked back to its deleted claim UID
	// so a recreated namespace or unrelated claim can never bind to it.
	if pv.Spec.ClaimRef.UID == "" {
		pv, err = r.releaseAbandonedRestore(ctx, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	if pv.Status.Phase == corev1.VolumeAvailable {
		return ctrl.Result{}, nil
	}

	return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded)
}

func getNamespaceMeta(ctx context.Context, r client.Reader, name string) (*metav1.PartialObjectMetadata, error) {
	ns := newNamespaceMeta()
	if err := r.Get(ctx, types.NamespacedName{Name: name}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return ns, nil
}

func hasRealTrashedVolume(annotations map[string]string) bool {
	if annotations[trash.AnnotationTrashedVolume] == "" {
		return false
	}
	uid := annotations[trash.AnnotationTrashedVolumeUID]
	return uid != "" && uid != string(trash.AbandonedUID)
}

// intakeAndEnsureView marks a Released PV as trashed and performs one-shot
// TrashedVolume creation in a single PV Patch, using a single Namespace lookup.
func (r *TrashReconciler) intakeAndEnsureView(ctx context.Context, pv *corev1.PersistentVolume) (*corev1.PersistentVolume, *voltrashv1alpha1.TrashedVolume, *metav1.PartialObjectMetadata, error) {
	log := logf.FromContext(ctx)
	now := r.now().UTC()

	ns, err := getNamespaceMeta(ctx, r.Client, pv.Spec.ClaimRef.Namespace)
	if err != nil {
		return nil, nil, nil, err
	}
	var nsAnn map[string]string
	if ns != nil {
		nsAnn = ns.Annotations
	}

	needsIntake := !trash.IsTrashed(pv.Labels)
	needsView := pv.Annotations[trash.AnnotationTrashedVolume] == ""

	trashedAt, hasTrashedAt := trash.TimeFromAnnotation(pv.Annotations, trash.AnnotationTrashedAt)
	if !hasTrashedAt {
		trashedAt = now
	}
	expireAt, hasExpireAt := trash.ExpireAtFrom(pv.Annotations)
	if !hasExpireAt {
		expireAt = now.Add(trash.RetentionFromAnnotations(nsAnn, r.DefaultRetention))
	}

	patch := pvMergePatch{
		Metadata: pvMergeMetadata{
			Annotations: make(map[string]*string, 5),
		},
	}
	if needsIntake {
		patch.Metadata.Labels = map[string]*string{
			trash.LabelTrash: new(trash.ValueTrue),
		}
		if !hasTrashedAt {
			patch.Metadata.Annotations[trash.AnnotationTrashedAt] = new(trashedAt.UTC().Format(time.RFC3339))
		}
		patch.Metadata.Annotations[trash.AnnotationExpireAt] = new(expireAt.UTC().Format(time.RFC3339))
		if pv.Spec.ClaimRef.UID != "" {
			patch.Metadata.Annotations[trash.AnnotationClaimUID] = new(string(pv.Spec.ClaimRef.UID))
		}
	}

	var tv *voltrashv1alpha1.TrashedVolume
	if needsView {
		var tvName, tvUID string
		tv, tvName, tvUID, err = r.ensureViewObject(ctx, pv, ns, trashedAt, expireAt)
		if err != nil {
			return nil, nil, nil, err
		}
		patch.Metadata.Annotations[trash.AnnotationTrashedVolume] = new(tvName)
		patch.Metadata.Annotations[trash.AnnotationTrashedVolumeUID] = new(tvUID)
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return nil, nil, nil, err
	}
	if needsIntake {
		log.Info("Moved Released PersistentVolume into trash",
			"name", pv.Name,
			"namespace", pv.Spec.ClaimRef.Namespace,
			"claim", pv.Spec.ClaimRef.Name,
			"expireAt", expireAt.UTC().Format(time.RFC3339))
	}
	return updatedPV, tv, ns, nil
}

func (r *TrashReconciler) ensureViewObject(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
	trashedAt, expireAt time.Time,
) (*voltrashv1alpha1.TrashedVolume, string, string, error) {
	log := logf.FromContext(ctx)
	tvName := trash.TrashedVolumeName(pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID)

	// Only the namespace incarnation the claim lived in gets a view: a missing,
	// terminating, or recreated namespace (different UID) never gets one.
	if ns == nil {
		return nil, tvName, string(trash.AbandonedUID), nil
	}
	if !ns.DeletionTimestamp.IsZero() {
		log.Info("Skipped TrashedVolume for PersistentVolume in terminating namespace",
			"name", tvName, "namespace", ns.Name, "volume", pv.Name)
		return nil, tvName, string(trash.AbandonedUID), nil
	}
	if ns.UID == "" || string(ns.UID) != pv.Annotations[trash.AnnotationNamespaceUID] {
		log.Info("Skipped TrashedVolume for PersistentVolume from another namespace incarnation",
			"name", tvName, "namespace", ns.Name, "volume", pv.Name)
		return nil, tvName, string(trash.AbandonedUID), nil
	}

	candidate := buildTrashedVolume(pv, tvName, trashedAt, expireAt)
	createErr := r.Create(ctx, candidate)
	if createErr == nil {
		log.Info("Created TrashedVolume for PersistentVolume", "name", tvName, "namespace", candidate.Namespace, "volume", pv.Name)
		return candidate, tvName, string(candidate.UID), nil
	}
	if apierrors.IsAlreadyExists(createErr) {
		existing, getErr := r.getTrashedVolumeByName(ctx, r.Client, pv.Spec.ClaimRef.Namespace, tvName)
		if getErr != nil {
			return nil, "", "", getErr
		}
		if existing == nil && r.APIReader != nil {
			existing, getErr = r.getTrashedVolumeByName(ctx, r.APIReader, pv.Spec.ClaimRef.Namespace, tvName)
			if getErr != nil {
				return nil, "", "", getErr
			}
		}
		if existing == nil {
			return nil, "", "", createErr
		}
		if isAuthenticView(existing, pv) {
			return existing, tvName, string(existing.UID), nil
		}
		r.recordRestoreWarning(existing, pv, eventReasonRestoreInvalid,
			"Rejected pre-existing conflicting TrashedVolume %s for PersistentVolume %s", tvName, pv.Name)
		log.Info("Blocked conflicting pre-existing TrashedVolume", "name", tvName, "namespace", existing.Namespace, "volume", pv.Name)
		return nil, tvName, string(trash.AbandonedUID), nil
	}
	if apierrors.IsNotFound(createErr) || apierrors.IsForbidden(createErr) {
		return nil, tvName, string(trash.AbandonedUID), nil
	}
	return nil, "", "", createErr
}

func volumeModeMatches(tvMode corev1.PersistentVolumeMode, pvMode *corev1.PersistentVolumeMode) bool {
	if pvMode == nil {
		return tvMode == ""
	}
	return tvMode == *pvMode
}

func isAuthenticView(tv *voltrashv1alpha1.TrashedVolume, pv *corev1.PersistentVolume) bool {
	return tv.DeletionTimestamp.IsZero() &&
		!tv.Spec.Restore &&
		tv.Spec.RestoreClaimName == "" &&
		tv.Spec.VolumeName == pv.Name &&
		tv.Spec.ClaimName == pv.Spec.ClaimRef.Name &&
		tv.Spec.StorageClassName == pv.Spec.StorageClassName &&
		tv.Spec.Capacity.Equal(pv.Spec.Capacity[corev1.ResourceStorage]) &&
		slices.Equal(tv.Spec.AccessModes, pv.Spec.AccessModes) &&
		volumeModeMatches(tv.Spec.VolumeMode, pv.Spec.VolumeMode)
}

func buildTrashedVolume(pv *corev1.PersistentVolume, tvName string, trashedAt, expireAt time.Time) *voltrashv1alpha1.TrashedVolume {
	spec := voltrashv1alpha1.TrashedVolumeSpec{
		ClaimName:        pv.Spec.ClaimRef.Name,
		VolumeName:       pv.Name,
		Capacity:         pv.Spec.Capacity[corev1.ResourceStorage].DeepCopy(),
		StorageClassName: pv.Spec.StorageClassName,
		AccessModes:      slices.Clone(pv.Spec.AccessModes),
		TrashedAt:        metav1.NewTime(trashedAt.UTC()),
		ExpireAt:         metav1.NewTime(expireAt.UTC()),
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

func (r *TrashReconciler) getTrashedVolume(ctx context.Context, reader client.Reader, pv *corev1.PersistentVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	tvName := pv.Annotations[trash.AnnotationTrashedVolume]
	if tvName == "" || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return nil, nil
	}
	return r.getTrashedVolumeByName(ctx, reader, pv.Spec.ClaimRef.Namespace, tvName)
}

func (r *TrashReconciler) getTrashedVolumeByName(ctx context.Context, reader client.Reader, namespace, name string) (*voltrashv1alpha1.TrashedVolume, error) {
	tv := &voltrashv1alpha1.TrashedVolume{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, tv); err != nil {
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
func (r *TrashReconciler) validateTrashedVolume(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	ns *metav1.PartialObjectMetadata,
	nsLoaded bool,
) (*voltrashv1alpha1.TrashedVolume, *metav1.PartialObjectMetadata, bool, error) {
	if tv == nil {
		return nil, ns, nsLoaded, nil
	}
	valid, ns, nsLoaded, err := r.validateRestoreTarget(ctx, pv, tv, ns, nsLoaded)
	if err != nil {
		return nil, ns, nsLoaded, err
	}
	if valid {
		return tv, ns, nsLoaded, nil
	}
	if tv.Spec.Restore {
		r.recordRestoreWarning(tv, pv, eventReasonRestoreInvalid,
			"TrashedVolume does not match PersistentVolume %s", pv.Name)
		logf.FromContext(ctx).Info("Rejected restoration for invalid TrashedVolume",
			"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
	}
	return nil, ns, nsLoaded, nil
}

// validateRestoreTarget enforces namespace-UID, PV ownership, and fail-closed
// view-UID invariants so forged or cross-namespace TrashedVolumes can never
// hijack a PV.
func (r *TrashReconciler) validateRestoreTarget(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	ns *metav1.PartialObjectMetadata,
	nsLoaded bool,
) (bool, *metav1.PartialObjectMetadata, bool, error) {
	if !trash.IsManaged(pv.Labels) || !trash.IsTrashed(pv.Labels) || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return false, ns, nsLoaded, nil
	}
	if tv.Namespace != pv.Spec.ClaimRef.Namespace || tv.Spec.VolumeName != pv.Name {
		return false, ns, nsLoaded, nil
	}
	if tv.Name != pv.Annotations[trash.AnnotationTrashedVolume] {
		return false, ns, nsLoaded, nil
	}
	expectedUID := pv.Annotations[trash.AnnotationTrashedVolumeUID]
	if expectedUID == "" || expectedUID == string(trash.AbandonedUID) || string(tv.UID) != expectedUID {
		return false, ns, nsLoaded, nil
	}
	if !nsLoaded {
		var err error
		ns, err = getNamespaceMeta(ctx, r.Client, tv.Namespace)
		if err != nil {
			return false, nil, false, err
		}
		nsLoaded = true
	}
	if ns == nil || !ns.DeletionTimestamp.IsZero() || ns.UID == "" || string(ns.UID) != pv.Annotations[trash.AnnotationNamespaceUID] {
		return false, ns, nsLoaded, nil
	}
	return true, ns, nsLoaded, nil
}

func (r *TrashReconciler) reconcileRestore(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (ctrl.Result, error) {
	valid, _, _, err := r.validateRestoreTarget(ctx, pv, tv, nil, false)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !valid {
		r.recordRestoreWarning(tv, pv, eventReasonRestoreInvalid,
			"TrashedVolume does not match PersistentVolume %s", pv.Name)
		logf.FromContext(ctx).Info("Rejected restoration for invalid TrashedVolume",
			"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
		return ctrl.Result{}, nil
	}
	return r.executeRestore(ctx, pv, tv)
}

func (r *TrashReconciler) executeRestore(ctx context.Context, pv *corev1.PersistentVolume, tv *voltrashv1alpha1.TrashedVolume) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	reader := apiReaderOrClient(r.APIReader, r.Client)
	target := trash.RestoreTarget(tv.Spec.ClaimName, tv.Spec.RestoreClaimName)

	existing := &corev1.PersistentVolumeClaim{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: tv.Namespace, Name: target}, existing)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	pvcExists := err == nil

	var restoredUID types.UID
	if pvcExists {
		isOurClaim := existing.Annotations[trash.AnnotationRestoredFrom] == tv.Name && existing.Spec.VolumeName == pv.Name
		if !isOurClaim || existing.Status.Phase == corev1.ClaimLost {
			delay, first := r.recordConflict(pv.Name, target)
			if first {
				r.recordRestoreWarning(tv, pv, eventReasonRestoreConflict,
					"PersistentVolumeClaim %s already exists; set spec.restoreClaimName or delete the existing claim", target)
				log.Info("Postponed restoring TrashedVolume due to PersistentVolumeClaim name conflict",
					"name", tv.Name, "namespace", tv.Namespace, "target", target)
			}
			return ctrl.Result{RequeueAfter: delay}, nil
		}
		if !existing.DeletionTimestamp.IsZero() {
			delay, _ := r.recordConflict(pv.Name, target)
			return ctrl.Result{RequeueAfter: delay}, nil
		}
		restoredUID = existing.UID
	}

	r.clearConflict(pv.Name)

	// When restoreClaimName changed before bind, pv.Spec.ClaimRef.Name still
	// points to the previous attempt so we can clean it up with a single O(1)
	// Get instead of listing PVCs in the namespace.
	if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Name != "" && pv.Spec.ClaimRef.Name != target {
		hasBoundOther, err := r.deleteStaleRestoredClaim(ctx, reader, pv, tv, pv.Spec.ClaimRef.Name, target)
		if err != nil {
			return ctrl.Result{}, err
		}
		if hasBoundOther {
			return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
		}
	}

	if claimRefNeedsAlign(pv.Spec.ClaimRef, tv.Namespace, target, restoredUID) {
		patch := pvMergePatch{
			Spec: &pvMergeSpec{
				ClaimRef: &pvMergeClaimRef{
					APIVersion: new("v1"),
					Kind:       new("PersistentVolumeClaim"),
					Namespace:  new(tv.Namespace),
					Name:       new(target),
				},
			},
		}
		if _, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch); err != nil {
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
// back at its deleted claim UID so the PV controller marks it Released again
// and no other claim can bind to it.
func (r *TrashReconciler) releaseAbandonedRestore(ctx context.Context, pv *corev1.PersistentVolume) (*corev1.PersistentVolume, error) {
	uid := types.UID(pv.Annotations[trash.AnnotationClaimUID])
	if uid == "" {
		uid = trash.AbandonedUID
	}
	if pv.Spec.ClaimRef.UID == uid {
		return pv, nil
	}
	patch := pvMergePatch{
		Spec: &pvMergeSpec{
			ClaimRef: &pvMergeClaimRef{
				UID: new(uid),
			},
		},
	}
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return nil, err
	}
	logf.FromContext(ctx).Info("Released PersistentVolume of abandoned restoration",
		"name", pv.Name, "namespace", pv.Spec.ClaimRef.Namespace, "claim", pv.Spec.ClaimRef.Name)
	return updatedPV, nil
}

// deleteStaleRestoredClaim deletes an unbound restored PVC created for an
// earlier restoreClaimName of the TrashedVolume using a single O(1) Get. It
// reports true if that claim already bound so the caller waits for the PV
// phase transition instead of overwriting claimRef.
func (r *TrashReconciler) deleteStaleRestoredClaim(
	ctx context.Context,
	reader client.Reader,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	prevName, target string,
) (bool, error) {
	prev := &corev1.PersistentVolumeClaim{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: tv.Namespace, Name: prevName}, prev); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if prev.Annotations[trash.AnnotationRestoredFrom] != tv.Name || prev.Spec.VolumeName != pv.Name {
		return false, nil
	}
	if prev.Status.Phase == corev1.ClaimBound {
		return true, nil
	}
	if !prev.DeletionTimestamp.IsZero() {
		return false, nil
	}
	// Do not ignore Conflict: if the claim concurrently became Bound, retrying
	// lets us detect Bound rather than overwriting pv.Spec.ClaimRef.
	deleted, err := deleteWithPreconditions(ctx, r.Client, prev)
	if err != nil {
		return false, err
	}
	if deleted {
		logf.FromContext(ctx).Info("Deleted stale restored PersistentVolumeClaim",
			"name", prev.Name, "namespace", prev.Namespace, "target", target)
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

	tv, err := r.getTrashedVolume(ctx, r.Client, pv)
	if err != nil {
		return err
	}
	if tv != nil {
		valid, _, _, err := r.validateRestoreTarget(ctx, pv, tv, nil, false)
		if err != nil {
			return err
		}
		if valid {
			if _, err := deleteWithPreconditions(ctx, r.Client, tv); err != nil {
				return err
			}
		}
	}

	patch := pvMergePatch{
		Metadata: pvMergeMetadata{
			Labels: map[string]*string{
				trash.LabelTrash: nil,
			},
			Annotations: map[string]*string{
				trash.AnnotationTrashedAt:        nil,
				trash.AnnotationExpireAt:         nil,
				trash.AnnotationTrashedVolume:    nil,
				trash.AnnotationTrashedVolumeUID: nil,
				trash.AnnotationClaimUID:         nil,
			},
		},
	}
	if _, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch); err != nil {
		return err
	}
	log.Info("Completed restoration of PersistentVolume", "name", pv.Name)
	return nil
}

func (r *TrashReconciler) reconcileExpiry(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	ns *metav1.PartialObjectMetadata,
	nsLoaded bool,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if pv.Status.Phase != corev1.VolumeReleased {
		log.Info("Skipped expiry for non-Released PersistentVolume", "name", pv.Name, "phase", pv.Status.Phase)
		return ctrl.Result{}, nil
	}

	now := r.now()
	expire, ok := trash.ExpireAtFrom(pv.Annotations)
	if !ok {
		if !nsLoaded {
			var err error
			ns, err = getNamespaceMeta(ctx, r.Client, pv.Spec.ClaimRef.Namespace)
			if err != nil {
				return ctrl.Result{}, err
			}
			nsLoaded = true
		}
		var nsAnn map[string]string
		if ns != nil {
			nsAnn = ns.Annotations
		}
		expire = now.Add(trash.RetentionFromAnnotations(nsAnn, r.DefaultRetention))
		updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
			Metadata: pvMergeMetadata{
				Annotations: map[string]*string{
					trash.AnnotationExpireAt: new(expire.UTC().Format(time.RFC3339)),
				},
			},
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		pv = updatedPV
	}

	if wait := expire.Sub(now); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	// Guard against informer cache lag on short retentions: if the cache had no
	// TrashedVolume yet the PV records a real view UID, check the API server
	// once before expiring so a concurrent restore=true is never missed.
	if tv == nil && r.APIReader != nil && hasRealTrashedVolume(pv.Annotations) {
		liveTV, err := r.getTrashedVolume(ctx, r.APIReader, pv)
		if err != nil {
			return ctrl.Result{}, err
		}
		if liveTV != nil {
			tv, _, _, err = r.validateTrashedVolume(ctx, pv, liveTV, ns, nsLoaded)
			if err != nil {
				return ctrl.Result{}, err
			}
			if tv != nil && tv.Spec.Restore {
				return r.executeRestore(ctx, pv, tv)
			}
		}
	}

	// Delete the TrashedVolume with preconditions first so a concurrent
	// restore=true patch fails with Conflict and aborts expiry.
	if tv != nil {
		if _, err := deleteWithPreconditions(ctx, r.Client, tv); err != nil {
			return ctrl.Result{}, err
		}
	}

	reclaimPolicy := trash.OriginalReclaimPolicy(pv.Annotations)
	patch := pvMergePatch{
		Metadata: pvMergeMetadata{
			Labels: map[string]*string{
				trash.LabelManaged: nil,
				trash.LabelTrash:   nil,
			},
			Annotations: map[string]*string{
				trash.AnnotationOriginalReclaimPolicy: nil,
				trash.AnnotationTrashedAt:             nil,
				trash.AnnotationExpireAt:              nil,
				trash.AnnotationTrashedVolume:         nil,
				trash.AnnotationTrashedVolumeUID:      nil,
				trash.AnnotationClaimUID:              nil,
				trash.AnnotationNamespaceUID:          nil,
			},
		},
		Spec: &pvMergeSpec{
			PersistentVolumeReclaimPolicy: new(reclaimPolicy),
		},
	}
	if _, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("Released expired PersistentVolume for reclamation",
		"name", pv.Name,
		"reclaimPolicy", reclaimPolicy)
	return ctrl.Result{}, nil
}

func deleteWithPreconditions(ctx context.Context, c client.Client, obj client.Object) (bool, error) {
	uid := obj.GetUID()
	rv := obj.GetResourceVersion()
	err := c.Delete(ctx, obj, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	if apierrors.IsNotFound(err) {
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

func isRelevantTrashPV(o client.Object) bool {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !trash.IsManaged(pv.Labels) || !pv.DeletionTimestamp.IsZero() {
		return false
	}
	return pv.Status.Phase == corev1.VolumeReleased || trash.IsTrashed(pv.Labels)
}

func claimRefEqual(a, b *corev1.ObjectReference) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Namespace == b.Namespace &&
		a.Name == b.Name &&
		a.UID == b.UID &&
		a.ResourceVersion == b.ResourceVersion
}

func trashPVChanged(oldPV, newPV *corev1.PersistentVolume) bool {
	if !isRelevantTrashPV(oldPV) {
		return true
	}
	return oldPV.Status.Phase != newPV.Status.Phase ||
		oldPV.Spec.PersistentVolumeReclaimPolicy != newPV.Spec.PersistentVolumeReclaimPolicy ||
		trash.IsTrashed(oldPV.Labels) != trash.IsTrashed(newPV.Labels) ||
		!claimRefEqual(oldPV.Spec.ClaimRef, newPV.Spec.ClaimRef) ||
		oldPV.Annotations[trash.AnnotationExpireAt] != newPV.Annotations[trash.AnnotationExpireAt] ||
		oldPV.Annotations[trash.AnnotationTrashedVolume] != newPV.Annotations[trash.AnnotationTrashedVolume] ||
		oldPV.Annotations[trash.AnnotationTrashedVolumeUID] != newPV.Annotations[trash.AnnotationTrashedVolumeUID] ||
		oldPV.Annotations[trash.AnnotationNamespaceUID] != newPV.Annotations[trash.AnnotationNamespaceUID] ||
		oldPV.Annotations[trash.AnnotationClaimUID] != newPV.Annotations[trash.AnnotationClaimUID]
}

// SetupWithManager registers TrashReconciler with the Manager.
func (r *TrashReconciler) SetupWithManager(mgr ctrl.Manager) error {
	managedPV := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isRelevantTrashPV(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPV, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			newPV, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 || oldPV.ResourceVersion == newPV.ResourceVersion {
				return false
			}
			return isRelevantTrashPV(newPV) && trashPVChanged(oldPV, newPV)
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
		DeleteFunc: func(e event.DeleteEvent) bool {
			tv, ok := e.Object.(*voltrashv1alpha1.TrashedVolume)
			return ok && tv.Spec.Restore
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolume{}, builder.WithPredicates(managedPV)).
		Watches(&voltrashv1alpha1.TrashedVolume{}, handler.EnqueueRequestsFromMapFunc(r.byTrashedVolume), builder.WithPredicates(tvPredicate)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-trash").
		Complete(r)
}
