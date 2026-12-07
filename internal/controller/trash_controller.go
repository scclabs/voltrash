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
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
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
	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	eventReasonTrashed            = "Trashed"
	eventReasonInvalidRetention   = "InvalidRetention"
	eventReasonRetentionCapped    = "RetentionCapped"
	eventReasonRetentionExtended  = "RetentionExtended"
	eventReasonExtendRejected     = "ExtendRejected"
	eventReasonRestoring          = "Restoring"
	eventReasonRestored           = "Restored"
	eventReasonRestoreConflict    = "RestoreConflict"
	eventReasonRestoreInvalid     = "RestoreInvalid"
	eventReasonPurgeInvalid       = "PurgeInvalid"
	eventReasonPurgeDisabled      = "PurgeDisabled"
	eventReasonInvalidAllowPurge  = "InvalidAllowPurge"
	eventReasonPurged             = "Purged"
	eventReasonExpired            = "Expired"
	eventReasonExpiringSoon       = "ExpiringSoon"
	eventReasonExpiryPaused       = "ExpiryPaused"
	eventReasonInvalidQuota       = "InvalidQuota"
	eventReasonTrashQuotaExceeded = "TrashQuotaExceeded"
	eventReasonTrashQuotaEvicted  = "TrashQuotaEvicted"

	eventActionTrash      = "Trash"
	eventActionExtend     = "Extend"
	eventActionRestore    = "Restore"
	eventActionPurge      = "Purge"
	eventActionExpire     = "Expire"
	eventActionQuotaEvict = "QuotaEvict"

	msgPurgeDisabledGlobal = "Immediate purge is disabled by operator configuration"
	msgExpiryPaused        = "Automatic expiration reclamation is paused by operator configuration"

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
// intake into trash, creating a one-shot TrashedVolume view, restoring or
// purging on user request, extending retention within policy bounds, and
// releasing expired volumes back to their original reclaim policy.
type TrashReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for live PVC checks during active
	// restoration and stale-cache guards on expiry. Falls back to Client when nil.
	APIReader                     client.Reader
	DefaultRetention              time.Duration
	MaxRetention                  time.Duration
	AllowPurge                    bool
	PauseExpiry                   bool
	ExpiringSoonThreshold         time.Duration
	MaxTrashedVolumesPerNamespace int
	MaxTrashedBytesPerNamespace   int64
	QuotaExceededPolicy           string
	Recorder                      events.EventRecorder
	Now                           func() time.Time
	MaxConcurrentReconciles       int

	conflictMu sync.Mutex
	conflicts  map[string]conflictState
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *TrashReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *TrashReconciler) recordNormal(regarding, related client.Object, reason, action, note string, args ...any) {
	if r.Recorder == nil || regarding == nil {
		return
	}
	r.Recorder.Eventf(regarding, related, corev1.EventTypeNormal, reason, action, note, args...)
}

func (r *TrashReconciler) recordWarning(regarding, related client.Object, reason, action, note string, args ...any) {
	if r.Recorder == nil || regarding == nil {
		return
	}
	r.Recorder.Eventf(regarding, related, corev1.EventTypeWarning, reason, action, note, args...)
}

func (r *TrashReconciler) resolveRetentionFromMeta(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
) (time.Duration, error) {
	defaultRet := r.DefaultRetention
	if defaultRet <= 0 {
		defaultRet = trash.DefaultRetention
	}

	var (
		resolved   time.Duration
		sourceObj  client.Object
		sourceKind string
		sourceName string
		found      bool
	)

	// Level 1: Namespace annotation.
	if ns != nil {
		d, present, raw, parseErr := trash.ParseRetentionAnnotation(ns.Annotations)
		if present && parseErr == nil {
			resolved = d
			sourceObj = ns
			sourceKind = "Namespace"
			sourceName = ns.Name
			found = true
		} else if present {
			metrics.RecordOperation(metrics.OpRetention, metrics.ResultInvalid)
			logf.FromContext(ctx).Info("Ignored invalid retention annotation on Namespace",
				"namespace", ns.Name,
				"annotation", trash.AnnotationRetention,
				"value", raw,
				"error", parseErr.Error())
			r.recordWarning(ns, pv, eventReasonInvalidRetention, eventActionTrash,
				"Invalid annotation %s=%q on Namespace; falling back to StorageClass or default retention",
				trash.AnnotationRetention, raw)
		}
	}

	// Level 2: StorageClass annotation.
	if !found && pv.Spec.StorageClassName != "" {
		sc, err := getStorageClassMeta(ctx, r.Client, pv.Spec.StorageClassName)
		if err != nil {
			return 0, err
		}
		if sc != nil {
			d, present, raw, parseErr := trash.ParseRetentionAnnotation(sc.Annotations)
			if present && parseErr == nil {
				resolved = d
				sourceObj = sc
				sourceKind = "StorageClass"
				sourceName = sc.Name
				found = true
			} else if present {
				metrics.RecordOperation(metrics.OpRetention, metrics.ResultInvalid)
				logf.FromContext(ctx).Info("Ignored invalid retention annotation on StorageClass",
					"storageClass", sc.Name,
					"annotation", trash.AnnotationRetention,
					"value", raw,
					"defaultRetention", defaultRet.String(),
					"error", parseErr.Error())
				r.recordWarning(sc, pv, eventReasonInvalidRetention, eventActionTrash,
					"Invalid annotation %s=%q on StorageClass; falling back to default retention %s",
					trash.AnnotationRetention, raw, defaultRet)
			}
		}
	}

	// Level 3: Global --default-retention.
	if !found {
		resolved = defaultRet
	}

	if effectiveMax := r.effectiveMaxRetention(); effectiveMax > 0 && resolved > effectiveMax {
		requested := resolved
		resolved = effectiveMax
		if sourceObj != nil {
			metrics.RecordOperation(metrics.OpRetention, metrics.ResultCapped)
			logf.FromContext(ctx).Info("Capped retention annotation to maximum retention",
				"kind", sourceKind,
				"name", sourceName,
				"volume", pv.Name,
				"requested", requested.String(),
				"effectiveMax", effectiveMax.String())
			r.recordWarning(sourceObj, pv, eventReasonRetentionCapped, eventActionTrash,
				"Retention annotation %s=%s exceeds maximum retention %s; capped to %s",
				trash.AnnotationRetention, requested, effectiveMax, effectiveMax)
		}
	}

	return resolved, nil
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

	pv, tv, ns, nsLoaded, reclaimed, err := r.loadOrIntakePV(ctx, pv)
	if err != nil || reclaimed {
		return ctrl.Result{}, err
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
	if tv != nil && tv.Spec.Purge {
		return r.reconcilePurge(ctx, pv, tv, ns, nsLoaded)
	}

	return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, "")
}

func (r *TrashReconciler) loadOrIntakePV(
	ctx context.Context,
	pv *corev1.PersistentVolume,
) (*corev1.PersistentVolume, *voltrashv1alpha1.TrashedVolume, *metav1.PartialObjectMetadata, bool, bool, error) {
	if pv.Status.Phase == corev1.VolumeReleased && (!trash.IsTrashed(pv.Labels) || pv.Annotations[trash.AnnotationTrashedVolume] == "") {
		pv, tv, ns, reclaimed, err := r.intakeAndEnsureView(ctx, pv)
		if err != nil || reclaimed {
			return pv, nil, ns, true, reclaimed, err
		}
		if tv == nil && hasRealTrashedVolume(pv.Annotations) {
			tv, err = r.getTrashedVolume(ctx, r.Client, pv)
			if err != nil {
				return pv, nil, ns, true, false, err
			}
		}
		return pv, tv, ns, true, false, nil
	}
	tv, err := r.getTrashedVolume(ctx, r.Client, pv)
	if err != nil {
		return pv, nil, nil, false, false, err
	}
	return pv, tv, nil, false, false, nil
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

func getStorageClassMeta(ctx context.Context, r client.Reader, name string) (*metav1.PartialObjectMetadata, error) {
	if name == "" {
		return nil, nil
	}
	sc := newStorageClassMeta()
	if err := r.Get(ctx, types.NamespacedName{Name: name}, sc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return sc, nil
}

func hasRealTrashedVolume(annotations map[string]string) bool {
	if annotations[trash.AnnotationTrashedVolume] == "" {
		return false
	}
	uid := annotations[trash.AnnotationTrashedVolumeUID]
	return uid != "" && uid != string(trash.AbandonedUID)
}

func pvStorageBytes(pv *corev1.PersistentVolume) int64 {
	if qty := pv.Spec.Capacity.Storage(); qty != nil && qty.Value() > 0 {
		return qty.Value()
	}
	return 0
}

func quotaExceeded(count int, totalBytes, incomingBytes int64, maxVolumes int, maxBytes int64) bool {
	if maxVolumes > 0 && count+1 > maxVolumes {
		return true
	}
	if maxBytes > 0 && (totalBytes > maxBytes || incomingBytes > maxBytes-totalBytes) {
		return true
	}
	return false
}

func (r *TrashReconciler) resolveNamespaceQuota(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
) (int, int64) {
	maxVolumes := max(r.MaxTrashedVolumesPerNamespace, 0)
	maxBytes := max(r.MaxTrashedBytesPerNamespace, int64(0))
	if ns == nil {
		return maxVolumes, maxBytes
	}

	if raw := ns.Annotations[trash.AnnotationMaxTrashedVolumes]; raw != "" {
		v, err := trash.ParseMaxTrashedVolumes(raw)
		if err != nil {
			metrics.RecordOperation(metrics.OpQuota, metrics.ResultInvalid)
			logf.FromContext(ctx).Info("Ignored invalid max-trashed-volumes annotation on Namespace",
				"namespace", ns.Name,
				"annotation", trash.AnnotationMaxTrashedVolumes,
				"value", raw,
				"error", err.Error())
			r.recordWarning(ns, pv, eventReasonInvalidQuota, eventActionTrash,
				"Invalid annotation %s=%q on Namespace; falling back to global limit",
				trash.AnnotationMaxTrashedVolumes, raw)
		} else if v > 0 && (maxVolumes == 0 || v < maxVolumes) {
			maxVolumes = v
		}
	}

	if raw := ns.Annotations[trash.AnnotationMaxTrashedBytes]; raw != "" {
		b, err := trash.ParseMaxTrashedBytes(raw)
		if err != nil {
			metrics.RecordOperation(metrics.OpQuota, metrics.ResultInvalid)
			logf.FromContext(ctx).Info("Ignored invalid max-trashed-bytes annotation on Namespace",
				"namespace", ns.Name,
				"annotation", trash.AnnotationMaxTrashedBytes,
				"value", raw,
				"error", err.Error())
			r.recordWarning(ns, pv, eventReasonInvalidQuota, eventActionTrash,
				"Invalid annotation %s=%q on Namespace; falling back to global limit",
				trash.AnnotationMaxTrashedBytes, raw)
		} else if b > 0 && (maxBytes == 0 || b < maxBytes) {
			maxBytes = b
		}
	}

	return maxVolumes, maxBytes
}

type evictCandidate struct {
	pv    *corev1.PersistentVolume
	tv    *voltrashv1alpha1.TrashedVolume
	bytes int64
}

func compareOptionalTime(a time.Time, okA bool, b time.Time, okB bool) int {
	if okA && okB {
		return a.Compare(b)
	}
	if okA != okB {
		if okA {
			return -1
		}
		return 1
	}
	return 0
}

func compareEvictCandidates(a, b evictCandidate) int {
	expA, okExpA := trash.ExpireAtFrom(a.pv.Annotations)
	expB, okExpB := trash.ExpireAtFrom(b.pv.Annotations)
	if cmp := compareOptionalTime(expA, okExpA, expB, okExpB); cmp != 0 {
		return cmp
	}
	trA, okTrA := trash.TrashedAtFrom(a.pv.Annotations)
	trB, okTrB := trash.TrashedAtFrom(b.pv.Annotations)
	if cmp := compareOptionalTime(trA, okTrA, trB, okTrB); cmp != 0 {
		return cmp
	}
	return strings.Compare(a.pv.Name, b.pv.Name)
}

func (r *TrashReconciler) collectEvictableCandidates(
	ctx context.Context,
	items []corev1.PersistentVolume,
	incomingName string,
	ns *metav1.PartialObjectMetadata,
) ([]evictCandidate, int64, error) {
	candidates := make([]evictCandidate, 0, len(items))
	var totalEvictableBytes int64
	for i := range items {
		candPV := &items[i]
		if candPV.Name == incomingName ||
			!candPV.DeletionTimestamp.IsZero() ||
			!trash.IsManaged(candPV.Labels) ||
			!trash.IsTrashed(candPV.Labels) ||
			candPV.Status.Phase != corev1.VolumeReleased ||
			candPV.Spec.ClaimRef == nil ||
			candPV.Spec.ClaimRef.UID == "" {
			continue
		}
		var candTV *voltrashv1alpha1.TrashedVolume
		if hasRealTrashedVolume(candPV.Annotations) {
			tv, err := r.getTrashedVolume(ctx, r.Client, candPV)
			if err != nil {
				return nil, 0, err
			}
			if tv == nil && r.APIReader != nil {
				tv, err = r.getTrashedVolume(ctx, r.APIReader, candPV)
				if err != nil {
					return nil, 0, err
				}
			}
			if tv != nil {
				valid, _, _, err := r.validateRestoreTarget(ctx, candPV, tv, ns, true)
				if err != nil {
					return nil, 0, err
				}
				if valid {
					if tv.Spec.Restore {
						continue
					}
					candTV = tv
				}
			}
		}
		b := pvStorageBytes(candPV)
		candidates = append(candidates, evictCandidate{pv: candPV, tv: candTV, bytes: b})
		totalEvictableBytes += b
	}
	slices.SortFunc(candidates, compareEvictCandidates)
	return candidates, totalEvictableBytes, nil
}

func reclaimPVPatch(reclaimPolicy corev1.PersistentVolumeReclaimPolicy) pvMergePatch {
	return pvMergePatch{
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
}

func (r *TrashReconciler) skipIntakeOnQuotaExceeded(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
	currentCount int,
	currentBytes int64,
	maxVolumes int,
	maxBytes int64,
) error {
	reclaimPolicy := trash.OriginalReclaimPolicy(pv.Annotations)
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, reclaimPVPatch(reclaimPolicy))
	if err != nil {
		return err
	}

	metrics.RecordOperation(metrics.OpQuota, metrics.ResultExceeded)
	regarding := client.Object(updatedPV)
	var related client.Object
	if ns != nil {
		regarding = ns
		related = updatedPV
	}
	r.recordWarning(regarding, related, eventReasonTrashQuotaExceeded, eventActionTrash,
		"Skipped trash intake for PersistentVolume %s because namespace %s quota would be exceeded (volumes=%d/%d, bytes=%d/%d); restored reclaim policy %s",
		pv.Name, pv.Spec.ClaimRef.Namespace, currentCount, maxVolumes, currentBytes, maxBytes, reclaimPolicy)
	logf.FromContext(ctx).Info("Skipped trash intake for PersistentVolume due to namespace quota",
		"name", pv.Name,
		"namespace", pv.Spec.ClaimRef.Namespace,
		"currentVolumes", currentCount,
		"maxVolumes", maxVolumes,
		"currentBytes", currentBytes,
		"maxBytes", maxBytes,
		"reclaimPolicy", reclaimPolicy)
	return nil
}

func (r *TrashReconciler) enforceNamespaceQuota(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
) (bool, error) {
	maxVolumes, maxBytes := r.resolveNamespaceQuota(ctx, pv, ns)
	if maxVolumes == 0 && maxBytes == 0 {
		return false, nil
	}

	nsName := pv.Spec.ClaimRef.Namespace
	list := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, list, client.MatchingFields{IndexPVByTrashedNamespace: nsName}); err != nil {
		return false, err
	}

	var currentCount int
	var currentBytes int64
	for i := range list.Items {
		item := &list.Items[i]
		if item.Name == pv.Name || !item.DeletionTimestamp.IsZero() || !trash.IsManaged(item.Labels) || !trash.IsTrashed(item.Labels) {
			continue
		}
		currentCount++
		currentBytes += pvStorageBytes(item)
	}

	incomingBytes := pvStorageBytes(pv)
	if !quotaExceeded(currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes) {
		return false, nil
	}

	policy := r.QuotaExceededPolicy
	if policy == "" {
		policy = trash.QuotaPolicySkip
	}
	if policy == trash.QuotaPolicyEvictOldest && !quotaExceeded(0, 0, incomingBytes, maxVolumes, maxBytes) {
		candidates, evictableBytes, err := r.collectEvictableCandidates(ctx, list.Items, pv.Name, ns)
		if err != nil {
			return false, err
		}
		if !quotaExceeded(currentCount-len(candidates), currentBytes-evictableBytes, incomingBytes, maxVolumes, maxBytes) {
			for _, cand := range candidates {
				if !quotaExceeded(currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes) {
					break
				}
				if err := r.reclaimPVWithResult(ctx, cand.pv, cand.tv, eventReasonTrashQuotaEvicted, eventActionQuotaEvict, metrics.OpQuota, metrics.ResultEvicted); err != nil {
					return false, err
				}
				currentCount--
				currentBytes -= cand.bytes
			}
			return false, nil
		}
	}

	if err := r.skipIntakeOnQuotaExceeded(ctx, pv, ns, currentCount, currentBytes, maxVolumes, maxBytes); err != nil {
		return false, err
	}
	return true, nil
}

// intakeAndEnsureView marks a Released PV as trashed and performs one-shot
// TrashedVolume creation in a single PV Patch, using a single Namespace lookup.
func (r *TrashReconciler) intakeAndEnsureView(
	ctx context.Context,
	pv *corev1.PersistentVolume,
) (*corev1.PersistentVolume, *voltrashv1alpha1.TrashedVolume, *metav1.PartialObjectMetadata, bool, error) {
	log := logf.FromContext(ctx)
	now := r.now().UTC()

	ns, err := getNamespaceMeta(ctx, r.Client, pv.Spec.ClaimRef.Namespace)
	if err != nil {
		return nil, nil, nil, false, err
	}

	needsIntake := !trash.IsTrashed(pv.Labels)
	needsView := pv.Annotations[trash.AnnotationTrashedVolume] == ""

	if needsIntake {
		reclaimed, err := r.enforceNamespaceQuota(ctx, pv, ns)
		if err != nil {
			return nil, nil, nil, false, err
		}
		if reclaimed {
			return pv, nil, ns, true, nil
		}
	}

	trashedAt, hasTrashedAt := trash.TrashedAtFrom(pv.Annotations)
	if !hasTrashedAt {
		trashedAt = now
	}
	expireAt, hasExpireAt := trash.ExpireAtFrom(pv.Annotations)
	if !hasExpireAt {
		retention, err := r.resolveRetentionFromMeta(ctx, pv, ns)
		if err != nil {
			return nil, nil, nil, false, err
		}
		expireAt = now.Add(retention)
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
			return nil, nil, nil, false, err
		}
		patch.Metadata.Annotations[trash.AnnotationTrashedVolume] = new(tvName)
		patch.Metadata.Annotations[trash.AnnotationTrashedVolumeUID] = new(tvUID)
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return nil, nil, nil, false, err
	}
	if needsIntake {
		metrics.RecordOperation(metrics.OpTrash, metrics.ResultSuccess)
		regarding := client.Object(updatedPV)
		var related client.Object
		if tv != nil {
			regarding = tv
			related = updatedPV
		}
		r.recordNormal(regarding, related, eventReasonTrashed, eventActionTrash,
			"Moved PersistentVolume %s into trash until %s", pv.Name, expireAt.UTC().Format(time.RFC3339))
		log.Info("Moved Released PersistentVolume into trash",
			"name", pv.Name,
			"namespace", pv.Spec.ClaimRef.Namespace,
			"claim", pv.Spec.ClaimRef.Name,
			"expireAt", expireAt.UTC().Format(time.RFC3339))
	}
	return updatedPV, tv, ns, false, nil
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
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultInvalid)
		r.recordWarning(existing, pv, eventReasonRestoreInvalid, eventActionRestore,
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
		!tv.Spec.Purge &&
		tv.Spec.ExtendUntil == nil &&
		tv.Spec.RestoreClaimName == "" &&
		len(tv.Spec.RestoreLabels) == 0 &&
		len(tv.Spec.RestoreAnnotations) == 0 &&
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

	tvLabels := make(map[string]string, 3)
	if sc := pv.Spec.StorageClassName; sc != "" && len(validation.IsValidLabelValue(sc)) == 0 {
		tvLabels[trash.LabelStorageClass] = sc
	}
	if claim := pv.Spec.ClaimRef.Name; claim != "" && len(validation.IsValidLabelValue(claim)) == 0 {
		tvLabels[trash.LabelClaim] = claim
	}
	if pv.Name != "" && len(validation.IsValidLabelValue(pv.Name)) == 0 {
		tvLabels[trash.LabelVolume] = pv.Name
	}
	if len(tvLabels) == 0 {
		tvLabels = nil
	}

	return &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      tvName,
			Namespace: pv.Spec.ClaimRef.Namespace,
			Labels:    tvLabels,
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
	if tv.Spec.Restore || tv.Spec.Purge {
		reason := eventReasonRestoreInvalid
		action := eventActionRestore
		op := metrics.OpRestore
		if !tv.Spec.Restore && tv.Spec.Purge {
			reason = eventReasonPurgeInvalid
			action = eventActionPurge
			op = metrics.OpPurge
		}
		msg := fmt.Sprintf("TrashedVolume does not match PersistentVolume %s", pv.Name)
		if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid || tv.Status.ObservedGeneration != tv.Generation {
			metrics.RecordOperation(op, metrics.ResultInvalid)
			r.recordWarning(tv, pv, reason, action, "%s", msg)
			logf.FromContext(ctx).Info("Rejected action for invalid TrashedVolume",
				"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name, "action", action)
		}
		// Best-effort status feedback on unowned TV; never block PV lifecycle on error.
		_ = r.syncStatus(ctx, tv, desiredStatus{
			phase:        voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid,
			message:      msg,
			readyStatus:  metav1.ConditionFalse,
			readyReason:  reason,
			readyMessage: msg,
		})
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
		msg := fmt.Sprintf("TrashedVolume does not match PersistentVolume %s", pv.Name)
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultInvalid)
		r.recordWarning(tv, pv, eventReasonRestoreInvalid, eventActionRestore, "%s", msg)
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
	expirePtr := expirePtrFromPV(pv)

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
			msg := fmt.Sprintf("PersistentVolumeClaim %s already exists; set spec.restoreClaimName or delete the existing claim", target)
			if first {
				metrics.RecordOperation(metrics.OpRestore, metrics.ResultConflict)
				r.recordWarning(tv, pv, eventReasonRestoreConflict, eventActionRestore, "%s", msg)
				log.Info("Postponed restoring TrashedVolume due to PersistentVolumeClaim name conflict",
					"name", tv.Name, "namespace", tv.Namespace, "target", target)
			}
			if err := r.syncStatus(ctx, tv, desiredStatus{
				phase:            voltrashv1alpha1.TrashedVolumePhaseRestoreConflict,
				expireAt:         expirePtr,
				restoreClaimName: target,
				message:          msg,
				readyStatus:      metav1.ConditionFalse,
				readyReason:      eventReasonRestoreConflict,
				readyMessage:     msg,
			}); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: delay}, nil
		}
		if !existing.DeletionTimestamp.IsZero() {
			delay, _ := r.recordConflict(pv.Name, target)
			msg := fmt.Sprintf("Waiting for terminating PersistentVolumeClaim %s to finish deletion", target)
			if err := r.syncStatus(ctx, tv, desiredStatus{
				phase:            voltrashv1alpha1.TrashedVolumePhaseRestoreConflict,
				expireAt:         expirePtr,
				restoreClaimName: target,
				message:          msg,
				readyStatus:      metav1.ConditionFalse,
				readyReason:      eventReasonRestoreConflict,
				readyMessage:     msg,
			}); err != nil {
				return ctrl.Result{}, err
			}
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
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultStarted)
		r.recordNormal(tv, pv, eventReasonRestoring, eventActionRestore,
			"Created restored PersistentVolumeClaim %s for PersistentVolume %s", target, pv.Name)
		log.Info("Created restored PersistentVolumeClaim", "name", target, "namespace", tv.Namespace, "volume", pv.Name)
	}

	msg := fmt.Sprintf("Waiting for PersistentVolumeClaim %s to bind", target)
	if err := r.syncStatus(ctx, tv, desiredStatus{
		phase:            voltrashv1alpha1.TrashedVolumePhaseRestoring,
		expireAt:         expirePtr,
		restoreClaimName: target,
		message:          msg,
		readyStatus:      metav1.ConditionFalse,
		readyReason:      eventReasonRestoring,
		readyMessage:     msg,
	}); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// reconcilePurge handles immediate reclamation requested via spec.purge=true.
// When AllowPurge is disabled globally or tightened by Namespace annotation, it
// surfaces PurgeDisabled in status/events and preserves normal retention until ExpireAt.
func (r *TrashReconciler) reconcilePurge(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	ns *metav1.PartialObjectMetadata,
	nsLoaded bool,
) (ctrl.Result, error) {
	if pv.Status.Phase != corev1.VolumeReleased {
		logf.FromContext(ctx).Info("Skipped purge for non-Released PersistentVolume", "name", pv.Name, "phase", pv.Status.Phase)
		return ctrl.Result{}, nil
	}
	if !r.AllowPurge {
		if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
			metrics.RecordOperation(metrics.OpPurge, metrics.ResultDisabled)
			r.recordWarning(tv, pv, eventReasonPurgeDisabled, eventActionPurge, "%s", msgPurgeDisabledGlobal)
			logf.FromContext(ctx).Info("Rejected purge because immediate purge is disabled",
				"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
		}
		return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, msgPurgeDisabledGlobal)
	}

	if !nsLoaded {
		var err error
		ns, err = getNamespaceMeta(ctx, r.Client, tv.Namespace)
		if err != nil {
			return ctrl.Result{}, err
		}
		nsLoaded = true
	}
	if ns != nil {
		allowed, present, raw, parseErr := trash.ParseAllowPurgeAnnotation(ns.Annotations)
		if parseErr != nil {
			msg := fmt.Sprintf("Immediate purge is disabled because Namespace %s has invalid %s annotation", ns.Name, trash.AnnotationAllowPurge)
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled || tv.Status.Message != msg {
				metrics.RecordOperation(metrics.OpPurge, metrics.ResultDisabled)
				logf.FromContext(ctx).Info("Ignored invalid allow-purge annotation on Namespace; treating purge as disabled",
					"namespace", ns.Name,
					"annotation", trash.AnnotationAllowPurge,
					"value", raw,
					"volume", pv.Name)
				r.recordWarning(ns, pv, eventReasonInvalidAllowPurge, eventActionPurge,
					"Invalid annotation %s=%q on Namespace; treating immediate purge as disabled",
					trash.AnnotationAllowPurge, raw)
				r.recordWarning(tv, pv, eventReasonPurgeDisabled, eventActionPurge, "%s", msg)
			}
			return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, msg)
		}
		if present && !allowed {
			msg := fmt.Sprintf("Immediate purge is disabled by Namespace %s annotation %s=false", ns.Name, trash.AnnotationAllowPurge)
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled || tv.Status.Message != msg {
				metrics.RecordOperation(metrics.OpPurge, metrics.ResultDisabled)
				r.recordWarning(tv, pv, eventReasonPurgeDisabled, eventActionPurge, "%s", msg)
				logf.FromContext(ctx).Info("Rejected purge because immediate purge is disabled for Namespace",
					"name", tv.Name, "namespace", tv.Namespace, "volume", pv.Name)
			}
			return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, msg)
		}
	}

	// Persist immediate expiry on the PV before deleting TrashedVolume so a crash
	// or conflict after deleting the view still completes reclamation immediately.
	now := r.now().UTC().Truncate(time.Second)
	if curExpire, ok := trash.ExpireAtFrom(pv.Annotations); !ok || curExpire.After(now) {
		updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
			Metadata: pvMergeMetadata{
				Annotations: map[string]*string{
					trash.AnnotationExpireAt: new(now.Format(time.RFC3339)),
				},
			},
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		pv = updatedPV
	}

	if err := r.reclaimPV(ctx, pv, tv, eventReasonPurged, eventActionPurge, metrics.OpPurge); err != nil {
		return ctrl.Result{}, err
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

	var pvcLabels map[string]string
	for k, v := range tv.Spec.RestoreLabels {
		if trash.IsReservedMetadataKey(k) {
			continue
		}
		if pvcLabels == nil {
			pvcLabels = make(map[string]string, len(tv.Spec.RestoreLabels))
		}
		pvcLabels[k] = v
	}

	pvcAnnotations := make(map[string]string, len(tv.Spec.RestoreAnnotations)+1)
	for k, v := range tv.Spec.RestoreAnnotations {
		if trash.IsReservedMetadataKey(k) {
			continue
		}
		pvcAnnotations[k] = v
	}
	pvcAnnotations[trash.AnnotationRestoredFrom] = tv.Name

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        target,
			Namespace:   tv.Namespace,
			Labels:      pvcLabels,
			Annotations: pvcAnnotations,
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
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	metrics.RecordOperation(metrics.OpRestore, metrics.ResultSuccess)
	r.recordNormal(updatedPV, nil, eventReasonRestored, eventActionRestore,
		"Completed restoration of PersistentVolume %s", pv.Name)
	log.Info("Completed restoration of PersistentVolume", "name", pv.Name)
	return nil
}

func (r *TrashReconciler) effectiveMaxRetention() time.Duration {
	if r.MaxRetention <= 0 {
		return 0
	}
	defaultRet := r.DefaultRetention
	if defaultRet <= 0 {
		defaultRet = trash.DefaultRetention
	}
	return max(r.MaxRetention, defaultRet)
}

// reconcileExtend applies a tenant spec.extendUntil request monotonically onto
// the backing PV's expire-at annotation, enforcing MaxRetention when enabled.
func (r *TrashReconciler) reconcileExtend(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	currentExpire time.Time,
) (*corev1.PersistentVolume, time.Time, *metav1.Condition, string, error) {
	if tv == nil || tv.Spec.ExtendUntil == nil {
		return pv, currentExpire, nil, "", nil
	}

	requested := tv.Spec.ExtendUntil.Time.UTC().Truncate(time.Second)
	current := currentExpire.UTC().Truncate(time.Second)
	if !requested.After(current) {
		msg := fmt.Sprintf("Expiration extended to %s", current.Format(time.RFC3339))
		return pv, current, &metav1.Condition{
			Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
			Status:  metav1.ConditionTrue,
			Reason:  eventReasonRetentionExtended,
			Message: msg,
		}, "", nil
	}

	trashedAt, ok := trash.TrashedAtFrom(pv.Annotations)
	if !ok {
		trashedAt = tv.Spec.TrashedAt.Time.UTC().Truncate(time.Second)
	}
	if maxLimit := r.effectiveMaxRetention(); maxLimit > 0 {
		maxDeadline := trashedAt.Add(maxLimit).UTC().Truncate(time.Second)
		if requested.After(maxDeadline) {
			msg := fmt.Sprintf("Requested extendUntil %s exceeds maximum retention deadline %s",
				requested.Format(time.RFC3339), maxDeadline.Format(time.RFC3339))
			prev := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
			if prev == nil || prev.Status != metav1.ConditionFalse || prev.Reason != eventReasonExtendRejected || prev.Message != msg {
				metrics.RecordOperation(metrics.OpExtend, metrics.ResultRejected)
				r.recordWarning(tv, pv, eventReasonExtendRejected, eventActionExtend, "%s", msg)
				logf.FromContext(ctx).Info("Rejected retention extension for PersistentVolume",
					"name", pv.Name, "namespace", tv.Namespace, "trashedVolume", tv.Name,
					"requested", requested.Format(time.RFC3339), "maxDeadline", maxDeadline.Format(time.RFC3339))
			}
			return pv, current, &metav1.Condition{
				Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
				Status:  metav1.ConditionFalse,
				Reason:  eventReasonExtendRejected,
				Message: msg,
			}, msg, nil
		}
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
		Metadata: pvMergeMetadata{
			Annotations: map[string]*string{
				trash.AnnotationExpireAt: new(requested.Format(time.RFC3339)),
			},
		},
	})
	if err != nil {
		return pv, current, nil, "", err
	}

	metrics.RecordOperation(metrics.OpExtend, metrics.ResultSuccess)
	msg := fmt.Sprintf("Expiration extended to %s", requested.Format(time.RFC3339))
	r.recordNormal(tv, updatedPV, eventReasonRetentionExtended, eventActionExtend,
		"Extended expiration of PersistentVolume %s to %s", pv.Name, requested.Format(time.RFC3339))
	logf.FromContext(ctx).Info("Extended expiration of PersistentVolume",
		"name", pv.Name, "namespace", tv.Namespace, "trashedVolume", tv.Name, "expireAt", requested.Format(time.RFC3339))

	return updatedPV, requested, &metav1.Condition{
		Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
		Status:  metav1.ConditionTrue,
		Reason:  eventReasonRetentionExtended,
		Message: msg,
	}, "", nil
}

func (r *TrashReconciler) reconcileExpiry(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	ns *metav1.PartialObjectMetadata,
	nsLoaded bool,
	purgeDisabledMsg string,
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
		retention, err := r.resolveRetentionFromMeta(ctx, pv, ns)
		if err != nil {
			return ctrl.Result{}, err
		}
		expire = now.Add(retention)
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

	var extendCond *metav1.Condition
	var extendMsg string
	if tv != nil && purgeDisabledMsg == "" {
		var err error
		pv, expire, extendCond, extendMsg, err = r.reconcileExtend(ctx, pv, tv, expire)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	if r.PauseExpiry {
		pausedCond := &metav1.Condition{
			Type:    voltrashv1alpha1.ConditionTypeExpiryPaused,
			Status:  metav1.ConditionTrue,
			Reason:  eventReasonExpiryPaused,
			Message: msgExpiryPaused,
		}
		if err := r.syncWaitingStatus(ctx, tv, expire, extendCond, extendMsg, purgeDisabledMsg, nil, pausedCond); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if wait := expire.Sub(now); wait > 0 {
		return r.finishWaitingExpiry(ctx, pv, tv, expire, wait, extendCond, extendMsg, purgeDisabledMsg)
	}

	// Guard against informer cache lag on short retentions: if the cache had no
	// TrashedVolume yet the PV records a real view UID, check the API server
	// once before expiring so a concurrent restore=true or extendUntil is never missed.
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
			if tv != nil && tv.Spec.ExtendUntil != nil {
				pv, expire, extendCond, extendMsg, err = r.reconcileExtend(ctx, pv, tv, expire)
				if err != nil {
					return ctrl.Result{}, err
				}
				if wait := expire.Sub(now); wait > 0 {
					return r.finishWaitingExpiry(ctx, pv, tv, expire, wait, extendCond, extendMsg, "")
				}
			}
		}
	}

	if err := r.reclaimPV(ctx, pv, tv, eventReasonExpired, eventActionExpire, metrics.OpExpire); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *TrashReconciler) finishWaitingExpiry(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	expire time.Time,
	wait time.Duration,
	extendCond *metav1.Condition,
	extendMsg string,
	purgeDisabledMsg string,
) (ctrl.Result, error) {
	var expiringSoonCond *metav1.Condition
	requeueAfter := wait
	if tv != nil && r.ExpiringSoonThreshold > 0 {
		if wait <= r.ExpiringSoonThreshold {
			msg := fmt.Sprintf("TrashedVolume will expire at %s", expire.UTC().Format(time.RFC3339))
			prev := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon)
			if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
				r.recordWarning(tv, pv, eventReasonExpiringSoon, eventActionExpire, "%s", msg)
			}
			expiringSoonCond = &metav1.Condition{
				Type:    voltrashv1alpha1.ConditionTypeExpiringSoon,
				Status:  metav1.ConditionTrue,
				Reason:  eventReasonExpiringSoon,
				Message: msg,
			}
		} else {
			requeueAfter = wait - r.ExpiringSoonThreshold
		}
	}
	if err := r.syncWaitingStatus(ctx, tv, expire, extendCond, extendMsg, purgeDisabledMsg, expiringSoonCond, nil); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *TrashReconciler) syncWaitingStatus(
	ctx context.Context,
	tv *voltrashv1alpha1.TrashedVolume,
	expire time.Time,
	extendCond *metav1.Condition,
	extendMsg string,
	purgeDisabledMsg string,
	expiringSoonCond *metav1.Condition,
	expiryPausedCond *metav1.Condition,
) error {
	if tv == nil {
		return nil
	}
	want := desiredStatus{
		phase:                 voltrashv1alpha1.TrashedVolumePhaseTrashed,
		expireAt:              &expire,
		message:               extendMsg,
		readyStatus:           metav1.ConditionTrue,
		readyReason:           eventReasonTrashed,
		readyMessage:          fmt.Sprintf("Volume retained in trash until %s", expire.UTC().Format(time.RFC3339)),
		extendCondition:       extendCond,
		expiringSoonCondition: expiringSoonCond,
		expiryPausedCondition: expiryPausedCond,
	}
	if purgeDisabledMsg != "" {
		want.phase = voltrashv1alpha1.TrashedVolumePhasePurgeDisabled
		want.message = purgeDisabledMsg
		want.readyStatus = metav1.ConditionFalse
		want.readyReason = eventReasonPurgeDisabled
		want.readyMessage = purgeDisabledMsg
	}
	return r.syncStatus(ctx, tv, want)
}

func (r *TrashReconciler) reclaimPV(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	eventReason, eventAction, metricOp string,
) error {
	return r.reclaimPVWithResult(ctx, pv, tv, eventReason, eventAction, metricOp, metrics.ResultSuccess)
}

func (r *TrashReconciler) reclaimPVWithResult(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	eventReason, eventAction, metricOp, metricResult string,
) error {
	// Delete the TrashedVolume with preconditions first so a concurrent
	// restore=true or extendUntil patch fails with Conflict and aborts expiry.
	if tv != nil {
		if _, err := deleteWithPreconditions(ctx, r.Client, tv); err != nil {
			return err
		}
	}

	reclaimPolicy := trash.OriginalReclaimPolicy(pv.Annotations)
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, reclaimPVPatch(reclaimPolicy))
	if err != nil {
		return err
	}

	metrics.RecordOperation(metricOp, metricResult)
	r.recordNormal(updatedPV, nil, eventReason, eventAction,
		"Released PersistentVolume %s for reclamation with policy %s", pv.Name, reclaimPolicy)
	logf.FromContext(ctx).Info("Released PersistentVolume for reclamation",
		"name", pv.Name,
		"reason", eventReason,
		"reclaimPolicy", reclaimPolicy)
	return nil
}

type desiredStatus struct {
	phase                 voltrashv1alpha1.TrashedVolumePhase
	expireAt              *time.Time
	restoreClaimName      string
	message               string
	readyStatus           metav1.ConditionStatus
	readyReason           string
	readyMessage          string
	extendCondition       *metav1.Condition
	expiringSoonCondition *metav1.Condition
	expiryPausedCondition *metav1.Condition
}

func setOrRemoveCondition(conditions *[]metav1.Condition, condType string, desired *metav1.Condition, gen int64) {
	if desired != nil {
		cond := *desired
		cond.ObservedGeneration = gen
		apimeta.SetStatusCondition(conditions, cond)
	} else {
		apimeta.RemoveStatusCondition(conditions, condType)
	}
}

// syncStatus writes tv.Status only when it differs from the desired state,
// operating on a DeepCopy so cached objects (DefaultUnsafeDisableDeepCopy) are
// never mutated in place.
func (r *TrashReconciler) syncStatus(ctx context.Context, tv *voltrashv1alpha1.TrashedVolume, want desiredStatus) error {
	updated := tv.DeepCopy()
	updated.Status.ObservedGeneration = tv.Generation
	updated.Status.Phase = want.phase
	updated.Status.RestoreClaimName = want.restoreClaimName
	updated.Status.Message = want.message
	if want.expireAt != nil {
		t := metav1.NewTime(want.expireAt.UTC().Truncate(time.Second))
		updated.Status.ExpireAt = &t
	} else {
		updated.Status.ExpireAt = nil
	}

	apimeta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               voltrashv1alpha1.ConditionTypeReady,
		Status:             want.readyStatus,
		ObservedGeneration: tv.Generation,
		Reason:             want.readyReason,
		Message:            want.readyMessage,
	})
	setOrRemoveCondition(&updated.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended, want.extendCondition, tv.Generation)
	setOrRemoveCondition(&updated.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon, want.expiringSoonCondition, tv.Generation)
	setOrRemoveCondition(&updated.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused, want.expiryPausedCondition, tv.Generation)

	if statusEqual(&tv.Status, &updated.Status) {
		return nil
	}
	return r.Status().Update(ctx, updated)
}

func statusEqual(a, b *voltrashv1alpha1.TrashedVolumeStatus) bool {
	if a.ObservedGeneration != b.ObservedGeneration ||
		a.Phase != b.Phase ||
		a.RestoreClaimName != b.RestoreClaimName ||
		a.Message != b.Message ||
		!equalMetaTime(a.ExpireAt, b.ExpireAt) ||
		len(a.Conditions) != len(b.Conditions) {
		return false
	}
	for i := range a.Conditions {
		ca, cb := a.Conditions[i], b.Conditions[i]
		if ca.Type != cb.Type ||
			ca.Status != cb.Status ||
			ca.ObservedGeneration != cb.ObservedGeneration ||
			ca.Reason != cb.Reason ||
			ca.Message != cb.Message {
			return false
		}
	}
	return true
}

func equalMetaTime(a, b *metav1.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Time.UTC().Truncate(time.Second).Equal(b.Time.UTC().Truncate(time.Second))
}

func expirePtrFromPV(pv *corev1.PersistentVolume) *time.Time {
	if t, ok := trash.ExpireAtFrom(pv.Annotations); ok {
		return &t
	}
	return nil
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

func tvSpecChanged(oldTV, newTV *voltrashv1alpha1.TrashedVolume) bool {
	return oldTV.Spec.Restore != newTV.Spec.Restore ||
		oldTV.Spec.RestoreClaimName != newTV.Spec.RestoreClaimName ||
		oldTV.Spec.Purge != newTV.Spec.Purge ||
		!equalMetaTime(oldTV.Spec.ExtendUntil, newTV.Spec.ExtendUntil) ||
		!maps.Equal(oldTV.Spec.RestoreLabels, newTV.Spec.RestoreLabels) ||
		!maps.Equal(oldTV.Spec.RestoreAnnotations, newTV.Spec.RestoreAnnotations)
}

// SetupWithManager registers TrashReconciler with the Manager.
func (r *TrashReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := setupTrashFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	if _, err := mgr.GetCache().GetInformer(context.Background(), newStorageClassMeta()); err != nil {
		return err
	}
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
			return ok && (tv.Spec.Restore || tv.Spec.Purge || tv.Spec.ExtendUntil != nil)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldTV, ok1 := e.ObjectOld.(*voltrashv1alpha1.TrashedVolume)
			newTV, ok2 := e.ObjectNew.(*voltrashv1alpha1.TrashedVolume)
			return ok1 && ok2 && tvSpecChanged(oldTV, newTV)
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
