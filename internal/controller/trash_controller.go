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
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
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
	eventReasonTrashed                      = "Trashed"
	eventReasonInvalidRetention             = "InvalidRetention"
	eventReasonRetentionCapped              = "RetentionCapped"
	eventReasonRetentionExtended            = "RetentionExtended"
	eventReasonExtendRejected               = "ExtendRejected"
	eventReasonRestoring                    = "Restoring"
	eventReasonRestored                     = "Restored"
	eventReasonRestoreConflict              = "RestoreConflict"
	eventReasonRestoreInvalid               = "RestoreInvalid"
	eventReasonPurgeInvalid                 = "PurgeInvalid"
	eventReasonPurgeDisabled                = "PurgeDisabled"
	eventReasonInvalidAllowPurge            = "InvalidAllowPurge"
	eventReasonPurged                       = "Purged"
	eventReasonExpired                      = "Expired"
	eventReasonExpiringSoon                 = "ExpiringSoon"
	eventReasonExpiryPaused                 = "ExpiryPaused"
	eventReasonInvalidQuota                 = "InvalidQuota"
	eventReasonTrashQuotaExceeded           = "TrashQuotaExceeded"
	eventReasonTrashQuotaEvicted            = "TrashQuotaEvicted"
	eventReasonOriginalReclaimPolicyUnknown = "OriginalReclaimPolicyUnknown"

	eventActionTrash      = "Trash"
	eventActionExtend     = "Extend"
	eventActionRestore    = "Restore"
	eventActionPurge      = "Purge"
	eventActionExpire     = "Expire"
	eventActionQuotaEvict = "QuotaEvict"

	msgPurgeDisabledGlobal = "Immediate purge is disabled by operator configuration"
	msgExpiryPaused        = "Automatic expiration reclamation is paused by operator configuration"

	maxTrackedConflicts        = 10000
	nsQuotaLockStripes         = 256
	freshTVPatchAttempts       = 3
	authenticTimeSkew          = 2 * time.Minute
	restorableBindPollInterval = 15 * time.Second
	optimisticQuotaGraceWindow = 2 * time.Second
)

var conflictBackoffSchedule = [...]time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	15 * time.Second,
	30 * time.Second,
	1 * time.Minute,
	2 * time.Minute,
	5 * time.Minute,
}

type conflictState struct {
	target   string
	attempts int
}

type quotaPVEntry struct {
	namespace string
	bytes     int64
	rv        uint64
	active    bool
	updatedAt time.Time
}

func parseRVUint(rv string) uint64 {
	if rv == "" {
		return 0
	}
	v, err := strconv.ParseUint(rv, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// namespaceQuotaTracker maintains O(1) per-namespace trashed volume counts and
// bytes from shared PV informer events plus RV-ordered optimistic local
// intake/reclaim updates so quota checks never scan/copy thousands of PVs on intake.
type namespaceQuotaTracker struct {
	attached atomic.Bool

	mu      sync.RWMutex
	byPV    map[string]quotaPVEntry
	nsCount map[string]int
	nsBytes map[string]int64
}

func (t *namespaceQuotaTracker) initLocked() {
	if t.byPV == nil {
		t.byPV = make(map[string]quotaPVEntry)
		t.nsCount = make(map[string]int)
		t.nsBytes = make(map[string]int64)
	}
}

func (t *namespaceQuotaTracker) recordTrashed(pvName, ns string, bytes int64, rv string, optimisticAt time.Time) {
	if pvName == "" || ns == "" {
		return
	}
	rvNum := parseRVUint(rv)
	t.mu.Lock()
	t.initLocked()
	if prev, ok := t.byPV[pvName]; ok {
		if rvNum > 0 && prev.rv > 0 && (rvNum < prev.rv || (rvNum == prev.rv && !prev.active)) {
			t.mu.Unlock()
			return
		}
		if prev.active && prev.namespace == ns && prev.bytes == bytes {
			if rvNum > prev.rv {
				prev.rv = rvNum
			}
			if optimisticAt.IsZero() {
				prev.updatedAt = time.Time{}
			}
			t.byPV[pvName] = prev
			t.mu.Unlock()
			return
		}
		if prev.active {
			t.decrementNSLocked(prev)
		}
		if prev.rv > rvNum {
			rvNum = prev.rv
		}
	}
	t.byPV[pvName] = quotaPVEntry{
		namespace: ns,
		bytes:     bytes,
		rv:        rvNum,
		active:    true,
		updatedAt: optimisticAt,
	}
	t.nsCount[ns]++
	t.nsBytes[ns] = saturatingAddInt64(t.nsBytes[ns], bytes)
	t.mu.Unlock()
}

func (t *namespaceQuotaTracker) recordRemoved(pvName, rv string, fromInformer bool) {
	if pvName == "" {
		return
	}
	rvNum := parseRVUint(rv)
	t.mu.Lock()
	t.initLocked()
	prev, ok := t.byPV[pvName]
	if ok {
		if rvNum > 0 && prev.rv > 0 && rvNum < prev.rv {
			t.mu.Unlock()
			return
		}
		if prev.active {
			t.decrementNSLocked(prev)
		}
		if fromInformer || (rvNum == 0 && prev.rv == 0) {
			delete(t.byPV, pvName)
		} else {
			t.byPV[pvName] = quotaPVEntry{
				rv:     max(prev.rv, rvNum),
				active: false,
			}
		}
	} else if !fromInformer && rvNum > 0 && len(t.byPV) < maxTrackedConflicts {
		t.byPV[pvName] = quotaPVEntry{
			rv:     rvNum,
			active: false,
		}
	}
	t.mu.Unlock()
}

func (t *namespaceQuotaTracker) decrementNSLocked(prev quotaPVEntry) {
	if n := t.nsCount[prev.namespace] - 1; n > 0 {
		t.nsCount[prev.namespace] = n
		t.nsBytes[prev.namespace] = max(t.nsBytes[prev.namespace]-prev.bytes, 0)
	} else {
		delete(t.nsCount, prev.namespace)
		delete(t.nsBytes, prev.namespace)
	}
}

func (t *namespaceQuotaTracker) observePV(obj any) {
	pv, ok := unwrapPVObject(obj)
	if !ok {
		return
	}
	if !pv.DeletionTimestamp.IsZero() ||
		pv.Status.Phase == corev1.VolumeBound ||
		!trash.IsManaged(pv.Labels) ||
		!trash.IsTrashed(pv.Labels) ||
		pv.Spec.ClaimRef == nil ||
		pv.Spec.ClaimRef.Namespace == "" {
		t.recordRemoved(pv.Name, pv.ResourceVersion, true)
		return
	}
	t.recordTrashed(pv.Name, pv.Spec.ClaimRef.Namespace, trash.PVStorageBytes(pv), pv.ResourceVersion, time.Time{})
}

func (t *namespaceQuotaTracker) deletePV(obj any) {
	pv, ok := unwrapPVObject(obj)
	if !ok {
		return
	}
	t.mu.Lock()
	if prev, exists := t.byPV[pv.Name]; exists {
		if prev.active {
			t.decrementNSLocked(prev)
		}
		delete(t.byPV, pv.Name)
	}
	t.mu.Unlock()
}

func (t *namespaceQuotaTracker) usageExcluding(ns, excludePV string) (int, int64) {
	t.mu.RLock()
	cnt := t.nsCount[ns]
	bytes := t.nsBytes[ns]
	if prev, ok := t.byPV[excludePV]; ok && prev.active && prev.namespace == ns {
		cnt--
		bytes -= prev.bytes
		if bytes < 0 {
			bytes = 0
		}
	}
	t.mu.RUnlock()
	return cnt, bytes
}

// reconcileNamespaceWithIndexed prunes any non-recent tracker entries for ns
// missing from indexedSet and reports whether a brand-new optimistic intake is
// still waiting to appear in the PV informer index.
func (t *namespaceQuotaTracker) reconcileNamespaceWithIndexed(
	ns, excludePV string,
	indexedSet map[string]struct{},
	now time.Time,
) (count int, bytes int64, hasInFlightLag bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for pvName, entry := range t.byPV {
		if !entry.active || entry.namespace != ns || pvName == excludePV {
			continue
		}
		if _, inIndex := indexedSet[pvName]; inIndex {
			continue
		}
		if !entry.updatedAt.IsZero() && now.Sub(entry.updatedAt) < optimisticQuotaGraceWindow {
			hasInFlightLag = true
			continue
		}
		t.decrementNSLocked(entry)
		delete(t.byPV, pvName)
	}
	cnt := t.nsCount[ns]
	b := t.nsBytes[ns]
	if prev, ok := t.byPV[excludePV]; ok && prev.active && prev.namespace == ns {
		cnt--
		b = max(b-prev.bytes, 0)
	}
	return cnt, b, hasInFlightLag
}

func unwrapPVObject(obj any) (*corev1.PersistentVolume, bool) {
	if pv, ok := obj.(*corev1.PersistentVolume); ok {
		return pv, true
	}
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		pv, ok := tomb.Obj.(*corev1.PersistentVolume)
		return pv, ok
	}
	return nil, false
}

// TrashReconciler manages the lifecycle of Released managed PersistentVolumes:
// intake into trash, creating a one-shot TrashedVolume view, restoring or
// purging on user request, extending retention within policy bounds, and
// releasing expired volumes back to their original reclaim policy.
type TrashReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for live PVC/TV checks during active
	// restoration and stale-cache guards on expiry. Falls back to Client when nil.
	APIReader                     client.Reader
	DefaultRetention              time.Duration
	MaxRetention                  time.Duration
	AllowPurge                    bool
	PauseExpiry                   bool
	ExpiringSoonThreshold         time.Duration
	ExpiryJitter                  time.Duration
	MaxTrashedVolumesPerNamespace int
	MaxTrashedBytesPerNamespace   int64
	QuotaExceededPolicy           string
	Recorder                      events.EventRecorder
	Now                           func() time.Time
	MaxConcurrentReconciles       int

	pvIndexer    toolscache.Indexer
	quotaTracker namespaceQuotaTracker
	nsLocks      [nsQuotaLockStripes]sync.Mutex

	conflictMu sync.Mutex
	conflicts  map[string]conflictState
}

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=voltrash.scclabs.dev,resources=trashedvolumes/status,verbs=get;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *TrashReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *TrashReconciler) defaultRetention() time.Duration {
	if r.DefaultRetention > 0 {
		return r.DefaultRetention
	}
	return trash.DefaultRetention
}

func (r *TrashReconciler) lockNamespace(ns string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ns))
	mu := &r.nsLocks[h.Sum32()%nsQuotaLockStripes]
	mu.Lock()
	return mu.Unlock
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func (r *TrashReconciler) resolveRetentionFromMeta(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
) (time.Duration, error) {
	defaultRet := r.defaultRetention()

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
				"claimNamespace", ns.Name,
				"annotation", trash.AnnotationRetention,
				"value", raw,
				"error", parseErr.Error())
			recordEvent(r.Recorder, ns, pv, corev1.EventTypeWarning, eventReasonInvalidRetention, eventActionTrash,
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
				recordEvent(r.Recorder, sc, pv, corev1.EventTypeWarning, eventReasonInvalidRetention, eventActionTrash,
					"Invalid annotation %s=%q on StorageClass; falling back to default retention %s",
					trash.AnnotationRetention, raw, defaultRet)
			}
		}
	}

	// Level 3: Global --default-retention.
	if !found {
		resolved = defaultRet
	}

	if effectiveMax := r.effectiveMaxRetention(); resolved > effectiveMax {
		requested := resolved
		resolved = effectiveMax
		if sourceObj != nil {
			metrics.RecordOperation(metrics.OpRetention, metrics.ResultCapped)
			logf.FromContext(ctx).Info("Capped retention annotation to maximum retention",
				"sourceKind", sourceKind,
				"sourceName", sourceName,
				"requested", requested.String(),
				"effectiveMax", effectiveMax.String())
			recordEvent(r.Recorder, sourceObj, pv, corev1.EventTypeWarning, eventReasonRetentionCapped, eventActionTrash,
				"Retention annotation %s=%s exceeds maximum retention %s; capped to %s",
				trash.AnnotationRetention, requested, effectiveMax, effectiveMax)
		}
	}

	return resolved, nil
}

func (r *TrashReconciler) recordConflict(pvName, target string, alreadyConflicted bool) (time.Duration, bool) {
	r.conflictMu.Lock()
	defer r.conflictMu.Unlock()

	st, ok := r.conflicts[pvName]
	if !ok || st.target != target {
		if r.conflicts == nil {
			r.conflicts = make(map[string]conflictState)
		}
		if ok || len(r.conflicts) < maxTrackedConflicts {
			r.conflicts[pvName] = conflictState{target: target, attempts: 1}
			return conflictBackoffSchedule[0], !alreadyConflicted
		}
		// Map full: return max backoff cap rather than hot-looping at 1s.
		return conflictBackoffSchedule[len(conflictBackoffSchedule)-1], !alreadyConflicted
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

	// Any non-restoring trashed PV whose claimRef UID was cleared or redirected
	// to a restored PVC attempt must be locked back to its deleted claim UID
	// so a recreated namespace or unrelated claim can never bind to it.
	if pvClaimRefNeedsRelock(pv) {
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
	if pv.Annotations[trash.AnnotationPurging] == trash.ValueTrue && pv.Status.Phase == corev1.VolumeReleased {
		return ctrl.Result{}, r.reclaimPV(ctx, pv, nil, eventReasonPurged, eventActionPurge, metrics.OpPurge)
	}

	return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, "")
}

func originalClaimUID(pv *corev1.PersistentVolume) types.UID {
	if uid := types.UID(pv.Annotations[trash.AnnotationClaimUID]); uid != "" {
		return uid
	}
	return trash.AbandonedUID
}

func pvClaimRefNeedsRelock(pv *corev1.PersistentVolume) bool {
	if pv.Spec.ClaimRef == nil {
		return false
	}
	if pv.Spec.ClaimRef.UID == "" {
		return true
	}
	if orig := types.UID(pv.Annotations[trash.AnnotationClaimUID]); orig != "" && pv.Spec.ClaimRef.UID != orig {
		return true
	}
	return false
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
	return uid != "" && uid != trash.AbandonedTrashedVolumeUID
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
				"claimNamespace", ns.Name,
				"annotation", trash.AnnotationMaxTrashedVolumes,
				"value", raw,
				"error", err.Error())
			recordEvent(r.Recorder, ns, pv, corev1.EventTypeWarning, eventReasonInvalidQuota, eventActionTrash,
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
				"claimNamespace", ns.Name,
				"annotation", trash.AnnotationMaxTrashedBytes,
				"value", raw,
				"error", err.Error())
			recordEvent(r.Recorder, ns, pv, corev1.EventTypeWarning, eventReasonInvalidQuota, eventActionTrash,
				"Invalid annotation %s=%q on Namespace; falling back to global limit",
				trash.AnnotationMaxTrashedBytes, raw)
		} else if b > 0 && (maxBytes == 0 || b < maxBytes) {
			maxBytes = b
		}
	}

	return maxVolumes, maxBytes
}

type evictCandidate struct {
	pv      *corev1.PersistentVolume
	tv      *voltrashv1alpha1.TrashedVolume
	bytes   int64
	expUnix int64
	hasExp  bool
	trUnix  int64
	hasTr   bool
}

func compareOptionalUnix(a int64, okA bool, b int64, okB bool) int {
	if okA && okB {
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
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
	if cmp := compareOptionalUnix(a.expUnix, a.hasExp, b.expUnix, b.hasExp); cmp != 0 {
		return cmp
	}
	if cmp := compareOptionalUnix(a.trUnix, a.hasTr, b.trUnix, b.hasTr); cmp != 0 {
		return cmp
	}
	return strings.Compare(a.pv.Name, b.pv.Name)
}

func (r *TrashReconciler) lookupTrashedVolumeWithFallback(ctx context.Context, pv *corev1.PersistentVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	tv, err := r.getTrashedVolume(ctx, r.Client, pv)
	if err != nil {
		return nil, err
	}
	if tv == nil && r.APIReader != nil {
		return r.getTrashedVolume(ctx, r.APIReader, pv)
	}
	return tv, nil
}

// selectEvictionVictims sorts candidate PVs once using pre-parsed Unix timestamps
// and checks TrashedVolume / APIReader restore guards lazily ONLY for the top-k
// candidates needed to satisfy quota (O(k) instead of O(N_ns) API calls).
func (r *TrashReconciler) selectEvictionVictims(
	ctx context.Context,
	pvs []*corev1.PersistentVolume,
	incomingName string,
	ns *metav1.PartialObjectMetadata,
	currentCount int,
	currentBytes, incomingBytes int64,
	maxVolumes int,
	maxBytes int64,
) ([]evictCandidate, bool, error) {
	ordered := make([]evictCandidate, 0, len(pvs))
	var maxPossibleBytes int64
	for _, candPV := range pvs {
		if candPV.Name == incomingName ||
			!candPV.DeletionTimestamp.IsZero() ||
			!trash.IsManaged(candPV.Labels) ||
			!trash.IsTrashed(candPV.Labels) ||
			candPV.Status.Phase != corev1.VolumeReleased ||
			candPV.Spec.ClaimRef == nil ||
			candPV.Spec.ClaimRef.UID == "" {
			continue
		}
		b := trash.PVStorageBytes(candPV)
		exp, okExp := trash.ExpireAtFrom(candPV.Annotations)
		tr, okTr := trash.TrashedAtFrom(candPV.Annotations)
		ordered = append(ordered, evictCandidate{
			pv:      candPV,
			bytes:   b,
			expUnix: exp.Unix(),
			hasExp:  okExp,
			trUnix:  tr.Unix(),
			hasTr:   okTr,
		})
		maxPossibleBytes = saturatingAddInt64(maxPossibleBytes, b)
	}
	// Fast fail before sorting or calling APIReader if even evicting all
	// structurally eligible candidates cannot make room.
	if quotaExceeded(currentCount-len(ordered), max(currentBytes-maxPossibleBytes, int64(0)), incomingBytes, maxVolumes, maxBytes) {
		return nil, false, nil
	}

	slices.SortFunc(ordered, compareEvictCandidates)

	var victims []evictCandidate
	remCount := currentCount
	remBytes := currentBytes
	for i := range ordered {
		if !quotaExceeded(remCount, remBytes, incomingBytes, maxVolumes, maxBytes) {
			return victims, true, nil
		}
		cand := ordered[i]
		if hasRealTrashedVolume(cand.pv.Annotations) {
			tv, err := r.lookupTrashedVolumeWithFallback(ctx, cand.pv)
			if err != nil {
				return nil, false, err
			}
			if tv != nil {
				valid, _, _, err := r.validateRestoreTarget(ctx, cand.pv, tv, ns, true)
				if err != nil {
					return nil, false, err
				}
				if valid {
					if tv.Spec.Restore {
						continue
					}
					cand.tv = tv
				}
			}
		}
		victims = append(victims, cand)
		remCount--
		remBytes -= cand.bytes
		if remBytes < 0 {
			remBytes = 0
		}
	}
	if !quotaExceeded(remCount, remBytes, incomingBytes, maxVolumes, maxBytes) {
		return victims, true, nil
	}
	return nil, false, nil
}

func reclaimPVPatch(reclaimPolicy corev1.PersistentVolumeReclaimPolicy) pvMergePatch {
	return pvMergePatch{
		labels: []kvPatch{
			kvDelete(trash.LabelManaged),
			kvDelete(trash.LabelTrash),
		},
		annotations: []kvPatch{
			kvDelete(trash.AnnotationOriginalReclaimPolicy),
			kvDelete(trash.AnnotationTrashedAt),
			kvDelete(trash.AnnotationExpireAt),
			kvDelete(trash.AnnotationTrashedVolume),
			kvDelete(trash.AnnotationTrashedVolumeUID),
			kvDelete(trash.AnnotationClaimUID),
			kvDelete(trash.AnnotationNamespaceUID),
			kvDelete(trash.AnnotationPurging),
		},
		reclaimPolicy: reclaimPolicy,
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
	reclaimPolicy := restoreReclaimPolicy(ctx, r.Recorder, eventActionTrash, pv)
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, reclaimPVPatch(reclaimPolicy))
	if err != nil {
		return err
	}
	if r.quotaTracker.attached.Load() {
		r.quotaTracker.recordRemoved(pv.Name, updatedPV.ResourceVersion, false)
	}

	metrics.RecordOperation(metrics.OpQuota, metrics.ResultExceeded)
	regarding := client.Object(updatedPV)
	var related client.Object
	if ns != nil {
		regarding = ns
		related = updatedPV
	}
	recordEvent(r.Recorder, regarding, related, corev1.EventTypeWarning, eventReasonTrashQuotaExceeded, eventActionTrash,
		"Skipped trash intake for PersistentVolume %s because namespace %s quota would be exceeded (volumes=%d/%d, bytes=%d/%d); restored reclaim policy %s",
		pv.Name, pv.Spec.ClaimRef.Namespace, currentCount, maxVolumes, currentBytes, maxBytes, reclaimPolicy)
	logf.FromContext(ctx).Info("Skipped trash intake for PersistentVolume due to namespace quota",
		"claimNamespace", pv.Spec.ClaimRef.Namespace,
		"currentVolumes", currentCount,
		"maxVolumes", maxVolumes,
		"currentBytes", currentBytes,
		"maxBytes", maxBytes,
		"reclaimPolicy", reclaimPolicy)
	return nil
}

func isActiveTrashedNamespacePV(item *corev1.PersistentVolume, excludePV string) bool {
	return item.Name != excludePV &&
		item.DeletionTimestamp.IsZero() &&
		item.Status.Phase != corev1.VolumeBound &&
		trash.IsManaged(item.Labels) &&
		trash.IsTrashed(item.Labels)
}

func (r *TrashReconciler) loadEvictionPool(
	ctx context.Context,
	nsName, incomingPV string,
	currentCount int,
	currentBytes, incomingBytes int64,
	maxVolumes int,
	maxBytes int64,
) ([]*corev1.PersistentVolume, int, int64, bool, error) {
	nsPVs, err := lookupPVsByIndex(ctx, r.pvIndexer, r.Client, IndexPVByTrashedNamespace, nsName)
	if err != nil {
		return nil, currentCount, currentBytes, false, err
	}
	if !r.quotaTracker.attached.Load() {
		return nsPVs, currentCount, currentBytes, false, nil
	}
	indexedSet := make(map[string]struct{}, len(nsPVs))
	for _, item := range nsPVs {
		if isActiveTrashedNamespacePV(item, incomingPV) {
			indexedSet[item.Name] = struct{}{}
		}
	}
	if len(indexedSet) < currentCount {
		var hasInFlightLag bool
		currentCount, currentBytes, hasInFlightLag = r.quotaTracker.reconcileNamespaceWithIndexed(nsName, incomingPV, indexedSet, r.now())
		if !quotaExceeded(currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes) {
			return nsPVs, currentCount, currentBytes, true, nil
		}
		if hasInFlightLag && len(indexedSet) < currentCount {
			return nil, currentCount, currentBytes, false, apierrors.NewConflict(
				schema.GroupResource{Resource: "persistentvolumes"},
				incomingPV,
				fmt.Errorf("trashed PV cache for namespace %s awaiting in-flight intake (%d < %d)", nsName, len(indexedSet), currentCount),
			)
		}
	}
	return nsPVs, currentCount, currentBytes, false, nil
}

func (r *TrashReconciler) enforceNamespaceQuota(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
	maxVolumes int,
	maxBytes int64,
) (bool, error) {
	if maxVolumes == 0 && maxBytes == 0 {
		return false, nil
	}

	nsName := pv.Spec.ClaimRef.Namespace
	incomingBytes := trash.PVStorageBytes(pv)

	var currentCount int
	var currentBytes int64
	var nsPVs []*corev1.PersistentVolume

	if r.quotaTracker.attached.Load() {
		// O(1) incremental lookup: avoids copying N_ns PV structs when quota fits.
		currentCount, currentBytes = r.quotaTracker.usageExcluding(nsName, pv.Name)
		if !quotaExceeded(currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes) {
			return false, nil
		}
	} else {
		var err error
		nsPVs, err = lookupPVsByIndex(ctx, r.pvIndexer, r.Client, IndexPVByTrashedNamespace, nsName)
		if err != nil {
			return false, err
		}
		for _, item := range nsPVs {
			if !isActiveTrashedNamespacePV(item, pv.Name) {
				continue
			}
			currentCount++
			currentBytes = saturatingAddInt64(currentBytes, trash.PVStorageBytes(item))
		}
		if !quotaExceeded(currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes) {
			return false, nil
		}
	}

	policy := r.QuotaExceededPolicy
	if policy == "" {
		policy = trash.QuotaPolicySkip
	}
	if policy == trash.QuotaPolicyEvictOldest && !quotaExceeded(0, 0, incomingBytes, maxVolumes, maxBytes) {
		if nsPVs == nil {
			var fits bool
			var err error
			nsPVs, currentCount, currentBytes, fits, err = r.loadEvictionPool(ctx, nsName, pv.Name, currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes)
			if err != nil || fits {
				return false, err
			}
		}
		victims, ok, err := r.selectEvictionVictims(ctx, nsPVs, pv.Name, ns, currentCount, currentBytes, incomingBytes, maxVolumes, maxBytes)
		if err != nil {
			return false, err
		}
		if ok {
			for _, cand := range victims {
				if err := r.reclaimPVWithResult(ctx, cand.pv, cand.tv, eventReasonTrashQuotaEvicted, eventActionQuotaEvict, metrics.OpQuota, metrics.ResultEvicted); err != nil {
					return false, err
				}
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
	now := r.now().UTC().Truncate(time.Second)

	ns, err := getNamespaceMeta(ctx, r.Client, pv.Spec.ClaimRef.Namespace)
	if err != nil {
		return nil, nil, nil, false, err
	}
	if ns == nil && r.APIReader != nil && pv.Annotations[trash.AnnotationNamespaceUID] != "" {
		ns, err = getNamespaceMeta(ctx, r.APIReader, pv.Spec.ClaimRef.Namespace)
		if err != nil {
			return nil, nil, nil, false, err
		}
	}

	needsIntake := !trash.IsTrashed(pv.Labels)
	needsView := pv.Annotations[trash.AnnotationTrashedVolume] == ""

	if needsIntake {
		maxVolumes, maxBytes := r.resolveNamespaceQuota(ctx, pv, ns)
		if maxVolumes > 0 || maxBytes > 0 || r.quotaTracker.attached.Load() {
			unlock := r.lockNamespace(pv.Spec.ClaimRef.Namespace)
			defer unlock()
		}
		if maxVolumes > 0 || maxBytes > 0 {
			reclaimed, err := r.enforceNamespaceQuota(ctx, pv, ns, maxVolumes, maxBytes)
			if err != nil {
				return nil, nil, nil, false, err
			}
			if reclaimed {
				return pv, nil, ns, true, nil
			}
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

	var patch pvMergePatch
	if needsIntake {
		patch.labels = []kvPatch{kvSet(trash.LabelTrash, trash.ValueTrue)}
		if !hasTrashedAt {
			patch.annotations = append(patch.annotations, kvSet(trash.AnnotationTrashedAt, trash.FormatTime(trashedAt)))
		}
		patch.annotations = append(patch.annotations, kvSet(trash.AnnotationExpireAt, trash.FormatTime(expireAt)))
		if pv.Spec.ClaimRef.UID != "" {
			patch.annotations = append(patch.annotations, kvSet(trash.AnnotationClaimUID, string(pv.Spec.ClaimRef.UID)))
		}
	}

	var tv *voltrashv1alpha1.TrashedVolume
	var tvCreated bool
	if needsView {
		var tvName, tvUID string
		tv, tvName, tvUID, tvCreated, err = r.ensureViewObject(ctx, pv, ns, trashedAt, expireAt)
		if err != nil {
			return nil, nil, nil, false, err
		}
		patch.annotations = append(patch.annotations,
			kvSet(trash.AnnotationTrashedVolume, tvName),
			kvSet(trash.AnnotationTrashedVolumeUID, tvUID),
		)
	}

	updatedPV, err := r.patchIntakePV(ctx, pv, patch, tvCreated)
	if err != nil {
		return nil, nil, nil, false, err
	}
	if needsIntake {
		if r.quotaTracker.attached.Load() {
			r.quotaTracker.recordTrashed(pv.Name, pv.Spec.ClaimRef.Namespace, trash.PVStorageBytes(pv), updatedPV.ResourceVersion, r.now())
		}
		metrics.RecordOperation(metrics.OpTrash, metrics.ResultSuccess)
		regarding := client.Object(updatedPV)
		var related client.Object
		if tv != nil {
			regarding = tv
			related = updatedPV
		}
		recordEvent(r.Recorder, regarding, related, corev1.EventTypeNormal, eventReasonTrashed, eventActionTrash,
			"Moved PersistentVolume %s into trash until %s", pv.Name, trash.FormatTime(expireAt))
		log.Info("Moved Released PersistentVolume into trash",
			"claimNamespace", pv.Spec.ClaimRef.Namespace,
			"claim", pv.Spec.ClaimRef.Name,
			"expireAt", trash.FormatTime(expireAt))
	}
	return updatedPV, tv, ns, false, nil
}

// patchIntakePV applies the intake patch to pv. If a TrashedVolume was freshly
// created in this reconcile and the PV patch hits 409 Conflict, it re-fetches
// the live PV and retries in-place while still holding tv.UID so a concurrent
// tenant restore=true patch on the freshly created TV can never cause retry to
// hit AlreadyExists and brick the PV with AbandonedUID.
func (r *TrashReconciler) patchIntakePV(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	patch pvMergePatch,
	tvCreated bool,
) (*corev1.PersistentVolume, error) {
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err == nil || !tvCreated || !apierrors.IsConflict(err) {
		return updatedPV, err
	}
	reader := apiReaderOrClient(r.APIReader, r.Client)
	for range freshTVPatchAttempts {
		fresh := &corev1.PersistentVolume{}
		if getErr := reader.Get(ctx, types.NamespacedName{Name: pv.Name}, fresh); getErr != nil {
			return nil, getErr
		}
		if !fresh.DeletionTimestamp.IsZero() || !trash.IsManaged(fresh.Labels) || fresh.Status.Phase != corev1.VolumeReleased {
			return fresh, err
		}
		if fresh.Annotations[trash.AnnotationTrashedVolume] != "" {
			return fresh, nil
		}
		updatedPV, err = patchPVMerge(ctx, r.Client, fresh.Name, fresh.ResourceVersion, patch)
		if err == nil || !apierrors.IsConflict(err) {
			return updatedPV, err
		}
	}
	return nil, err
}

func (r *TrashReconciler) ensureViewObject(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	ns *metav1.PartialObjectMetadata,
	trashedAt, expireAt time.Time,
) (*voltrashv1alpha1.TrashedVolume, string, string, bool, error) {
	log := logf.FromContext(ctx)
	tvName := trash.TrashedVolumeName(pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.UID)

	// Only the namespace incarnation the claim lived in gets a view: a missing,
	// terminating, or recreated namespace (different UID) never gets one.
	if ns == nil {
		return nil, tvName, trash.AbandonedTrashedVolumeUID, false, nil
	}
	if !ns.DeletionTimestamp.IsZero() {
		log.Info("Skipped TrashedVolume for PersistentVolume in terminating namespace",
			"trashedVolume", tvName, "claimNamespace", ns.Name)
		return nil, tvName, trash.AbandonedTrashedVolumeUID, false, nil
	}
	if ns.UID == "" || string(ns.UID) != pv.Annotations[trash.AnnotationNamespaceUID] {
		log.Info("Skipped TrashedVolume for PersistentVolume from another namespace incarnation",
			"trashedVolume", tvName, "claimNamespace", ns.Name)
		return nil, tvName, trash.AbandonedTrashedVolumeUID, false, nil
	}

	candidate := buildTrashedVolume(pv, tvName, trashedAt, expireAt)
	createErr := r.Create(ctx, candidate)
	if createErr == nil {
		log.Info("Created TrashedVolume for PersistentVolume", "trashedVolume", tvName, "claimNamespace", candidate.Namespace)
		return candidate, tvName, string(candidate.UID), true, nil
	}
	if apierrors.IsAlreadyExists(createErr) {
		// Always read via APIReader (when available) so isAuthenticView inspects
		// full unstripped fields (Capacity, AccessModes, VolumeMode, Finalizers,
		// RestoreLabels, RestoreAnnotations).
		existing, getErr := r.getTrashedVolumeByName(ctx, apiReaderOrClient(r.APIReader, r.Client), pv.Spec.ClaimRef.Namespace, tvName)
		if getErr != nil {
			return nil, "", "", false, getErr
		}
		if existing == nil {
			return nil, "", "", false, createErr
		}
		if isAuthenticView(existing, pv, trashedAt, expireAt) {
			return existing, tvName, string(existing.UID), false, nil
		}
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultInvalid)
		recordEvent(r.Recorder, existing, pv, corev1.EventTypeWarning, eventReasonRestoreInvalid, eventActionRestore,
			"Rejected pre-existing conflicting TrashedVolume %s for PersistentVolume %s", tvName, pv.Name)
		log.Info("Blocked conflicting pre-existing TrashedVolume", "trashedVolume", tvName, "claimNamespace", existing.Namespace)
		return nil, tvName, trash.AbandonedTrashedVolumeUID, false, nil
	}
	if apierrors.IsNotFound(createErr) || apierrors.IsForbidden(createErr) {
		return nil, tvName, trash.AbandonedTrashedVolumeUID, false, nil
	}
	return nil, "", "", false, createErr
}

func volumeModeMatches(tvMode corev1.PersistentVolumeMode, pvMode *corev1.PersistentVolumeMode) bool {
	if pvMode == nil {
		return tvMode == ""
	}
	return tvMode == *pvMode
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func isAuthenticView(tv *voltrashv1alpha1.TrashedVolume, pv *corev1.PersistentVolume, expectedTrashedAt, expectedExpireAt time.Time) bool {
	if !tv.DeletionTimestamp.IsZero() ||
		len(tv.Finalizers) > 0 ||
		tv.Spec.Restore ||
		tv.Spec.Purge ||
		tv.Spec.ExtendUntil != nil ||
		tv.Spec.RestoreClaimName != "" ||
		len(tv.Spec.RestoreLabels) > 0 ||
		len(tv.Spec.RestoreAnnotations) > 0 ||
		tv.Spec.VolumeName != pv.Name ||
		tv.Spec.ClaimName != pv.Spec.ClaimRef.Name ||
		tv.Spec.StorageClassName != pv.Spec.StorageClassName ||
		!tv.Spec.Capacity.Equal(pv.Spec.Capacity[corev1.ResourceStorage]) ||
		!slices.Equal(tv.Spec.AccessModes, pv.Spec.AccessModes) ||
		!volumeModeMatches(tv.Spec.VolumeMode, pv.Spec.VolumeMode) {
		return false
	}
	if !expectedTrashedAt.IsZero() {
		if tv.Spec.TrashedAt.IsZero() || absDuration(tv.Spec.TrashedAt.Sub(expectedTrashedAt)) > authenticTimeSkew {
			return false
		}
	}
	if !expectedExpireAt.IsZero() {
		if tv.Spec.ExpireAt.IsZero() || absDuration(tv.Spec.ExpireAt.Sub(expectedExpireAt)) > authenticTimeSkew {
			return false
		}
	}
	return true
}

func buildTrashedVolume(pv *corev1.PersistentVolume, tvName string, trashedAt, expireAt time.Time) *voltrashv1alpha1.TrashedVolume {
	spec := voltrashv1alpha1.TrashedVolumeSpec{
		ClaimName:        pv.Spec.ClaimRef.Name,
		VolumeName:       pv.Name,
		Capacity:         pv.Spec.Capacity[corev1.ResourceStorage].DeepCopy(),
		StorageClassName: pv.Spec.StorageClassName,
		AccessModes:      slices.Clone(pv.Spec.AccessModes),
		TrashedAt:        metav1.NewTime(trashedAt.UTC().Truncate(time.Second)),
		ExpireAt:         metav1.NewTime(expireAt.UTC().Truncate(time.Second)),
		Restore:          false,
	}
	if pv.Spec.VolumeMode != nil {
		spec.VolumeMode = *pv.Spec.VolumeMode
	}

	tvLabels := make(map[string]string, 3)
	if sc, ok := trash.LabelValue(pv.Spec.StorageClassName); ok {
		tvLabels[trash.LabelStorageClass] = sc
	}
	if claim, ok := trash.LabelValue(pv.Spec.ClaimRef.Name); ok {
		tvLabels[trash.LabelClaim] = claim
	}
	if vol, ok := trash.LabelValue(pv.Name); ok {
		tvLabels[trash.LabelVolume] = vol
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
// it emits RestoreInvalid/PurgeInvalid/ExtendRejected feedback once (without
// spamming on repeated generation bumps) and returns nil so the caller can
// proceed to releaseAbandonedRestore or reconcileExpiry without deleting tv.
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
	if tv.Spec.Restore || tv.Spec.Purge || tv.Spec.ExtendUntil != nil {
		reason := eventReasonRestoreInvalid
		action := eventActionRestore
		op := metrics.OpRestore
		if !tv.Spec.Restore && tv.Spec.Purge {
			reason = eventReasonPurgeInvalid
			action = eventActionPurge
			op = metrics.OpPurge
		} else if !tv.Spec.Restore && !tv.Spec.Purge && tv.Spec.ExtendUntil != nil {
			reason = eventReasonRestoreInvalid
			action = eventActionExtend
			op = metrics.OpExtend
		}
		msg := fmt.Sprintf("TrashedVolume does not match PersistentVolume %s", pv.Name)
		alreadyReported := tv.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid
		if !alreadyReported {
			metrics.RecordOperation(op, metrics.ResultInvalid)
			recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, reason, action, "%s", msg)
			logf.FromContext(ctx).Info("Rejected action for invalid TrashedVolume",
				"trashedVolume", tv.Name, "claimNamespace", tv.Namespace, "action", action)
		}
		// Best-effort status feedback on unowned TV; never block PV lifecycle on error.
		// Only write status once per phase transition (or when ObservedGeneration is unset)
		// to prevent attacker generation-bump amplification.
		if !alreadyReported || tv.Status.ObservedGeneration == 0 {
			_ = r.syncStatus(ctx, tv, desiredStatus{
				phase:        voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid,
				message:      msg,
				readyStatus:  metav1.ConditionFalse,
				readyReason:  reason,
				readyMessage: msg,
			})
		}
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
	if expectedUID == "" || expectedUID == trash.AbandonedTrashedVolumeUID || string(tv.UID) != expectedUID {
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

func (r *TrashReconciler) cleanupStaleAttemptOnConflict(
	ctx context.Context,
	reader client.Reader,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	target string,
) (bool, error) {
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Name == "" || pv.Spec.ClaimRef.Name == target {
		return false, nil
	}
	hasBoundOther, err := r.deleteStaleRestoredClaim(ctx, reader, pv, tv, pv.Spec.ClaimRef.Name, target)
	if err != nil || hasBoundOther {
		return hasBoundOther, err
	}
	if pvClaimRefNeedsRelock(pv) {
		if _, err := r.releaseAbandonedRestore(ctx, pv); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (r *TrashReconciler) postponeRestoreConflict(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	target string,
	expirePtr *time.Time,
	msg, logMsg string,
	extraKV ...any,
) (ctrl.Result, error) {
	alreadyConflicted := tv.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreConflict &&
		tv.Status.RestoreClaimName == target
	delay, first := r.recordConflict(pv.Name, target, alreadyConflicted)
	if first {
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultConflict)
		recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonRestoreConflict, eventActionRestore, "%s", msg)
		kvs := append([]any{"trashedVolume", tv.Name, "claimNamespace", tv.Namespace, "targetClaim", target}, extraKV...)
		logf.FromContext(ctx).Info(logMsg, kvs...)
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

func (r *TrashReconciler) createRestoredClaim(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	target string,
	expirePtr *time.Time,
) (types.UID, ctrl.Result, bool, error) {
	liveTV := tv
	if r.APIReader != nil {
		fetched, err := r.getTrashedVolumeByName(ctx, r.APIReader, tv.Namespace, tv.Name)
		if err != nil {
			return "", ctrl.Result{}, true, err
		}
		if fetched == nil || fetched.UID != tv.UID {
			return "", ctrl.Result{}, true, nil
		}
		liveTV = fetched
	}
	if err := trash.ValidateRestoreLabels(liveTV.Spec.RestoreLabels); err != nil {
		return "", ctrl.Result{}, true, r.failRestoreInvalid(ctx, pv, liveTV, target, expirePtr, err.Error())
	}
	if err := trash.ValidateRestoreAnnotations(liveTV.Spec.RestoreAnnotations); err != nil {
		return "", ctrl.Result{}, true, r.failRestoreInvalid(ctx, pv, liveTV, target, expirePtr, err.Error())
	}

	pvc := buildRestoredPVC(pv, liveTV, target)
	if err := r.Create(ctx, pvc); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return "", ctrl.Result{RequeueAfter: 100 * time.Millisecond}, true, nil
		}
		if apierrors.IsInvalid(err) {
			return "", ctrl.Result{}, true, r.failRestoreInvalid(ctx, pv, liveTV, target, expirePtr,
				fmt.Sprintf("Failed to create restored PersistentVolumeClaim %s: %v", target, err))
		}
		if apierrors.IsForbidden(err) {
			msg := fmt.Sprintf("Failed to create restored PersistentVolumeClaim %s: %v", target, err)
			res, syncErr := r.postponeRestoreConflict(ctx, pv, liveTV, target, expirePtr, msg,
				"Postponed restoring TrashedVolume because PVC creation was forbidden", "error", err.Error())
			return "", res, true, syncErr
		}
		return "", ctrl.Result{}, true, err
	}
	metrics.RecordOperation(metrics.OpRestore, metrics.ResultStarted)
	recordEvent(r.Recorder, tv, pv, corev1.EventTypeNormal, eventReasonRestoring, eventActionRestore,
		"Created restored PersistentVolumeClaim %s for PersistentVolume %s", target, pv.Name)
	logf.FromContext(ctx).Info("Created restored PersistentVolumeClaim", "claim", target, "claimNamespace", tv.Namespace)
	return pvc.UID, ctrl.Result{}, false, nil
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
		if !isOurClaim || existing.Status.Phase == corev1.ClaimLost || !existing.DeletionTimestamp.IsZero() {
			hasBoundOther, err := r.cleanupStaleAttemptOnConflict(ctx, reader, pv, tv, target)
			if err != nil {
				return ctrl.Result{}, err
			}
			if hasBoundOther {
				return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
			}
			msg := fmt.Sprintf("PersistentVolumeClaim %s already exists; set spec.restoreClaimName or delete the existing claim", target)
			logMsg := "Postponed restoring TrashedVolume due to PersistentVolumeClaim name conflict"
			if isOurClaim && existing.Status.Phase != corev1.ClaimLost && !existing.DeletionTimestamp.IsZero() {
				msg = fmt.Sprintf("Waiting for terminating PersistentVolumeClaim %s to finish deletion", target)
				logMsg = "Postponed restoring TrashedVolume while target PersistentVolumeClaim is terminating"
			}
			return r.postponeRestoreConflict(ctx, pv, tv, target, expirePtr, msg, logMsg)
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

	// Create the restored PVC BEFORE updating pv.Spec.ClaimRef so ClaimRef.UID
	// is never cleared to empty (eliminating any hijack window on error/restart).
	if !pvcExists {
		uid, res, done, createErr := r.createRestoredClaim(ctx, pv, tv, target, expirePtr)
		if done {
			return res, createErr
		}
		restoredUID = uid
	}

	if claimRefNeedsAlign(pv.Spec.ClaimRef, tv.Namespace, target, restoredUID) {
		claimRefPatch := &pvMergeClaimRef{
			apiVersion:           "v1",
			kind:                 "PersistentVolumeClaim",
			namespace:            tv.Namespace,
			name:                 target,
			uid:                  restoredUID,
			clearUID:             restoredUID == "",
			clearResourceVersion: true,
		}
		patch := pvMergePatch{claimRef: claimRefPatch}
		if _, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("Aligned PersistentVolume claimRef for restoration",
			"claimNamespace", tv.Namespace, "targetClaim", target, "claimUID", restoredUID)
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

	return ctrl.Result{RequeueAfter: restorableBindPollInterval}, nil
}

func (r *TrashReconciler) failRestoreInvalid(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tv *voltrashv1alpha1.TrashedVolume,
	target string,
	expirePtr *time.Time,
	msg string,
) error {
	if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid || tv.Status.Message != msg {
		metrics.RecordOperation(metrics.OpRestore, metrics.ResultInvalid)
		recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonRestoreInvalid, eventActionRestore, "%s", msg)
		logf.FromContext(ctx).Info("Rejected restoration due to invalid restore specification",
			"trashedVolume", tv.Name, "claimNamespace", tv.Namespace, "reason", msg)
	}
	return r.syncStatus(ctx, tv, desiredStatus{
		phase:            voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid,
		expireAt:         expirePtr,
		restoreClaimName: target,
		message:          msg,
		readyStatus:      metav1.ConditionFalse,
		readyReason:      eventReasonRestoreInvalid,
		readyMessage:     msg,
	})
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
		logf.FromContext(ctx).Info("Skipped purge for non-Released PersistentVolume", "phase", pv.Status.Phase)
		return ctrl.Result{}, nil
	}
	if !r.AllowPurge {
		if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
			metrics.RecordOperation(metrics.OpPurge, metrics.ResultDisabled)
			recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonPurgeDisabled, eventActionPurge, "%s", msgPurgeDisabledGlobal)
			logf.FromContext(ctx).Info("Rejected purge because immediate purge is disabled",
				"trashedVolume", tv.Name, "claimNamespace", tv.Namespace)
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
					"claimNamespace", ns.Name,
					"annotation", trash.AnnotationAllowPurge,
					"value", raw)
				recordEvent(r.Recorder, ns, pv, corev1.EventTypeWarning, eventReasonInvalidAllowPurge, eventActionPurge,
					"Invalid annotation %s=%q on Namespace; treating immediate purge as disabled",
					trash.AnnotationAllowPurge, raw)
				recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonPurgeDisabled, eventActionPurge, "%s", msg)
			}
			return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, msg)
		}
		if present && !allowed {
			msg := fmt.Sprintf("Immediate purge is disabled by Namespace %s annotation %s=false", ns.Name, trash.AnnotationAllowPurge)
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled || tv.Status.Message != msg {
				metrics.RecordOperation(metrics.OpPurge, metrics.ResultDisabled)
				recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonPurgeDisabled, eventActionPurge, "%s", msg)
				logf.FromContext(ctx).Info("Rejected purge because immediate purge is disabled for Namespace",
					"trashedVolume", tv.Name, "claimNamespace", tv.Namespace)
			}
			return r.reconcileExpiry(ctx, pv, tv, ns, nsLoaded, msg)
		}
	}

	// Persist immediate expiry and purging intent on the PV before deleting
	// TrashedVolume so a crash or conflict after deleting the view still completes
	// reclamation immediately (even when --pause-expiry=true is enabled).
	now := r.now().UTC().Truncate(time.Second)
	if curExpire, ok := trash.ExpireAtFrom(pv.Annotations); !ok || curExpire.After(now) || pv.Annotations[trash.AnnotationPurging] != trash.ValueTrue {
		updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
			annotations: []kvPatch{
				kvSet(trash.AnnotationExpireAt, trash.FormatTime(now)),
				kvSet(trash.AnnotationPurging, trash.ValueTrue),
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
	uid := originalClaimUID(pv)
	if pv.Spec.ClaimRef.UID == uid {
		return pv, nil
	}
	patch := pvMergePatch{
		claimRef: &pvMergeClaimRef{
			uid:                  uid,
			clearResourceVersion: true,
		},
	}
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return nil, err
	}
	logf.FromContext(ctx).Info("Released PersistentVolume of abandoned restoration",
		"claimNamespace", pv.Spec.ClaimRef.Namespace, "claim", pv.Spec.ClaimRef.Name)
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
			"staleClaim", prev.Name, "claimNamespace", prev.Namespace, "targetClaim", target)
	}
	return false, nil
}

func claimRefNeedsAlign(ref *corev1.ObjectReference, ns, target string, restoredUID types.UID) bool {
	if ref == nil || ref.Namespace != ns || ref.Name != target {
		return true
	}
	if restoredUID != "" {
		// Do not require ref.ResourceVersion == "" once ref.UID already matches
		// restoredUID: kube-controller-manager populates ClaimRef.ResourceVersion
		// before setting pv.Status.Phase=Bound, and clearing it would fight bind.
		return ref.UID != restoredUID
	}
	if ref.UID == "" {
		return ref.ResourceVersion != ""
	}
	return true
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

	var tv *voltrashv1alpha1.TrashedVolume
	var err error
	if hasRealTrashedVolume(pv.Annotations) {
		tv, err = r.lookupTrashedVolumeWithFallback(ctx, pv)
	} else {
		tv, err = r.getTrashedVolume(ctx, r.Client, pv)
	}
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
		labels: []kvPatch{kvDelete(trash.LabelTrash)},
		annotations: []kvPatch{
			kvDelete(trash.AnnotationTrashedAt),
			kvDelete(trash.AnnotationExpireAt),
			kvDelete(trash.AnnotationTrashedVolume),
			kvDelete(trash.AnnotationTrashedVolumeUID),
			kvDelete(trash.AnnotationClaimUID),
			kvDelete(trash.AnnotationPurging),
		},
	}
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, patch)
	if err != nil {
		return err
	}
	if r.quotaTracker.attached.Load() {
		r.quotaTracker.recordRemoved(pv.Name, updatedPV.ResourceVersion, false)
	}
	metrics.RecordOperation(metrics.OpRestore, metrics.ResultSuccess)
	recordEvent(r.Recorder, updatedPV, nil, corev1.EventTypeNormal, eventReasonRestored, eventActionRestore,
		"Completed restoration of PersistentVolume %s", pv.Name)
	log.Info("Completed restoration of PersistentVolume")
	return nil
}

// effectiveMaxRetention returns the maximum total retention applied to intake
// annotations and TrashedVolume.spec.extendUntil. It never returns a non-positive
// value: when MaxRetention is unset (zero, e.g. a zero-value reconciler) it falls
// back to trash.DefaultMaxRetention so the cap can never be silently disabled, and
// it is raised to the configured default retention so the default itself is never
// capped below. Callers may apply it unconditionally.
func (r *TrashReconciler) effectiveMaxRetention() time.Duration {
	base := r.MaxRetention
	if base <= 0 {
		base = trash.DefaultMaxRetention
	}
	return max(base, r.defaultRetention())
}

// reconcileExtend applies a tenant spec.extendUntil request monotonically onto
// the backing PV's expire-at annotation, always enforcing effectiveMaxRetention.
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
		msg := fmt.Sprintf("Expiration extended to %s", trash.FormatTime(current))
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
	// effectiveMaxRetention is always positive, so the cap is applied unconditionally.
	maxDeadline := trashedAt.Add(r.effectiveMaxRetention()).UTC().Truncate(time.Second)
	if requested.After(maxDeadline) {
		msg := fmt.Sprintf("Requested extendUntil %s exceeds maximum retention deadline %s",
			trash.FormatTime(requested), trash.FormatTime(maxDeadline))
		prev := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
		if prev == nil || prev.Status != metav1.ConditionFalse || prev.Reason != eventReasonExtendRejected || prev.Message != msg {
			metrics.RecordOperation(metrics.OpExtend, metrics.ResultRejected)
			recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonExtendRejected, eventActionExtend, "%s", msg)
			logf.FromContext(ctx).Info("Rejected retention extension for PersistentVolume",
				"claimNamespace", tv.Namespace, "trashedVolume", tv.Name,
				"requested", trash.FormatTime(requested), "maxDeadline", trash.FormatTime(maxDeadline))
		}
		return pv, current, &metav1.Condition{
			Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
			Status:  metav1.ConditionFalse,
			Reason:  eventReasonExtendRejected,
			Message: msg,
		}, msg, nil
	}

	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
		annotations: []kvPatch{kvSet(trash.AnnotationExpireAt, trash.FormatTime(requested))},
	})
	if err != nil {
		return pv, current, nil, "", err
	}

	metrics.RecordOperation(metrics.OpExtend, metrics.ResultSuccess)
	msg := fmt.Sprintf("Expiration extended to %s", trash.FormatTime(requested))
	recordEvent(r.Recorder, tv, updatedPV, corev1.EventTypeNormal, eventReasonRetentionExtended, eventActionExtend,
		"Extended expiration of PersistentVolume %s to %s", pv.Name, trash.FormatTime(requested))
	logf.FromContext(ctx).Info("Extended expiration of PersistentVolume",
		"claimNamespace", tv.Namespace, "trashedVolume", tv.Name, "expireAt", trash.FormatTime(requested))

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
		log.Info("Skipped expiry for non-Released PersistentVolume", "phase", pv.Status.Phase)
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
		expire = now.UTC().Truncate(time.Second).Add(retention)
		updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, pvMergePatch{
			annotations: []kvPatch{kvSet(trash.AnnotationExpireAt, trash.FormatTime(expire))},
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		pv = updatedPV
	}

	var extendCond *metav1.Condition
	var extendMsg string
	if tv != nil {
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

func deterministicJitter(key string, maxJitter time.Duration) time.Duration {
	if maxJitter <= 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return time.Duration(h.Sum64() % uint64(maxJitter))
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
			msg := fmt.Sprintf("TrashedVolume will expire at %s", trash.FormatTime(expire))
			prev := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon)
			if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
				recordEvent(r.Recorder, tv, pv, corev1.EventTypeWarning, eventReasonExpiringSoon, eventActionExpire, "%s", msg)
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
	if r.ExpiryJitter > 0 && requeueAfter > 10*time.Second {
		capJitter := min(r.ExpiryJitter, requeueAfter/20)
		if capJitter > 0 {
			requeueAfter += deterministicJitter(pv.Name, capJitter)
		}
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
		readyMessage:          fmt.Sprintf("Volume retained in trash until %s", trash.FormatTime(expire)),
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

// restoreReclaimPolicy resolves the reclaim policy to restore on a managed PV
// that is leaving voltrash protection (expiry, purge, quota eviction). It fails
// safe: a missing, empty, or unrecognized original-reclaim-policy annotation
// yields Retain, never Delete, because restoring Delete would let the CSI
// destroy the backing storage while the recovery view is already gone. The
// conservative fallback is observable via a Warning Event and a log line.
func restoreReclaimPolicy(ctx context.Context, recorder events.EventRecorder, action string, pv *corev1.PersistentVolume) corev1.PersistentVolumeReclaimPolicy {
	policy, ok := trash.KnownOriginalReclaimPolicy(pv.Annotations)
	if ok {
		return policy
	}
	recordEvent(recorder, pv, nil, corev1.EventTypeWarning, eventReasonOriginalReclaimPolicyUnknown, action,
		"Original reclaim policy annotation %s on PersistentVolume %s is missing or unrecognized; failing safe to Retain",
		trash.AnnotationOriginalReclaimPolicy, pv.Name)
	logf.FromContext(ctx).Info("Original reclaim policy unknown, failing safe to Retain",
		"pv", pv.Name, "action", action, "reclaimPolicy", policy)
	return policy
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

	reclaimPolicy := restoreReclaimPolicy(ctx, r.Recorder, eventAction, pv)
	updatedPV, err := patchPVMerge(ctx, r.Client, pv.Name, pv.ResourceVersion, reclaimPVPatch(reclaimPolicy))
	if err != nil {
		return err
	}
	if r.quotaTracker.attached.Load() {
		r.quotaTracker.recordRemoved(pv.Name, updatedPV.ResourceVersion, false)
	}

	metrics.RecordOperation(metricOp, metricResult)
	recordEvent(r.Recorder, updatedPV, nil, corev1.EventTypeNormal, eventReason, eventAction,
		"Released PersistentVolume %s for reclamation with policy %s", pv.Name, reclaimPolicy)
	logf.FromContext(ctx).Info("Released PersistentVolume for reclamation",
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

func conditionMatches(cur []metav1.Condition, condType string, want *metav1.Condition, gen int64) bool {
	existing := apimeta.FindStatusCondition(cur, condType)
	if want == nil {
		return existing == nil
	}
	if existing == nil {
		return false
	}
	return existing.Status == want.Status &&
		existing.ObservedGeneration == gen &&
		existing.Reason == want.Reason &&
		existing.Message == want.Message
}

// statusMatches checks whether cur already matches want without allocating or
// DeepCopying tv, making no-op reconciles zero-alloc.
func statusMatches(cur *voltrashv1alpha1.TrashedVolumeStatus, gen int64, want *desiredStatus) bool {
	if cur.ObservedGeneration != gen ||
		cur.Phase != want.phase ||
		cur.RestoreClaimName != want.restoreClaimName ||
		cur.Message != want.message {
		return false
	}
	if want.expireAt == nil {
		if cur.ExpireAt != nil {
			return false
		}
	} else if cur.ExpireAt == nil || !cur.ExpireAt.Time.UTC().Truncate(time.Second).Equal(want.expireAt.UTC().Truncate(time.Second)) {
		return false
	}

	expectedCount := 1
	if want.extendCondition != nil {
		expectedCount++
	}
	if want.expiringSoonCondition != nil {
		expectedCount++
	}
	if want.expiryPausedCondition != nil {
		expectedCount++
	}
	if len(cur.Conditions) != expectedCount {
		return false
	}

	readyWant := metav1.Condition{
		Type:    voltrashv1alpha1.ConditionTypeReady,
		Status:  want.readyStatus,
		Reason:  want.readyReason,
		Message: want.readyMessage,
	}
	return conditionMatches(cur.Conditions, voltrashv1alpha1.ConditionTypeReady, &readyWant, gen) &&
		conditionMatches(cur.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended, want.extendCondition, gen) &&
		conditionMatches(cur.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon, want.expiringSoonCondition, gen) &&
		conditionMatches(cur.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused, want.expiryPausedCondition, gen)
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

type tvStatusPatchMeta struct {
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type tvStatusPatchBody struct {
	ObservedGeneration int64                               `json:"observedGeneration"`
	Phase              voltrashv1alpha1.TrashedVolumePhase `json:"phase"`
	ExpireAt           *metav1.Time                        `json:"expireAt"`
	RestoreClaimName   *string                             `json:"restoreClaimName"`
	Message            *string                             `json:"message"`
	Conditions         []metav1.Condition                  `json:"conditions"`
}

type tvStatusMergePatch struct {
	Metadata tvStatusPatchMeta `json:"metadata"`
	Status   tvStatusPatchBody `json:"status"`
}

// syncStatus writes tv.Status via a minimal RFC 7396 Status MergePatch only when
// the status actually differs from want, avoiding DeepCopy on no-op reconciles
// and never re-sending Spec over the wire.
func (r *TrashReconciler) syncStatus(ctx context.Context, tv *voltrashv1alpha1.TrashedVolume, want desiredStatus) error {
	if statusMatches(&tv.Status, tv.Generation, &want) {
		return nil
	}

	conditions := slices.Clone(tv.Status.Conditions)
	apimeta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               voltrashv1alpha1.ConditionTypeReady,
		Status:             want.readyStatus,
		ObservedGeneration: tv.Generation,
		Reason:             want.readyReason,
		Message:            want.readyMessage,
	})
	setOrRemoveCondition(&conditions, voltrashv1alpha1.ConditionTypeRetentionExtended, want.extendCondition, tv.Generation)
	setOrRemoveCondition(&conditions, voltrashv1alpha1.ConditionTypeExpiringSoon, want.expiringSoonCondition, tv.Generation)
	setOrRemoveCondition(&conditions, voltrashv1alpha1.ConditionTypeExpiryPaused, want.expiryPausedCondition, tv.Generation)

	var expireMeta *metav1.Time
	if want.expireAt != nil {
		t := metav1.NewTime(want.expireAt.UTC().Truncate(time.Second))
		expireMeta = &t
	}
	var restoreClaimPtr *string
	if want.restoreClaimName != "" {
		restoreClaimPtr = &want.restoreClaimName
	}
	var msgPtr *string
	if want.message != "" {
		msgPtr = &want.message
	}

	patchPayload := tvStatusMergePatch{
		Metadata: tvStatusPatchMeta{ResourceVersion: tv.ResourceVersion},
		Status: tvStatusPatchBody{
			ObservedGeneration: tv.Generation,
			Phase:              want.phase,
			ExpireAt:           expireMeta,
			RestoreClaimName:   restoreClaimPtr,
			Message:            msgPtr,
			Conditions:         conditions,
		},
	}
	data, err := json.Marshal(&patchPayload)
	if err != nil {
		return err
	}
	target := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      tv.Name,
			Namespace: tv.Namespace,
		},
	}
	return r.Status().Patch(ctx, target, client.RawPatch(types.MergePatchType, data))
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

// byTrashedVolume maps a TrashedVolume event to its backing PV while silently
// dropping forged, nonexistent, unmanaged, or cross-namespace TrashedVolumes so
// an attacker cannot flood the PV workqueue or bypass conflict backoff.
func (r *TrashReconciler) byTrashedVolume(ctx context.Context, o client.Object) []reconcile.Request {
	tv, ok := o.(*voltrashv1alpha1.TrashedVolume)
	if !ok || tv.Spec.VolumeName == "" {
		return nil
	}
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, types.NamespacedName{Name: tv.Spec.VolumeName}, pv); err != nil {
		return nil
	}
	if !trash.IsManaged(pv.Labels) || !trash.IsTrashed(pv.Labels) {
		return nil
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != tv.Namespace {
		return nil
	}
	if expectedTV := pv.Annotations[trash.AnnotationTrashedVolume]; expectedTV != "" && expectedTV != tv.Name {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: tv.Spec.VolumeName}}}
}

func (r *TrashReconciler) trashedPVsInNamespace(ctx context.Context, o client.Object) []reconcile.Request {
	pvs, err := lookupPVsByIndex(ctx, r.pvIndexer, r.Client, IndexPVByTrashedNamespace, o.GetName())
	if err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(pvs))
	for _, pv := range pvs {
		if pv.Status.Phase == corev1.VolumeReleased {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: pv.Name}})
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
		oldPV.Annotations[trash.AnnotationClaimUID] != newPV.Annotations[trash.AnnotationClaimUID] ||
		oldPV.Annotations[trash.AnnotationPurging] != newPV.Annotations[trash.AnnotationPurging]
}

func tvSpecChanged(oldTV, newTV *voltrashv1alpha1.TrashedVolume) bool {
	return oldTV.Spec.Restore != newTV.Spec.Restore ||
		oldTV.Spec.RestoreClaimName != newTV.Spec.RestoreClaimName ||
		oldTV.Spec.Purge != newTV.Spec.Purge ||
		!equalMetaTime(oldTV.Spec.ExtendUntil, newTV.Spec.ExtendUntil)
}

func (r *TrashReconciler) attachQuotaTracker(ctx context.Context, k8sCache cache.Cache) error {
	pvInf, err := k8sCache.GetInformer(ctx, &corev1.PersistentVolume{})
	if err != nil {
		return err
	}
	if _, err := pvInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { r.quotaTracker.observePV(obj) },
		UpdateFunc: func(oldObj, obj any) {
			if o, ok1 := oldObj.(metav1.Object); ok1 {
				if n, ok2 := obj.(metav1.Object); ok2 && n.GetResourceVersion() != "" && o.GetResourceVersion() == n.GetResourceVersion() {
					return
				}
			}
			r.quotaTracker.observePV(obj)
		},
		DeleteFunc: func(obj any) { r.quotaTracker.deletePV(obj) },
	}); err != nil {
		return err
	}
	r.quotaTracker.attached.Store(true)
	return nil
}

// SetupWithManager registers TrashReconciler with the Manager.
func (r *TrashReconciler) SetupWithManager(mgr ctrl.Manager) error {
	pvIndexer, err := registerPVIndexes(context.Background(), mgr.GetCache(), mgr.GetFieldIndexer(), map[string]client.IndexerFunc{
		IndexPVByTrashedNamespace: IndexPVByTrashedNamespaceFunc,
	})
	if err != nil {
		return err
	}
	r.pvIndexer = pvIndexer
	if err := r.attachQuotaTracker(context.Background(), mgr.GetCache()); err != nil {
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
			if !ok1 || !ok2 {
				return false
			}
			// Ignore restore-metadata-only edits when restore=false (blocking
			// reconcile storms); when restore=true, generation bumps still wake
			// reconciliation so tenants can fix invalid restoreLabels/Annotations.
			return tvSpecChanged(oldTV, newTV) || (newTV.Spec.Restore && oldTV.Generation != newTV.Generation)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			tv, ok := e.Object.(*voltrashv1alpha1.TrashedVolume)
			return ok && tv.Spec.Restore
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	nsAllowPurgePredicate := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil || e.ObjectOld.GetResourceVersion() == e.ObjectNew.GetResourceVersion() {
				return false
			}
			oldVal, oldOK := e.ObjectOld.GetAnnotations()[trash.AnnotationAllowPurge]
			newVal, newOK := e.ObjectNew.GetAnnotations()[trash.AnnotationAllowPurge]
			return oldOK != newOK || oldVal != newVal
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolume{}, builder.WithPredicates(managedPV)).
		Watches(&voltrashv1alpha1.TrashedVolume{}, handler.EnqueueRequestsFromMapFunc(r.byTrashedVolume), builder.WithPredicates(tvPredicate)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.trashedPVsInNamespace), builder.OnlyMetadata, builder.WithPredicates(nsAllowPurgePredicate)).
		WithOptions(ctrlconfig.Options{MaxConcurrentReconciles: maxConcurrent(r.MaxConcurrentReconciles)}).
		Named("voltrash-trash").
		Complete(r)
}
