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

// Package metrics exposes Prometheus counters and informer-backed gauges for voltrash.
package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	// Operation label values for voltrash_operations_total.
	OpProtect   = "protect"
	OpUnprotect = "unprotect"
	OpTrash     = "trash"
	OpRestore   = "restore"
	OpExtend    = "extend"
	OpPurge     = "purge"
	OpExpire    = "expire"
	OpRetention = "retention"
	OpQuota     = "quota"

	// Result label values for voltrash_operations_total.
	ResultSuccess  = "success"
	ResultStarted  = "started"
	ResultConflict = "conflict"
	ResultInvalid  = "invalid"
	ResultRejected = "rejected"
	ResultDisabled = "disabled"
	ResultCapped   = "capped"
	ResultExceeded = "exceeded"
	ResultEvicted  = "evicted"

	labelStorageClass = "storageclass"
	labelNamespace    = "namespace"
	labelPhase        = "phase"
	phaseUnknown      = "Unknown"
)

var (
	// OperationsTotal counts voltrash lifecycle operations by operation and result.
	OperationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "voltrash_operations_total",
		Help: "Total number of voltrash lifecycle operations by operation and result.",
	}, []string{"operation", "result"})

	knownOperationResults = [...][2]string{
		{OpProtect, ResultSuccess},
		{OpUnprotect, ResultSuccess},
		{OpTrash, ResultSuccess},
		{OpRestore, ResultStarted},
		{OpRestore, ResultSuccess},
		{OpRestore, ResultConflict},
		{OpRestore, ResultInvalid},
		{OpExtend, ResultSuccess},
		{OpExtend, ResultInvalid},
		{OpExtend, ResultRejected},
		{OpPurge, ResultSuccess},
		{OpPurge, ResultDisabled},
		{OpPurge, ResultInvalid},
		{OpExpire, ResultSuccess},
		{OpRetention, ResultCapped},
		{OpRetention, ResultInvalid},
		{OpQuota, ResultExceeded},
		{OpQuota, ResultEvicted},
		{OpQuota, ResultInvalid},
	}

	managedVolumesDesc = prometheus.NewDesc(
		"voltrash_managed_volumes",
		"Current number of PersistentVolumes managed by voltrash.",
		[]string{labelStorageClass},
		nil,
	)
	trashedVolumesDesc = prometheus.NewDesc(
		"voltrash_trashed_volumes",
		"Current number of PersistentVolumes in the trash.",
		[]string{labelNamespace, labelStorageClass},
		nil,
	)
	trashedBytesDesc = prometheus.NewDesc(
		"voltrash_trashed_bytes",
		"Total storage capacity in bytes of PersistentVolumes currently in the trash.",
		[]string{labelNamespace, labelStorageClass},
		nil,
	)
	orphanTrashedVolumesDesc = prometheus.NewDesc(
		"voltrash_orphan_trashed_volumes",
		"Current number of trashed PersistentVolumes without an active owning TrashedVolume view.",
		[]string{labelStorageClass},
		nil,
	)
	orphanTrashedBytesDesc = prometheus.NewDesc(
		"voltrash_orphan_trashed_bytes",
		"Total storage capacity in bytes of orphaned trashed PersistentVolumes.",
		[]string{labelStorageClass},
		nil,
	)
	trashedVolumeObjectsDesc = prometheus.NewDesc(
		"voltrash_trashed_volume_objects",
		"Current number of TrashedVolume resources by status phase.",
		[]string{labelPhase},
		nil,
	)
	expiryPausedDesc = prometheus.NewDesc(
		"voltrash_expiry_paused",
		"Whether automatic expiration reclamation is paused (1 for paused, 0 for active).",
		nil,
		nil,
	)
	overdueTrashedVolumesDesc = prometheus.NewDesc(
		"voltrash_overdue_trashed_volumes",
		"Current number of trashed PersistentVolumes whose expiration time has passed.",
		[]string{labelStorageClass},
		nil,
	)
	expiringSoonVolumesDesc = prometheus.NewDesc(
		"voltrash_expiring_soon_volumes",
		"Current number of trashed PersistentVolumes expiring within the configured expiring-soon threshold.",
		[]string{labelStorageClass},
		nil,
	)
)

// Register registers voltrash operation counters (and optional collector) on reg,
// pre-initializing known (operation, result) counter series to 0 so Prometheus
// increase() alerts fire on the very first occurrence.
func Register(reg prometheus.Registerer, collectors ...prometheus.Collector) {
	for _, pair := range knownOperationResults {
		OperationsTotal.WithLabelValues(pair[0], pair[1]).Add(0)
	}
	reg.MustRegister(OperationsTotal)
	for _, col := range collectors {
		if col != nil {
			reg.MustRegister(col)
		}
	}
}

// RecordOperation increments voltrash_operations_total for the given operation and result.
func RecordOperation(operation, result string) {
	OperationsTotal.WithLabelValues(operation, result).Inc()
}

type nsSCKey struct {
	namespace    string
	storageClass string
}

type trashedPVState struct {
	namespace    string
	storageClass string
	nsUID        types.UID
	tvUID        types.UID
	phase        corev1.PersistentVolumePhase
	bytes        int64
	expireUnix   int64
	hasExpire    bool
	orphaned     bool
}

type tvState struct {
	uid        types.UID
	volumeName string
	phase      string
	active     bool
}

type liveTVEntry struct {
	count      int
	volumeName string
}

// scExpiryIndex tracks trashed PV expiration timestamps per StorageClass in
// minute buckets with per-second sub-buckets for exact boundary evaluation.
// Collect iterates O(distinct minutes) instead of O(N trashed volumes).
type scExpiryIndex struct {
	minutes map[int64]int64
	seconds map[int64]map[int64]int64
}

func floorDiv60(sec int64) int64 {
	if sec >= 0 {
		return sec / 60
	}
	return (sec - 59) / 60
}

func (idx *scExpiryIndex) add(expireUnix int64) {
	m := floorDiv60(expireUnix)
	if idx.minutes == nil {
		idx.minutes = make(map[int64]int64)
		idx.seconds = make(map[int64]map[int64]int64)
	}
	idx.minutes[m]++
	secMap := idx.seconds[m]
	if secMap == nil {
		secMap = make(map[int64]int64, 4)
		idx.seconds[m] = secMap
	}
	secMap[expireUnix]++
}

func (idx *scExpiryIndex) remove(expireUnix int64) {
	if idx.minutes == nil {
		return
	}
	m := floorDiv60(expireUnix)
	if n := idx.minutes[m] - 1; n > 0 {
		idx.minutes[m] = n
	} else {
		delete(idx.minutes, m)
	}
	if secMap := idx.seconds[m]; secMap != nil {
		if n := secMap[expireUnix] - 1; n > 0 {
			secMap[expireUnix] = n
		} else {
			delete(secMap, expireUnix)
			if len(secMap) == 0 {
				delete(idx.seconds, m)
			}
		}
	}
}

func (idx *scExpiryIndex) empty() bool {
	return len(idx.minutes) == 0
}

func (idx *scExpiryIndex) count(nowUnix, soonUnix int64, checkSoon bool) (overdue, soon int64) {
	nowMin := floorDiv60(nowUnix)
	var soonMin int64
	if checkSoon {
		soonMin = floorDiv60(soonUnix)
	}
	for m, cnt := range idx.minutes {
		if m < nowMin {
			overdue += cnt
			continue
		}
		if m == nowMin {
			for sec, scnt := range idx.seconds[m] {
				if sec <= nowUnix {
					overdue += scnt
				} else if checkSoon && sec <= soonUnix {
					soon += scnt
				}
			}
			continue
		}
		if !checkSoon {
			continue
		}
		if m < soonMin {
			soon += cnt
		} else if m == soonMin {
			for sec, scnt := range idx.seconds[m] {
				if sec <= soonUnix {
					soon += scnt
				}
			}
		}
	}
	return overdue, soon
}

// CollectorOption configures optional behavior of a Collector.
type CollectorOption func(*Collector)

// WithExpiryPaused configures the value reported by voltrash_expiry_paused.
func WithExpiryPaused(paused bool) CollectorOption {
	return func(c *Collector) {
		c.expiryPaused = paused
	}
}

// WithExpiringSoonThreshold configures the lookahead window for
// voltrash_expiring_soon_volumes. Non-positive durations disable reporting.
func WithExpiringSoonThreshold(d time.Duration) CollectorOption {
	return func(c *Collector) {
		c.expiringSoonThreshold = d
	}
}

// WithNow overrides the clock used for overdue and expiring-soon evaluation.
func WithNow(now func() time.Time) CollectorOption {
	return func(c *Collector) {
		c.now = now
	}
}

// Collector exports drift-free cluster gauges maintained incrementally from
// shared informer events in O(1) per scrape for counts/bytes/orphans and
// O(distinct expiry minutes) for overdue/expiring-soon gauges.
type Collector struct {
	elected               <-chan struct{}
	expiryPaused          bool
	expiringSoonThreshold time.Duration
	now                   func() time.Time

	mu           sync.RWMutex
	managedSC    map[string]string
	managedCount map[string]int64
	trashed      map[string]trashedPVState
	trashedCount map[nsSCKey]int64
	trashedBytes map[nsSCKey]int64
	orphanCount  map[string]int64
	orphanBytes  map[string]int64
	expiryBySC   map[string]*scExpiryIndex

	// Reverse indexes so Namespace/TrashedVolume changes only re-evaluate affected PVs.
	trashedByNS    map[string]map[string]struct{}
	trashedByTVUID map[types.UID]map[string]struct{}

	liveNS     map[string]types.UID
	tvs        map[types.NamespacedName]tvState
	liveTVUIDs map[types.UID]liveTVEntry
	phaseCount map[string]int64
}

// NewCollector returns a Prometheus Collector ready to attach to a manager's
// shared informers via SetupWithCache. When elected is non-nil (e.g. mgr.Elected()),
// standby replicas suppress cluster-wide gauges until they win leader election.
func NewCollector(elected <-chan struct{}, opts ...CollectorOption) *Collector {
	c := &Collector{
		elected:        elected,
		managedSC:      make(map[string]string),
		managedCount:   make(map[string]int64),
		trashed:        make(map[string]trashedPVState),
		trashedCount:   make(map[nsSCKey]int64),
		trashedBytes:   make(map[nsSCKey]int64),
		orphanCount:    make(map[string]int64),
		orphanBytes:    make(map[string]int64),
		expiryBySC:     make(map[string]*scExpiryIndex),
		trashedByNS:    make(map[string]map[string]struct{}),
		trashedByTVUID: make(map[types.UID]map[string]struct{}),
		liveNS:         make(map[string]types.UID),
		tvs:            make(map[types.NamespacedName]tvState),
		liveTVUIDs:     make(map[types.UID]liveTVEntry),
		phaseCount:     make(map[string]int64),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Collector) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func sameResourceVersion(oldObj, newObj any) bool {
	o, ok1 := oldObj.(metav1.Object)
	n, ok2 := newObj.(metav1.Object)
	if !ok1 || !ok2 {
		return false
	}
	rv := n.GetResourceVersion()
	return rv != "" && rv == o.GetResourceVersion()
}

// SetupWithCache registers zero-copy event handlers on the shared PersistentVolume,
// Namespace, and TrashedVolume informers.
func (c *Collector) SetupWithCache(ctx context.Context, k8sCache cache.Cache) error {
	pvInf, err := k8sCache.GetInformer(ctx, &corev1.PersistentVolume{})
	if err != nil {
		return err
	}
	if _, err := pvInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { c.ObservePV(obj) },
		UpdateFunc: func(oldObj, obj any) {
			if sameResourceVersion(oldObj, obj) {
				return
			}
			c.ObservePV(obj)
		},
		DeleteFunc: func(obj any) { c.DeletePV(obj) },
	}); err != nil {
		return err
	}

	nsMeta := &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
	}
	nsInf, err := k8sCache.GetInformer(ctx, nsMeta)
	if err != nil {
		return err
	}
	if _, err := nsInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { c.ObserveNamespace(obj) },
		UpdateFunc: func(oldObj, obj any) {
			if sameResourceVersion(oldObj, obj) {
				return
			}
			c.ObserveNamespace(obj)
		},
		DeleteFunc: func(obj any) { c.DeleteNamespace(obj) },
	}); err != nil {
		return err
	}

	tvInf, err := k8sCache.GetInformer(ctx, &voltrashv1alpha1.TrashedVolume{})
	if err != nil {
		return err
	}
	if _, err := tvInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { c.ObserveTrashedVolume(obj) },
		UpdateFunc: func(oldObj, obj any) {
			if sameResourceVersion(oldObj, obj) {
				return
			}
			c.ObserveTrashedVolume(obj)
		},
		DeleteFunc: func(obj any) { c.DeleteTrashedVolume(obj) },
	}); err != nil {
		return err
	}
	return nil
}

// ObservePV updates in-memory aggregates for an added or updated PersistentVolume.
func (c *Collector) ObservePV(obj any) {
	pv, ok := unwrapObject[*corev1.PersistentVolume](obj)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if !pv.DeletionTimestamp.IsZero() || !trash.IsManaged(pv.Labels) {
		c.removePVLocked(pv.Name)
		return
	}

	sc := pv.Spec.StorageClassName
	if prevSC, exists := c.managedSC[pv.Name]; !exists {
		c.managedSC[pv.Name] = sc
		c.managedCount[sc]++
	} else if prevSC != sc {
		decrementInt64(c.managedCount, prevSC)
		c.managedSC[pv.Name] = sc
		c.managedCount[sc]++
	}

	if !trash.IsTrashed(pv.Labels) || pv.Status.Phase == corev1.VolumeBound {
		c.removeTrashedPVLocked(pv.Name)
		return
	}

	var ns string
	if pv.Spec.ClaimRef != nil {
		ns = pv.Spec.ClaimRef.Namespace
	}
	expireAt, hasExpire := trash.ExpireAtFrom(pv.Annotations)
	var expireUnix int64
	if hasExpire {
		expireUnix = expireAt.Unix()
	}
	phase := pv.Status.Phase
	if phase == "" {
		phase = corev1.VolumeReleased
	}
	next := trashedPVState{
		namespace:    ns,
		storageClass: sc,
		nsUID:        types.UID(pv.Annotations[trash.AnnotationNamespaceUID]),
		tvUID:        types.UID(pv.Annotations[trash.AnnotationTrashedVolumeUID]),
		phase:        phase,
		bytes:        trash.PVStorageBytes(pv),
		expireUnix:   expireUnix,
		hasExpire:    hasExpire,
	}
	next.orphaned = c.evalOrphanLocked(pv.Name, next)

	if prev, exists := c.trashed[pv.Name]; exists {
		if prev == next {
			return
		}
		c.removeTrashedPVLocked(pv.Name)
	}
	c.addTrashedPVLocked(pv.Name, next)
}

// DeletePV removes a deleted PersistentVolume from in-memory aggregates.
func (c *Collector) DeletePV(obj any) {
	pv, ok := unwrapObject[*corev1.PersistentVolume](obj)
	if !ok {
		return
	}
	c.mu.Lock()
	c.removePVLocked(pv.Name)
	c.mu.Unlock()
}

func (c *Collector) removePVLocked(name string) {
	if prevSC, exists := c.managedSC[name]; exists {
		delete(c.managedSC, name)
		decrementInt64(c.managedCount, prevSC)
	}
	c.removeTrashedPVLocked(name)
}

func (c *Collector) addTrashedPVLocked(name string, st trashedPVState) {
	c.trashed[name] = st
	key := nsSCKey{namespace: st.namespace, storageClass: st.storageClass}
	c.trashedCount[key]++
	c.trashedBytes[key] += st.bytes
	if st.orphaned {
		c.orphanCount[st.storageClass]++
		c.orphanBytes[st.storageClass] += st.bytes
	}
	if st.hasExpire {
		idx := c.expiryBySC[st.storageClass]
		if idx == nil {
			idx = &scExpiryIndex{}
			c.expiryBySC[st.storageClass] = idx
		}
		idx.add(st.expireUnix)
	}
	addReverseIndex(c.trashedByNS, st.namespace, name)
	if st.tvUID != "" && st.tvUID != trash.AbandonedUID {
		addReverseIndex(c.trashedByTVUID, st.tvUID, name)
	}
}

func (c *Collector) removeTrashedPVLocked(name string) {
	prev, exists := c.trashed[name]
	if !exists {
		return
	}
	delete(c.trashed, name)

	key := nsSCKey{namespace: prev.namespace, storageClass: prev.storageClass}
	if n := c.trashedCount[key] - 1; n > 0 {
		c.trashedCount[key] = n
		c.trashedBytes[key] -= prev.bytes
	} else {
		delete(c.trashedCount, key)
		delete(c.trashedBytes, key)
	}
	if prev.orphaned {
		c.decrementOrphanLocked(prev.storageClass, prev.bytes)
	}
	if prev.hasExpire {
		if idx := c.expiryBySC[prev.storageClass]; idx != nil {
			idx.remove(prev.expireUnix)
			if idx.empty() {
				delete(c.expiryBySC, prev.storageClass)
			}
		}
	}
	removeReverseIndex(c.trashedByNS, prev.namespace, name)
	if prev.tvUID != "" && prev.tvUID != trash.AbandonedUID {
		removeReverseIndex(c.trashedByTVUID, prev.tvUID, name)
	}
}

func (c *Collector) decrementOrphanLocked(sc string, bytes int64) {
	if n := c.orphanCount[sc] - 1; n > 0 {
		c.orphanCount[sc] = n
		c.orphanBytes[sc] -= bytes
	} else {
		delete(c.orphanCount, sc)
		delete(c.orphanBytes, sc)
	}
}

func (c *Collector) evalOrphanLocked(pvName string, st trashedPVState) bool {
	if st.phase != corev1.VolumeReleased {
		return false
	}
	if st.namespace == "" {
		return true
	}
	liveNSUID, nsExists := c.liveNS[st.namespace]
	if !nsExists {
		return true
	}
	if st.nsUID == "" || liveNSUID != st.nsUID {
		return true
	}
	if st.tvUID == "" || st.tvUID == trash.AbandonedUID {
		return true
	}
	tvEntry, tvExists := c.liveTVUIDs[st.tvUID]
	if !tvExists || tvEntry.count == 0 {
		return true
	}
	if tvEntry.volumeName != "" && tvEntry.volumeName != pvName {
		return true
	}
	return false
}

func (c *Collector) refreshOrphansLocked(pvNames map[string]struct{}) {
	for pvName := range pvNames {
		st, ok := c.trashed[pvName]
		if !ok {
			continue
		}
		nowOrphan := c.evalOrphanLocked(pvName, st)
		if nowOrphan == st.orphaned {
			continue
		}
		if st.orphaned {
			c.decrementOrphanLocked(st.storageClass, st.bytes)
		} else {
			c.orphanCount[st.storageClass]++
			c.orphanBytes[st.storageClass] += st.bytes
		}
		st.orphaned = nowOrphan
		c.trashed[pvName] = st
	}
}

// ObserveNamespace updates the live namespace UID table for orphan detection.
// Accepts both metadata-only PartialObjectMetadata and full Namespace objects.
func (c *Collector) ObserveNamespace(obj any) {
	ns, ok := unwrapObject[metav1.Object](obj)
	if !ok {
		return
	}
	name := ns.GetName()
	live := ns.GetDeletionTimestamp().IsZero() && ns.GetUID() != ""
	uid := ns.GetUID()

	c.mu.Lock()
	prevUID, prevLive := c.liveNS[name]
	if live {
		if prevLive && prevUID == uid {
			c.mu.Unlock()
			return
		}
		c.liveNS[name] = uid
	} else {
		if !prevLive {
			c.mu.Unlock()
			return
		}
		delete(c.liveNS, name)
	}
	c.refreshOrphansLocked(c.trashedByNS[name])
	c.mu.Unlock()
}

// DeleteNamespace removes a deleted Namespace from the live namespace UID table.
func (c *Collector) DeleteNamespace(obj any) {
	ns, ok := unwrapObject[metav1.Object](obj)
	if !ok {
		return
	}
	name := ns.GetName()
	c.mu.Lock()
	if _, exists := c.liveNS[name]; exists {
		delete(c.liveNS, name)
		c.refreshOrphansLocked(c.trashedByNS[name])
	}
	c.mu.Unlock()
}

// ObserveTrashedVolume updates phase counts and live TrashedVolume UID tracking.
func (c *Collector) ObserveTrashedVolume(obj any) {
	tv, ok := unwrapObject[*voltrashv1alpha1.TrashedVolume](obj)
	if !ok {
		return
	}
	key := types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name}
	phase := string(tv.Status.Phase)
	if phase == "" {
		phase = phaseUnknown
	}
	next := tvState{
		uid:        tv.UID,
		volumeName: tv.Spec.VolumeName,
		phase:      phase,
		active:     tv.DeletionTimestamp.IsZero() && tv.UID != "",
	}

	c.mu.Lock()
	var prevUID types.UID
	var prevActive bool
	if prev, exists := c.tvs[key]; exists {
		if prev == next {
			c.mu.Unlock()
			return
		}
		prevUID = prev.uid
		prevActive = prev.active
		c.removeTVStateLocked(prev)
	}
	c.tvs[key] = next
	c.phaseCount[next.phase]++
	if next.active {
		entry := c.liveTVUIDs[next.uid]
		entry.count++
		entry.volumeName = next.volumeName
		c.liveTVUIDs[next.uid] = entry
	}
	if prevActive && prevUID != next.uid {
		c.refreshOrphansLocked(c.trashedByTVUID[prevUID])
	}
	if next.uid != "" && (prevActive != next.active || prevUID != next.uid) {
		c.refreshOrphansLocked(c.trashedByTVUID[next.uid])
	}
	c.mu.Unlock()
}

// DeleteTrashedVolume removes a deleted TrashedVolume from phase and UID tracking.
func (c *Collector) DeleteTrashedVolume(obj any) {
	tv, ok := unwrapObject[*voltrashv1alpha1.TrashedVolume](obj)
	if !ok {
		return
	}
	key := types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name}
	c.mu.Lock()
	if prev, exists := c.tvs[key]; exists {
		delete(c.tvs, key)
		c.removeTVStateLocked(prev)
		if prev.active {
			c.refreshOrphansLocked(c.trashedByTVUID[prev.uid])
		}
	}
	c.mu.Unlock()
}

func (c *Collector) removeTVStateLocked(st tvState) {
	decrementInt64(c.phaseCount, st.phase)
	if st.active {
		entry := c.liveTVUIDs[st.uid]
		if entry.count <= 1 {
			delete(c.liveTVUIDs, st.uid)
		} else {
			entry.count--
			c.liveTVUIDs[st.uid] = entry
		}
	}
}

func decrementInt64[K comparable](m map[K]int64, key K) {
	if n := m[key] - 1; n > 0 {
		m[key] = n
	} else {
		delete(m, key)
	}
}

func addReverseIndex[K comparable](idx map[K]map[string]struct{}, key K, val string) {
	set := idx[key]
	if set == nil {
		set = make(map[string]struct{}, 4)
		idx[key] = set
	}
	set[val] = struct{}{}
}

func removeReverseIndex[K comparable](idx map[K]map[string]struct{}, key K, val string) {
	set := idx[key]
	if set == nil {
		return
	}
	delete(set, val)
	if len(set) == 0 {
		delete(idx, key)
	}
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- managedVolumesDesc
	ch <- trashedVolumesDesc
	ch <- trashedBytesDesc
	ch <- orphanTrashedVolumesDesc
	ch <- orphanTrashedBytesDesc
	ch <- trashedVolumeObjectsDesc
	ch <- expiryPausedDesc
	ch <- overdueTrashedVolumesDesc
	ch <- expiringSoonVolumesDesc
}

type labelCountSample struct {
	label string
	val   float64
}

type trashedSample struct {
	namespace    string
	storageClass string
	count        float64
	bytes        float64
}

type scCountBytesSample struct {
	storageClass string
	count        float64
	bytes        float64
}

// Collect implements prometheus.Collector. All aggregates are snapshotted under
// a brief RLock and emitted lock-free so slow scrapes never block informers.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	if c.elected != nil {
		select {
		case <-c.elected:
		default:
			return
		}
	}

	pausedVal := 0.0
	if c.expiryPaused {
		pausedVal = 1.0
	}
	ch <- prometheus.MustNewConstMetric(expiryPausedDesc, prometheus.GaugeValue, pausedVal)

	c.mu.RLock()
	managed := make([]labelCountSample, 0, len(c.managedCount))
	for sc, count := range c.managedCount {
		managed = append(managed, labelCountSample{label: sc, val: float64(count)})
	}
	phases := make([]labelCountSample, 0, len(c.phaseCount))
	for phase, count := range c.phaseCount {
		phases = append(phases, labelCountSample{label: phase, val: float64(count)})
	}
	trashed := make([]trashedSample, 0, len(c.trashedCount))
	for key, count := range c.trashedCount {
		trashed = append(trashed, trashedSample{
			namespace:    key.namespace,
			storageClass: key.storageClass,
			count:        float64(count),
			bytes:        float64(c.trashedBytes[key]),
		})
	}
	orphans := make([]scCountBytesSample, 0, len(c.orphanCount))
	for sc, count := range c.orphanCount {
		orphans = append(orphans, scCountBytesSample{
			storageClass: sc,
			count:        float64(count),
			bytes:        float64(c.orphanBytes[sc]),
		})
	}

	var overdue, expiringSoon []labelCountSample
	if len(c.expiryBySC) > 0 {
		now := c.currentTime()
		nowUnix := now.Unix()
		checkSoon := c.expiringSoonThreshold > 0
		var soonUnix int64
		if checkSoon {
			soonUnix = now.Add(c.expiringSoonThreshold).Unix()
		}
		for sc, idx := range c.expiryBySC {
			od, es := idx.count(nowUnix, soonUnix, checkSoon)
			if od > 0 {
				overdue = append(overdue, labelCountSample{label: sc, val: float64(od)})
			}
			if es > 0 {
				expiringSoon = append(expiringSoon, labelCountSample{label: sc, val: float64(es)})
			}
		}
	}
	c.mu.RUnlock()

	for _, s := range managed {
		ch <- prometheus.MustNewConstMetric(managedVolumesDesc, prometheus.GaugeValue, s.val, s.label)
	}
	for _, s := range phases {
		ch <- prometheus.MustNewConstMetric(trashedVolumeObjectsDesc, prometheus.GaugeValue, s.val, s.label)
	}
	for _, s := range trashed {
		ch <- prometheus.MustNewConstMetric(trashedVolumesDesc, prometheus.GaugeValue, s.count, s.namespace, s.storageClass)
		ch <- prometheus.MustNewConstMetric(trashedBytesDesc, prometheus.GaugeValue, s.bytes, s.namespace, s.storageClass)
	}
	for _, s := range orphans {
		ch <- prometheus.MustNewConstMetric(orphanTrashedVolumesDesc, prometheus.GaugeValue, s.count, s.storageClass)
		ch <- prometheus.MustNewConstMetric(orphanTrashedBytesDesc, prometheus.GaugeValue, s.bytes, s.storageClass)
	}
	for _, s := range overdue {
		ch <- prometheus.MustNewConstMetric(overdueTrashedVolumesDesc, prometheus.GaugeValue, s.val, s.label)
	}
	for _, s := range expiringSoon {
		ch <- prometheus.MustNewConstMetric(expiringSoonVolumesDesc, prometheus.GaugeValue, s.val, s.label)
	}
}

func unwrapObject[T any](obj any) (T, bool) {
	if v, ok := obj.(T); ok {
		return v, true
	}
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		v, ok := tomb.Obj.(T)
		return v, ok
	}
	var zero T
	return zero, false
}
