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
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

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

func init() {
	ctrlmetrics.Registry.MustRegister(OperationsTotal)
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
	nsUID        string
	tvUID        string
	bytes        float64
	expireAt     time.Time
}

type tvState struct {
	uid    types.UID
	phase  string
	active bool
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
// shared informer events, avoiding deep-copy full cache scans on every scrape.
type Collector struct {
	elected               <-chan struct{}
	expiryPaused          bool
	expiringSoonThreshold time.Duration
	now                   func() time.Time

	mu           sync.RWMutex
	managedSC    map[string]string
	managedCount map[string]int
	trashed      map[string]trashedPVState
	liveNS       map[string]types.UID
	tvs          map[types.NamespacedName]tvState
	liveTVUIDs   map[types.UID]int
	phaseCount   map[string]int
}

// NewCollector returns a Prometheus Collector ready to attach to a manager's
// shared informers via SetupWithCache. When elected is non-nil (e.g. mgr.Elected()),
// standby replicas suppress cluster-wide gauges until they win leader election.
func NewCollector(elected <-chan struct{}, opts ...CollectorOption) *Collector {
	c := &Collector{
		elected:      elected,
		managedSC:    make(map[string]string),
		managedCount: make(map[string]int),
		trashed:      make(map[string]trashedPVState),
		liveNS:       make(map[string]types.UID),
		tvs:          make(map[types.NamespacedName]tvState),
		liveTVUIDs:   make(map[types.UID]int),
		phaseCount:   make(map[string]int),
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

// SetupWithCache registers zero-copy event handlers on the shared PersistentVolume,
// Namespace, and TrashedVolume informers.
func (c *Collector) SetupWithCache(ctx context.Context, k8sCache cache.Cache) error {
	pvInf, err := k8sCache.GetInformer(ctx, &corev1.PersistentVolume{})
	if err != nil {
		return err
	}
	if _, err := pvInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.ObservePV(obj) },
		UpdateFunc: func(_, obj any) { c.ObservePV(obj) },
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
		AddFunc:    func(obj any) { c.ObserveNamespace(obj) },
		UpdateFunc: func(_, obj any) { c.ObserveNamespace(obj) },
		DeleteFunc: func(obj any) { c.DeleteNamespace(obj) },
	}); err != nil {
		return err
	}

	tvInf, err := k8sCache.GetInformer(ctx, &voltrashv1alpha1.TrashedVolume{})
	if err != nil {
		return err
	}
	if _, err := tvInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.ObserveTrashedVolume(obj) },
		UpdateFunc: func(_, obj any) { c.ObserveTrashedVolume(obj) },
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
		decrementCount(c.managedCount, prevSC)
		c.managedSC[pv.Name] = sc
		c.managedCount[sc]++
	}

	if !trash.IsTrashed(pv.Labels) {
		delete(c.trashed, pv.Name)
		return
	}

	var ns string
	if pv.Spec.ClaimRef != nil {
		ns = pv.Spec.ClaimRef.Namespace
	}
	var storageBytes float64
	if qty := pv.Spec.Capacity.Storage(); qty != nil && qty.Value() > 0 {
		storageBytes = float64(qty.Value())
	}
	expireAt, _ := trash.ExpireAtFrom(pv.Annotations)
	c.trashed[pv.Name] = trashedPVState{
		namespace:    ns,
		storageClass: sc,
		nsUID:        pv.Annotations[trash.AnnotationNamespaceUID],
		tvUID:        pv.Annotations[trash.AnnotationTrashedVolumeUID],
		bytes:        storageBytes,
		expireAt:     expireAt,
	}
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
		decrementCount(c.managedCount, prevSC)
	}
	delete(c.trashed, name)
}

// ObserveNamespace updates the live namespace UID table for orphan detection.
// Accepts both metadata-only PartialObjectMetadata and full Namespace objects.
func (c *Collector) ObserveNamespace(obj any) {
	ns, ok := unwrapObject[metav1.Object](obj)
	if !ok {
		return
	}
	c.mu.Lock()
	if ns.GetDeletionTimestamp().IsZero() && ns.GetUID() != "" {
		c.liveNS[ns.GetName()] = ns.GetUID()
	} else {
		delete(c.liveNS, ns.GetName())
	}
	c.mu.Unlock()
}

// DeleteNamespace removes a deleted Namespace from the live namespace UID table.
func (c *Collector) DeleteNamespace(obj any) {
	ns, ok := unwrapObject[metav1.Object](obj)
	if !ok {
		return
	}
	c.mu.Lock()
	delete(c.liveNS, ns.GetName())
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
		uid:    tv.UID,
		phase:  phase,
		active: tv.DeletionTimestamp.IsZero() && tv.UID != "",
	}

	c.mu.Lock()
	if prev, exists := c.tvs[key]; exists {
		if prev == next {
			c.mu.Unlock()
			return
		}
		c.removeTVStateLocked(prev)
	}
	c.tvs[key] = next
	c.phaseCount[next.phase]++
	if next.active {
		c.liveTVUIDs[next.uid]++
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
	}
	c.mu.Unlock()
}

func (c *Collector) removeTVStateLocked(st tvState) {
	decrementCount(c.phaseCount, st.phase)
	if st.active {
		decrementCount(c.liveTVUIDs, st.uid)
	}
}

func decrementCount[K comparable](m map[K]int, key K) {
	if n := m[key] - 1; n > 0 {
		m[key] = n
	} else {
		delete(m, key)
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

// Collect implements prometheus.Collector.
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
	for sc, count := range c.managedCount {
		ch <- prometheus.MustNewConstMetric(managedVolumesDesc, prometheus.GaugeValue, float64(count), sc)
	}
	for phase, count := range c.phaseCount {
		ch <- prometheus.MustNewConstMetric(trashedVolumeObjectsDesc, prometheus.GaugeValue, float64(count), phase)
	}

	if len(c.trashed) > 0 {
		now := c.currentTime()
		var expiringDeadline time.Time
		if c.expiringSoonThreshold > 0 {
			expiringDeadline = now.Add(c.expiringSoonThreshold)
		}

		trashedCount := make(map[nsSCKey]float64)
		trashedBytes := make(map[nsSCKey]float64)
		orphanCount := make(map[string]float64)
		orphanBytes := make(map[string]float64)
		overdueCount := make(map[string]float64)
		expiringSoonCount := make(map[string]float64)

		for _, st := range c.trashed {
			key := nsSCKey{namespace: st.namespace, storageClass: st.storageClass}
			trashedCount[key]++
			trashedBytes[key] += st.bytes

			if isOrphanedState(st, c.liveNS, c.liveTVUIDs) {
				orphanCount[st.storageClass]++
				orphanBytes[st.storageClass] += st.bytes
			}

			if !st.expireAt.IsZero() {
				if !st.expireAt.After(now) {
					overdueCount[st.storageClass]++
				} else if c.expiringSoonThreshold > 0 && !st.expireAt.After(expiringDeadline) {
					expiringSoonCount[st.storageClass]++
				}
			}
		}

		for key, count := range trashedCount {
			ch <- prometheus.MustNewConstMetric(trashedVolumesDesc, prometheus.GaugeValue, count, key.namespace, key.storageClass)
			ch <- prometheus.MustNewConstMetric(trashedBytesDesc, prometheus.GaugeValue, trashedBytes[key], key.namespace, key.storageClass)
		}
		for sc, count := range orphanCount {
			ch <- prometheus.MustNewConstMetric(orphanTrashedVolumesDesc, prometheus.GaugeValue, count, sc)
			ch <- prometheus.MustNewConstMetric(orphanTrashedBytesDesc, prometheus.GaugeValue, orphanBytes[sc], sc)
		}
		for sc, count := range overdueCount {
			ch <- prometheus.MustNewConstMetric(overdueTrashedVolumesDesc, prometheus.GaugeValue, count, sc)
		}
		for sc, count := range expiringSoonCount {
			ch <- prometheus.MustNewConstMetric(expiringSoonVolumesDesc, prometheus.GaugeValue, count, sc)
		}
	}
	c.mu.RUnlock()
}

func isOrphanedState(st trashedPVState, liveNS map[string]types.UID, liveTVUIDs map[types.UID]int) bool {
	if st.namespace == "" {
		return true
	}
	liveUID, ok := liveNS[st.namespace]
	if !ok || string(liveUID) != st.nsUID {
		return true
	}
	if st.tvUID == "" {
		return false
	}
	if st.tvUID == string(trash.AbandonedUID) {
		return true
	}
	return liveTVUIDs[types.UID(st.tvUID)] == 0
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
