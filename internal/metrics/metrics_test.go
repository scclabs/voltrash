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

package metrics

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func TestCollectorExportsAccurateGaugesAndOrphans(t *testing.T) {
	now := metav1.Now()
	elected := make(chan struct{})
	close(elected)

	col := NewCollector(elected)
	col.ObserveNamespace(&metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: "ns-a", UID: "uid-ns-a"},
	})
	// Recreated namespace with a different UID than the old PV's namespace-uid.
	col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-reborn", UID: "uid-ns-new"}})

	// Unmanaged static PV (must be ignored).
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-static"},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "standard",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
		},
	})
	// Managed Bound PV (counted in managed_volumes only).
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pv-bound",
			Labels: map[string]string{trash.LabelManaged: trash.ValueTrue},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	})
	// Bound PV transiently carrying trash=true during restore finish must NOT count as trashed/orphan.
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-bound-restoring",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "standard",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "restored"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	})
	// Active trashed PV with live TrashedVolume view.
	pvLive := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-trashed-live",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID:     "uid-ns-a",
				trash.AnnotationTrashedVolume:    "data-0-11111111",
				trash.AnnotationTrashedVolumeUID: "uid-tv-1",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "data-0"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
	col.ObservePV(pvLive)
	// Orphaned trashed PV whose namespace was deleted & recreated with new UID.
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-trashed-reborn",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID:     "uid-ns-old",
				trash.AnnotationTrashedVolumeUID: string(trash.AbandonedUID),
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "standard",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("4Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-reborn", Name: "secret"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	})
	// Orphaned trashed PV whose TrashedVolume view was manually deleted.
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-trashed-no-tv",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID:     "uid-ns-a",
				trash.AnnotationTrashedVolumeUID: "uid-tv-deleted",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "data-1"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	})
	// Orphaned trashed PV missing trashed-volume-uid (aligned with TrashReconciler fail-closed).
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pv-trashed-empty-tvuid",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID: "uid-ns-a",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "standard",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "data-missing-uid"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	})
	// Active TrashedVolume in Trashed phase.
	tvLive := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "data-0-11111111", Namespace: "ns-a", UID: "uid-tv-1"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:  "data-0",
			VolumeName: "pv-trashed-live",
			Capacity:   resource.MustParse("2Gi"),
			TrashedAt:  now,
			ExpireAt:   now,
		},
		Status: voltrashv1alpha1.TrashedVolumeStatus{
			Phase: voltrashv1alpha1.TrashedVolumePhaseTrashed,
		},
	}
	col.ObserveTrashedVolume(tvLive)
	// TrashedVolume without status synced yet -> Unknown phase.
	col.ObserveTrashedVolume(&voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pending-22222222", Namespace: "ns-a", UID: "uid-tv-2"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:  "pending",
			VolumeName: "pv-other",
			Capacity:   resource.MustParse("1Gi"),
			TrashedAt:  now,
			ExpireAt:   now,
		},
	})

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(col)

	const want = `
# HELP voltrash_expiry_paused Whether automatic expiration reclamation is paused (1 for paused, 0 for active).
# TYPE voltrash_expiry_paused gauge
voltrash_expiry_paused 0
# HELP voltrash_managed_volumes Current number of PersistentVolumes managed by voltrash.
# TYPE voltrash_managed_volumes gauge
voltrash_managed_volumes{storageclass="fast"} 3
voltrash_managed_volumes{storageclass="standard"} 3
# HELP voltrash_orphan_trashed_bytes Total storage capacity in bytes of orphaned trashed PersistentVolumes.
# TYPE voltrash_orphan_trashed_bytes gauge
voltrash_orphan_trashed_bytes{storageclass="fast"} 1.073741824e+09
voltrash_orphan_trashed_bytes{storageclass="standard"} 5.36870912e+09
# HELP voltrash_orphan_trashed_volumes Current number of trashed PersistentVolumes without an active owning TrashedVolume view.
# TYPE voltrash_orphan_trashed_volumes gauge
voltrash_orphan_trashed_volumes{storageclass="fast"} 1
voltrash_orphan_trashed_volumes{storageclass="standard"} 2
# HELP voltrash_trashed_bytes Total storage capacity in bytes of PersistentVolumes currently in the trash.
# TYPE voltrash_trashed_bytes gauge
voltrash_trashed_bytes{namespace="ns-a",storageclass="fast"} 3.221225472e+09
voltrash_trashed_bytes{namespace="ns-a",storageclass="standard"} 1.073741824e+09
voltrash_trashed_bytes{namespace="ns-reborn",storageclass="standard"} 4.294967296e+09
# HELP voltrash_trashed_volume_objects Current number of TrashedVolume resources by status phase.
# TYPE voltrash_trashed_volume_objects gauge
voltrash_trashed_volume_objects{phase="Trashed"} 1
voltrash_trashed_volume_objects{phase="Unknown"} 1
# HELP voltrash_trashed_volumes Current number of PersistentVolumes in the trash.
# TYPE voltrash_trashed_volumes gauge
voltrash_trashed_volumes{namespace="ns-a",storageclass="fast"} 2
voltrash_trashed_volumes{namespace="ns-a",storageclass="standard"} 1
voltrash_trashed_volumes{namespace="ns-reborn",storageclass="standard"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want)); err != nil {
		t.Fatalf("metrics mismatch:\n%v", err)
	}

	// Verify tombstone delete and dynamic orphan promotion when TV disappears.
	col.DeleteTrashedVolume(toolscache.DeletedFinalStateUnknown{Obj: tvLive})
	if got := mustSingleMetricValue(t, reg, "voltrash_orphan_trashed_volumes", "fast"); got != 2 {
		t.Fatalf("orphan_trashed_volumes{fast} after TV delete = %v, want 2", got)
	}

	// Re-observing tvLive resolves the orphan back down to 1.
	col.ObserveTrashedVolume(tvLive)
	if got := mustSingleMetricValue(t, reg, "voltrash_orphan_trashed_volumes", "fast"); got != 1 {
		t.Fatalf("orphan_trashed_volumes{fast} after TV restore = %v, want 1", got)
	}

	// Deleting ns-a promotes pvLive to orphan too.
	col.DeleteNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", UID: "uid-ns-a"}})
	if got := mustSingleMetricValue(t, reg, "voltrash_orphan_trashed_volumes", "fast"); got != 2 {
		t.Fatalf("orphan_trashed_volumes{fast} after NS delete = %v, want 2", got)
	}

	// Removing PV via tombstone cleans up managed & trashed gauges without drift.
	col.DeletePV(toolscache.DeletedFinalStateUnknown{Obj: pvLive})
	if got := mustSingleMetricValue(t, reg, "voltrash_managed_volumes", "fast"); got != 2 {
		t.Fatalf("managed_volumes{fast} after PV delete = %v, want 2", got)
	}
	if got := mustSingleMetricValue(t, reg, "voltrash_orphan_trashed_volumes", "fast"); got != 1 {
		t.Fatalf("orphan_trashed_volumes{fast} after PV delete = %v, want 1", got)
	}
}

func mustSingleMetricValue(t *testing.T, reg prometheus.Gatherer, name, sc string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == labelStorageClass && lp.GetValue() == sc {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	t.Fatalf("metric %s{storageclass=%q} not found", name, sc)
	return 0
}

func TestCollectorSuppressesGaugesOnStandbyReplica(t *testing.T) {
	standby := make(chan struct{}) // not closed -> standby replica
	col := NewCollector(standby)
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pv-1",
			Labels: map[string]string{trash.LabelManaged: trash.ValueTrue},
		},
		Spec: corev1.PersistentVolumeSpec{StorageClassName: "fast"},
	})

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(col)

	count, err := testutil.GatherAndCount(reg)
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected 0 gauge metrics on standby replica, got %d", count)
	}

	// Becoming leader immediately exposes gauges (expiry_paused + managed_volumes).
	close(standby)
	count, err = testutil.GatherAndCount(reg)
	if err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("expected 2 gauge metrics after election, got %d", count)
	}
}

func TestCollectorExportsOverdueExpiringSoonAndPausedGauges(t *testing.T) {
	baseNow := time.Date(2026, 12, 1, 12, 0, 30, 0, time.UTC)
	col := NewCollector(
		nil,
		WithExpiryPaused(true),
		WithExpiringSoonThreshold(24*time.Hour),
		WithNow(func() time.Time { return baseNow }),
	)
	col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", UID: "uid-ns-a"}})

	mkTrashed := func(name, sc string, expireAt string) *corev1.PersistentVolume {
		ann := map[string]string{
			trash.AnnotationNamespaceUID: "uid-ns-a",
		}
		if expireAt != "" {
			ann[trash.AnnotationExpireAt] = expireAt
		}
		return &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Labels: map[string]string{
					trash.LabelManaged: trash.ValueTrue,
					trash.LabelTrash:   trash.ValueTrue,
				},
				Annotations: ann,
			},
			Spec: corev1.PersistentVolumeSpec{
				StorageClassName: sc,
				Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: name},
			},
			Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
		}
	}

	// Strictly overdue (expire < now).
	col.ObservePV(mkTrashed("pv-overdue-1", "fast", baseNow.Add(-time.Hour).Format(time.RFC3339)))
	// Exactly at expiry boundary (expire == now -> overdue, inside boundary minute).
	col.ObservePV(mkTrashed("pv-overdue-eq", "fast", baseNow.Format(time.RFC3339)))
	// 1 second after now (inside same boundary minute -> expiring soon, NOT overdue).
	col.ObservePV(mkTrashed("pv-soon-same-min", "fast", baseNow.Add(time.Second).Format(time.RFC3339)))
	// Expiring soon (now < expire <= now+24h).
	col.ObservePV(mkTrashed("pv-soon-1", "fast", baseNow.Add(2*time.Hour).Format(time.RFC3339)))
	// Exactly at threshold boundary (expire == now+24h -> expiring soon).
	col.ObservePV(mkTrashed("pv-soon-eq", "standard", baseNow.Add(24*time.Hour).Format(time.RFC3339)))
	// 1 second past threshold boundary (inside same boundary minute -> NOT expiring soon).
	col.ObservePV(mkTrashed("pv-past-soon-same-min", "standard", baseNow.Add(24*time.Hour+time.Second).Format(time.RFC3339)))
	// Far future (expire > now+24h -> neither overdue nor expiring soon).
	col.ObservePV(mkTrashed("pv-future", "standard", baseNow.Add(48*time.Hour).Format(time.RFC3339)))
	// Missing/malformed expireAt -> neither overdue nor expiring soon.
	col.ObservePV(mkTrashed("pv-missing-exp", "standard", ""))
	col.ObservePV(mkTrashed("pv-bad-exp", "standard", "not-a-time"))

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(col)

	const want = `
# HELP voltrash_expiring_soon_volumes Current number of trashed PersistentVolumes expiring within the configured expiring-soon threshold.
# TYPE voltrash_expiring_soon_volumes gauge
voltrash_expiring_soon_volumes{storageclass="fast"} 2
voltrash_expiring_soon_volumes{storageclass="standard"} 1
# HELP voltrash_expiry_paused Whether automatic expiration reclamation is paused (1 for paused, 0 for active).
# TYPE voltrash_expiry_paused gauge
voltrash_expiry_paused 1
# HELP voltrash_overdue_trashed_volumes Current number of trashed PersistentVolumes whose expiration time has passed.
# TYPE voltrash_overdue_trashed_volumes gauge
voltrash_overdue_trashed_volumes{storageclass="fast"} 2
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
		"voltrash_expiry_paused",
		"voltrash_overdue_trashed_volumes",
		"voltrash_expiring_soon_volumes",
	); err != nil {
		t.Fatalf("metrics mismatch:\n%v", err)
	}

	// Disabling expiring-soon threshold (0) omits voltrash_expiring_soon_volumes
	// while still reporting overdue and expiry_paused.
	colDisabled := NewCollector(
		nil,
		WithExpiryPaused(false),
		WithExpiringSoonThreshold(0),
		WithNow(func() time.Time { return baseNow }),
	)
	colDisabled.ObservePV(mkTrashed("pv-overdue-1", "fast", baseNow.Add(-time.Hour).Format(time.RFC3339)))
	colDisabled.ObservePV(mkTrashed("pv-soon-1", "fast", baseNow.Add(time.Hour).Format(time.RFC3339)))

	regDisabled := prometheus.NewPedanticRegistry()
	regDisabled.MustRegister(colDisabled)
	const wantDisabled = `
# HELP voltrash_expiry_paused Whether automatic expiration reclamation is paused (1 for paused, 0 for active).
# TYPE voltrash_expiry_paused gauge
voltrash_expiry_paused 0
# HELP voltrash_overdue_trashed_volumes Current number of trashed PersistentVolumes whose expiration time has passed.
# TYPE voltrash_overdue_trashed_volumes gauge
voltrash_overdue_trashed_volumes{storageclass="fast"} 1
`
	if err := testutil.GatherAndCompare(regDisabled, strings.NewReader(wantDisabled),
		"voltrash_expiry_paused",
		"voltrash_overdue_trashed_volumes",
		"voltrash_expiring_soon_volumes",
	); err != nil {
		t.Fatalf("disabled threshold metrics mismatch:\n%v", err)
	}
}

func TestRegisterPreInitializesOperationsTotal(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	Register(reg)
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, fam := range fams {
		if fam.GetName() == "voltrash_operations_total" {
			found = len(fam.GetMetric())
		}
	}
	if found < len(knownOperationResults) {
		t.Fatalf("expected at least %d pre-initialized operation series, got %d", len(knownOperationResults), found)
	}
}

func TestRecordOperationIncrementsCounter(t *testing.T) {
	for _, tc := range []struct{ op, res string }{
		{OpPurge, ResultSuccess},
		{OpRetention, ResultCapped},
		{OpQuota, ResultExceeded},
		{OpQuota, ResultEvicted},
		{OpQuota, ResultInvalid},
	} {
		before := testutil.ToFloat64(OperationsTotal.WithLabelValues(tc.op, tc.res))
		RecordOperation(tc.op, tc.res)
		after := testutil.ToFloat64(OperationsTotal.WithLabelValues(tc.op, tc.res))
		if after != before+1 {
			t.Fatalf("OperationsTotal(%s, %s) = %v, want %v", tc.op, tc.res, after, before+1)
		}
	}
}

func TestCollectorOrphanParityWithClassifyOrphan(t *testing.T) {
	col := NewCollector(nil)
	col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", UID: "uid-a"}})
	col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-b", UID: "uid-b"}})

	// 1. TrashedVolume exists in ns-b with matching UID, while PV belongs to ns-a -> must be orphan.
	col.ObserveTrashedVolume(&voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "tv-a", Namespace: "ns-b", UID: "uid-tv-a"},
		Spec:       voltrashv1alpha1.TrashedVolumeSpec{VolumeName: "pv-cross-ns"},
	})
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pv-cross-ns",
			Labels: map[string]string{trash.LabelManaged: trash.ValueTrue, trash.LabelTrash: trash.ValueTrue},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID:     "uid-a",
				trash.AnnotationTrashedVolume:    "tv-a",
				trash.AnnotationTrashedVolumeUID: "uid-tv-a",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "c1"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	})

	// 2. PV missing voltrash.scclabs.dev/trashed-volume name -> must be orphan even if UID matches a TV in ns-a.
	col.ObserveTrashedVolume(&voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "tv-no-name", Namespace: "ns-a", UID: "uid-tv-noname"},
		Spec:       voltrashv1alpha1.TrashedVolumeSpec{VolumeName: "pv-no-tvname"},
	})
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pv-no-tvname",
			Labels: map[string]string{trash.LabelManaged: trash.ValueTrue, trash.LabelTrash: trash.ValueTrue},
			Annotations: map[string]string{
				trash.AnnotationNamespaceUID:     "uid-a",
				trash.AnnotationTrashedVolumeUID: "uid-tv-noname",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "c2"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	})

	// 3. PV with empty Status.Phase (not VolumeReleased) -> must NOT count as orphan.
	col.ObservePV(&corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pv-empty-phase",
			Labels: map[string]string{trash.LabelManaged: trash.ValueTrue, trash.LabelTrash: trash.ValueTrue},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
		},
	})

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(col)
	if got := mustSingleMetricValue(t, reg, "voltrash_orphan_trashed_volumes", "fast"); got != 2 {
		t.Fatalf("voltrash_orphan_trashed_volumes{fast} = %v, want 2", got)
	}
}

func BenchmarkCollector(b *testing.B) {
	baseNow := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, n := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("AllTrashed_N=%d", n), func(b *testing.B) {
			col := NewCollector(
				nil,
				WithExpiringSoonThreshold(24*time.Hour),
				WithNow(func() time.Time { return baseNow }),
			)
			col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-bench", UID: "ns-uid-1"}})
			expStr := baseNow.Add(12 * time.Hour).Format(time.RFC3339)
			for i := range n {
				tvUID := types.UID(fmt.Sprintf("tv-uid-%06d", i))
				pvName := fmt.Sprintf("pv-%06d", i)
				col.ObserveTrashedVolume(&voltrashv1alpha1.TrashedVolume{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("tv-%06d", i),
						Namespace: "ns-bench",
						UID:       tvUID,
					},
					Spec: voltrashv1alpha1.TrashedVolumeSpec{VolumeName: pvName},
					Status: voltrashv1alpha1.TrashedVolumeStatus{
						Phase: voltrashv1alpha1.TrashedVolumePhaseTrashed,
					},
				})
				col.ObservePV(&corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{
						Name: pvName,
						Labels: map[string]string{
							trash.LabelManaged: trash.ValueTrue,
							trash.LabelTrash:   trash.ValueTrue,
						},
						Annotations: map[string]string{
							trash.AnnotationNamespaceUID:     "ns-uid-1",
							trash.AnnotationTrashedVolume:    fmt.Sprintf("tv-%06d", i),
							trash.AnnotationTrashedVolumeUID: string(tvUID),
							trash.AnnotationExpireAt:         expStr,
						},
					},
					Spec: corev1.PersistentVolumeSpec{
						StorageClassName: "fast-csi",
						Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
						ClaimRef:         &corev1.ObjectReference{Namespace: "ns-bench", Name: fmt.Sprintf("pvc-%06d", i)},
					},
					Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
				})
			}

			ch := make(chan prometheus.Metric, 64)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				col.Collect(ch)
				for len(ch) > 0 {
					<-ch
				}
			}
		})
	}
}
