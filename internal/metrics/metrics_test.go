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
				trash.AnnotationTrashedVolumeUID: "uid-tv-1",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "fast",
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")},
			ClaimRef:         &corev1.ObjectReference{Namespace: "ns-a", Name: "data-0"},
		},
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
# HELP voltrash_managed_volumes Current number of PersistentVolumes managed by voltrash.
# TYPE voltrash_managed_volumes gauge
voltrash_managed_volumes{storageclass="fast"} 3
voltrash_managed_volumes{storageclass="standard"} 1
# HELP voltrash_orphan_trashed_bytes Total storage capacity in bytes of orphaned trashed PersistentVolumes.
# TYPE voltrash_orphan_trashed_bytes gauge
voltrash_orphan_trashed_bytes{storageclass="fast"} 1.073741824e+09
voltrash_orphan_trashed_bytes{storageclass="standard"} 4.294967296e+09
# HELP voltrash_orphan_trashed_volumes Current number of trashed PersistentVolumes without an active owning TrashedVolume view.
# TYPE voltrash_orphan_trashed_volumes gauge
voltrash_orphan_trashed_volumes{storageclass="fast"} 1
voltrash_orphan_trashed_volumes{storageclass="standard"} 1
# HELP voltrash_trashed_bytes Total storage capacity in bytes of PersistentVolumes currently in the trash.
# TYPE voltrash_trashed_bytes gauge
voltrash_trashed_bytes{namespace="ns-a",storageclass="fast"} 3.221225472e+09
voltrash_trashed_bytes{namespace="ns-reborn",storageclass="standard"} 4.294967296e+09
# HELP voltrash_trashed_volume_objects Current number of TrashedVolume resources by status phase.
# TYPE voltrash_trashed_volume_objects gauge
voltrash_trashed_volume_objects{phase="Trashed"} 1
voltrash_trashed_volume_objects{phase="Unknown"} 1
# HELP voltrash_trashed_volumes Current number of PersistentVolumes in the trash.
# TYPE voltrash_trashed_volumes gauge
voltrash_trashed_volumes{namespace="ns-a",storageclass="fast"} 2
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

	// Removing PV via tombstone cleans up managed & trashed gauges without drift.
	col.DeletePV(toolscache.DeletedFinalStateUnknown{Obj: pvLive})
	if got := mustSingleMetricValue(t, reg, "voltrash_managed_volumes", "fast"); got != 2 {
		t.Fatalf("managed_volumes{fast} after PV delete = %v, want 2", got)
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

	// Becoming leader immediately exposes gauges.
	close(standby)
	count, err = testutil.GatherAndCount(reg)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 gauge metric after election, got %d", count)
	}
}

func TestRecordOperationIncrementsCounter(t *testing.T) {
	before := testutil.ToFloat64(OperationsTotal.WithLabelValues(OpPurge, ResultSuccess))
	RecordOperation(OpPurge, ResultSuccess)
	after := testutil.ToFloat64(OperationsTotal.WithLabelValues(OpPurge, ResultSuccess))
	if after != before+1 {
		t.Fatalf("OperationsTotal(purge, success) = %v, want %v", after, before+1)
	}
}

func BenchmarkCollector(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			col := NewCollector(nil)
			col.ObserveNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-bench", UID: "ns-uid-1"}})
			for i := range n {
				labels := map[string]string{trash.LabelManaged: trash.ValueTrue}
				ann := map[string]string{trash.AnnotationNamespaceUID: "ns-uid-1"}
				if i%100 == 0 {
					labels[trash.LabelTrash] = trash.ValueTrue
					ann[trash.AnnotationTrashedVolumeUID] = fmt.Sprintf("tv-uid-%05d", i)
					col.ObserveTrashedVolume(&voltrashv1alpha1.TrashedVolume{
						ObjectMeta: metav1.ObjectMeta{
							Name:      fmt.Sprintf("tv-%05d", i),
							Namespace: "ns-bench",
							UID:       types.UID(fmt.Sprintf("tv-uid-%05d", i)),
						},
						Status: voltrashv1alpha1.TrashedVolumeStatus{
							Phase: voltrashv1alpha1.TrashedVolumePhaseTrashed,
						},
					})
				}
				col.ObservePV(&corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{
						Name:        fmt.Sprintf("pv-%05d", i),
						Labels:      labels,
						Annotations: ann,
					},
					Spec: corev1.PersistentVolumeSpec{
						StorageClassName: "fast-csi",
						Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
						ClaimRef:         &corev1.ObjectReference{Namespace: "ns-bench", Name: fmt.Sprintf("pvc-%05d", i)},
					},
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
