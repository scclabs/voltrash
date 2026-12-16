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
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func benchScheme(b *testing.B) *k8sruntime.Scheme {
	b.Helper()
	s := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := storagev1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := voltrashv1alpha1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

func makeRealisticPV(i int) *corev1.PersistentVolume {
	vm := corev1.PersistentVolumeFilesystem
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("pv-%05d", i),
			UID:  types.UID(fmt.Sprintf("pv-uid-%05d", i)),
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationOriginalReclaimPolicy:              "Delete",
				trash.AnnotationNamespaceUID:                       "ns-uid-1",
				"pv.kubernetes.io/provisioned-by":                  "csi.example.com",
				"kubectl.kubernetes.io/last-applied-configuration": strings.Repeat(`{"apiVersion":"v1","kind":"PersistentVolume"}`, 20),
			},
			Finalizers: []string{"kubernetes.io/pv-protection"},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{
					Manager:    "kube-controller-manager",
					Operation:  metav1.ManagedFieldsOperationUpdate,
					APIVersion: "v1",
					FieldsType: "FieldsV1",
					FieldsV1:   metav1.NewFieldsV1(`{"f:metadata":{"f:annotations":{"f:pv.kubernetes.io/provisioned-by":{}}},"f:spec":{"f:accessModes":{},"f:capacity":{"f:storage":{}},"f:claimRef":{},"f:csi":{"f:driver":{},"f:volumeAttributes":{"f:clusterID":{},"f:pool":{},"f:storage.kubernetes.io/csiProvisionerIdentity":{}},"f:volumeHandle":{}},"f:mountOptions":{},"f:nodeAffinity":{},"f:persistentVolumeReclaimPolicy":{},"f:storageClassName":{},"f:volumeMode":{}}}`),
				},
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "fast-csi",
			VolumeMode:                    &vm,
			MountOptions:                  []string{"noatime", "nodiratime", "hard", "nfsvers=4.1"},
			NodeAffinity: &corev1.VolumeNodeAffinity{
				Required: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{
							MatchExpressions: []corev1.NodeSelectorRequirement{
								{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a", "zone-b", "zone-c"}},
								{Key: "topology.kubernetes.io/region", Operator: corev1.NodeSelectorOpIn, Values: []string{"us-west-1"}},
							},
						},
					},
				},
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       "csi.example.com",
					VolumeHandle: fmt.Sprintf("vol-%05d-%s", i, strings.Repeat("x", 64)),
					VolumeAttributes: map[string]string{
						"storage.kubernetes.io/csiProvisionerIdentity": "1234567890-csi.example.com",
						"clusterID": "cluster-prod-01",
						"pool":      "ssd-pool-01",
					},
				},
			},
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  "ns-bench",
				Name:       fmt.Sprintf("pvc-%05d", i),
				UID:        types.UID(fmt.Sprintf("pvc-uid-%05d", i)),
			},
		},
		Status: corev1.PersistentVolumeStatus{
			Phase:   corev1.VolumeBound,
			Message: "Volume bound cleanly by provisioner",
			Reason:  "Bound",
		},
	}
}

func makeRealisticPVC(i int) *corev1.PersistentVolumeClaim {
	sc := "fast-csi"
	vm := corev1.PersistentVolumeFilesystem
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("pvc-%05d", i),
			Namespace: "ns-bench",
			UID:       types.UID(fmt.Sprintf("pvc-uid-%05d", i)),
			Annotations: map[string]string{
				"volume.kubernetes.io/storage-provisioner":         "csi.example.com",
				"pv.kubernetes.io/bind-completed":                  "yes",
				"pv.kubernetes.io/bound-by-controller":             "yes",
				"kubectl.kubernetes.io/last-applied-configuration": strings.Repeat(`{"apiVersion":"v1","kind":"PersistentVolumeClaim"}`, 20),
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{
					Manager:    "kubectl-client-side-apply",
					Operation:  metav1.ManagedFieldsOperationUpdate,
					APIVersion: "v1",
					FieldsType: "FieldsV1",
					FieldsV1:   metav1.NewFieldsV1(`{"f:metadata":{"f:annotations":{"f:pv.kubernetes.io/provisioned-by":{}}},"f:spec":{"f:accessModes":{},"f:capacity":{"f:storage":{}},"f:claimRef":{},"f:csi":{"f:driver":{},"f:volumeAttributes":{"f:clusterID":{},"f:pool":{},"f:storage.kubernetes.io/csiProvisionerIdentity":{}},"f:volumeHandle":{}},"f:mountOptions":{},"f:nodeAffinity":{},"f:persistentVolumeReclaimPolicy":{},"f:storageClassName":{},"f:volumeMode":{}}}`),
				},
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &sc,
			VolumeMode:       &vm,
			VolumeName:       fmt.Sprintf("pv-%05d", i),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:       corev1.ClaimBound,
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Capacity:    corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			Conditions: []corev1.PersistentVolumeClaimCondition{
				{
					Type:    corev1.PersistentVolumeClaimResizing,
					Status:  corev1.ConditionFalse,
					Message: "Resize completed successfully",
				},
			},
		},
	}
}

func makeTrashedVolume(i int, restoring bool) *voltrashv1alpha1.TrashedVolume {
	now := metav1.NewTime(time.Unix(1700000000, 0).UTC())
	exp := metav1.NewTime(time.Unix(1700086400, 0).UTC())
	return &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("pvc-%05d-%08x", i, i),
			Namespace: "ns-bench",
			UID:       types.UID(fmt.Sprintf("tv-uid-%05d", i)),
		},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        fmt.Sprintf("pvc-%05d", i),
			VolumeName:       fmt.Sprintf("pv-%05d", i),
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "fast-csi",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:       corev1.PersistentVolumeFilesystem,
			TrashedAt:        now,
			ExpireAt:         exp,
			Restore:          restoring,
		},
	}
}

func makeHeavyTrashedVolume(i int) *voltrashv1alpha1.TrashedVolume {
	tv := makeTrashedVolume(i, false)
	tv.Spec.RestoreLabels = make(map[string]string, 32)
	tv.Spec.RestoreAnnotations = make(map[string]string, 32)
	valLbl := strings.Repeat("a", 63)
	valAnn := strings.Repeat("b", 1024)
	for j := range 32 {
		tv.Spec.RestoreLabels[fmt.Sprintf("example.com/label-%02d", j)] = valLbl
		tv.Spec.RestoreAnnotations[fmt.Sprintf("example.com/annotation-%02d", j)] = valAnn
	}
	return tv
}

// BenchmarkTrashDeleteStaleRestoredClaim compares O(1) direct Get by
// pv.Spec.ClaimRef.Name (only called on rename) against the previous N-item
// namespace List.
func BenchmarkTrashDeleteStaleRestoredClaim(b *testing.B) {
	s := benchScheme(b)
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			objs := make([]client.Object, 0, n)
			for i := range n {
				objs = append(objs, makeRealisticPVC(i))
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(objs...).
				Build()
			r := &TrashReconciler{Client: c, APIReader: c}
			pv := makeRealisticPV(0)
			tv := makeTrashedVolume(0, true)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := r.deleteStaleRestoredClaim(ctx, c, pv, tv, "pvc-00000", "pvc-00000-renamed"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkTrashIntakeReleasedPVBatch(b *testing.B) {
	s := benchScheme(b)
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			ns := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "ns-bench",
					UID:         "ns-uid-1",
					Annotations: map[string]string{trash.AnnotationRetention: "24h"},
				},
			}
			ctx := context.Background()
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				objs := make([]client.Object, 0, n+1)
				objs = append(objs, ns.DeepCopy())
				reqs := make([]ctrl.Request, n)
				for i := range n {
					pv := makeRealisticPV(i)
					pv.Status.Phase = corev1.VolumeReleased
					objs = append(objs, pv)
					reqs[i] = ctrl.Request{NamespacedName: types.NamespacedName{Name: pv.Name}}
				}
				c := fake.NewClientBuilder().
					WithScheme(s).
					WithStatusSubresource(&voltrashv1alpha1.TrashedVolume{}).
					WithObjects(objs...).
					Build()
				r := &TrashReconciler{
					Client:           c,
					DefaultRetention: 24 * time.Hour,
					Now:              func() time.Time { return time.Unix(1700000000, 0).UTC() },
				}
				b.StartTimer()
				for i := range n {
					if _, err := r.Reconcile(ctx, reqs[i]); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// BenchmarkQuotaCheckAtScale compares O(1) incremental namespaceQuotaTracker
// against O(N_ns) informer list scan at 10,000 trashed PVs in one namespace.
func BenchmarkQuotaCheckAtScale(b *testing.B) {
	const n = 10000
	ns := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "ns-bench", UID: "ns-uid-1"}}
	incoming := makeRealisticPV(n + 1)
	incoming.Status.Phase = corev1.VolumeReleased
	ctx := context.Background()

	b.Run("IncrementalTrackerO1_N=10000", func(b *testing.B) {
		r := &TrashReconciler{MaxTrashedVolumesPerNamespace: n + 100}
		r.quotaTracker.attached.Store(true)
		for i := range n {
			r.quotaTracker.recordTrashed(fmt.Sprintf("pv-%05d", i), "ns-bench", 10*1024*1024*1024, "", time.Time{})
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			reclaimed, err := r.enforceNamespaceQuota(ctx, incoming, ns, n+100, 0)
			if err != nil || reclaimed {
				b.Fatalf("unexpected quota result: reclaimed=%v err=%v", reclaimed, err)
			}
		}
	})

	b.Run("ListScanON_N=10000", func(b *testing.B) {
		s := benchScheme(b)
		objs := make([]client.Object, 0, n)
		for i := range n {
			pv := makeRealisticPV(i)
			pv.Status.Phase = corev1.VolumeReleased
			pv.Labels[trash.LabelTrash] = trash.ValueTrue
			objs = append(objs, pv)
		}
		c := fake.NewClientBuilder().
			WithScheme(s).
			WithIndex(&corev1.PersistentVolume{}, IndexPVByTrashedNamespace, IndexPVByTrashedNamespaceFunc).
			WithObjects(objs...).
			Build()
		r := &TrashReconciler{Client: c, MaxTrashedVolumesPerNamespace: n + 100}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			reclaimed, err := r.enforceNamespaceQuota(ctx, incoming, ns, n+100, 0)
			if err != nil || reclaimed {
				b.Fatalf("unexpected quota result: reclaimed=%v err=%v", reclaimed, err)
			}
		}
	})
}

// BenchmarkSyncStatusNoOp measures zero-alloc fast path when tv.Status already
// matches desiredStatus (99% of steady-state reconciles).
func BenchmarkSyncStatusNoOp(b *testing.B) {
	expire := time.Unix(1700086400, 0).UTC()
	expMeta := metav1.NewTime(expire)
	msg := fmt.Sprintf("Volume retained in trash until %s", trash.FormatTime(expire))
	tv := makeTrashedVolume(1, false)
	tv.Generation = 3
	tv.Status = voltrashv1alpha1.TrashedVolumeStatus{
		ObservedGeneration: 3,
		Phase:              voltrashv1alpha1.TrashedVolumePhaseTrashed,
		ExpireAt:           &expMeta,
		Conditions: []metav1.Condition{
			{
				Type:               voltrashv1alpha1.ConditionTypeReady,
				Status:             metav1.ConditionTrue,
				ObservedGeneration: 3,
				Reason:             eventReasonTrashed,
				Message:            msg,
			},
		},
	}
	want := desiredStatus{
		phase:        voltrashv1alpha1.TrashedVolumePhaseTrashed,
		expireAt:     &expire,
		readyStatus:  metav1.ConditionTrue,
		readyReason:  eventReasonTrashed,
		readyMessage: msg,
	}
	r := &TrashReconciler{}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := r.syncStatus(ctx, tv, want); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCacheTransformRetainedSize measures the retained in-cache JSON size
// per Bound PV and per worst-case 36 KB+ TrashedVolume (with 32 restoreLabels &
// 32×1KB restoreAnnotations stripped in cache).
func BenchmarkCacheTransformRetainedSize(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("BoundPV_N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			var lastJSONBytes int64
			for range b.N {
				var totalBytes int64
				keptPVs := make([]*corev1.PersistentVolume, 0, n)
				for i := range n {
					pvObj, err := transformPV(makeRealisticPV(i))
					if err != nil {
						b.Fatal(err)
					}
					pv := pvObj.(*corev1.PersistentVolume)
					keptPVs = append(keptPVs, pv)
					if i == 0 {
						rawPV, _ := json.Marshal(pv)
						totalBytes = int64(len(rawPV)) * int64(n)
					}
				}
				lastJSONBytes = totalBytes
				runtime.KeepAlive(keptPVs)
			}
			b.ReportMetric(float64(lastJSONBytes)/float64(n), "json-B/pv")
		})
	}

	b.Run("HeavyTrashedVolume_55KB_Stripped", func(b *testing.B) {
		rawBefore, _ := json.Marshal(makeHeavyTrashedVolume(0))
		b.ReportAllocs()
		var afterLen int
		for range b.N {
			tvObj, err := transformTrashedVolume(makeHeavyTrashedVolume(0))
			if err != nil {
				b.Fatal(err)
			}
			if afterLen == 0 {
				rawAfter, _ := json.Marshal(tvObj)
				afterLen = len(rawAfter)
			}
		}
		b.ReportMetric(float64(len(rawBefore)), "before-B")
		b.ReportMetric(float64(afterLen), "after-B")
		b.ReportMetric(float64(len(rawBefore))/float64(afterLen), "reduction-x")
	})
}

// BenchmarkInformerIndexLookup measures O(1) direct PV lookup via skip-PVC
// VolumeName vs full scan across N PVs.
func BenchmarkInformerIndexLookup(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("PVScan_N=%d", n), func(b *testing.B) {
			idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
			for i := range n {
				pvObj, _ := transformPV(makeRealisticPV(i))
				if err := idx.Add(pvObj); err != nil {
					b.Fatal(err)
				}
			}
			target := fmt.Sprintf("pvc-%05d", n-1)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				items := idx.List()
				var found int
				for _, raw := range items {
					pv := raw.(*corev1.PersistentVolume)
					if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Namespace == "ns-bench" && pv.Spec.ClaimRef.Name == target {
						found++
					}
				}
				if found != 1 {
					b.Fatalf("expected 1 match, got %d", found)
				}
			}
		})
		b.Run(fmt.Sprintf("DirectByKeyO1_N=%d", n), func(b *testing.B) {
			idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
			for i := range n {
				pvObj, _ := transformPV(makeRealisticPV(i))
				if err := idx.Add(pvObj); err != nil {
					b.Fatal(err)
				}
			}
			pvKey := fmt.Sprintf("pv-%05d", n-1)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				raw, exists, err := idx.GetByKey(pvKey)
				if err != nil || !exists || raw == nil {
					b.Fatalf("expected match for %s, exists=%v err=%v", pvKey, exists, err)
				}
			}
		})
	}
}

// BenchmarkPredicateFilterBoundStorm measures startup and steady-state
// predicate filtering for N already-protected Bound PVs (zero enqueued).
func BenchmarkPredicateFilterBoundStorm(b *testing.B) {
	for _, n := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			oldPVs := make([]*corev1.PersistentVolume, n)
			newPVs := make([]*corev1.PersistentVolume, n)
			for i := range n {
				pvObj, _ := transformPV(makeRealisticPV(i))
				oldPVs[i] = pvObj.(*corev1.PersistentVolume)
				npv := oldPVs[i].DeepCopy()
				npv.ResourceVersion = "2"
				newPVs[i] = npv
			}
			r := &ProtectReconciler{}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var passed int
				for i := range n {
					if pvNeedsProtect(oldPVs[i]) {
						passed++
					}
					if r.pvUpdatePredicate(oldPVs[i], newPVs[i]) {
						passed++
					}
					ePV := event.UpdateEvent{ObjectOld: oldPVs[i], ObjectNew: newPVs[i]}
					if ePV.ObjectOld.GetResourceVersion() != ePV.ObjectNew.GetResourceVersion() &&
						isRelevantTrashPV(ePV.ObjectNew) {
						passed++
					}
				}
				if passed != 0 {
					b.Fatalf("expected all bound storms filtered, got %d", passed)
				}
			}
		})
	}
}

// BenchmarkPatchPVPayloadComparison compares controller-side PV patch payload
// construction: previous DeepCopy + MergeFromWithOptimisticLock vs zero-reflection
// marshalPVMergePatch.
func BenchmarkPatchPVPayloadComparison(b *testing.B) {
	pvObj, err := transformPV(makeRealisticPV(1))
	if err != nil {
		b.Fatal(err)
	}
	basePV := pvObj.(*corev1.PersistentVolume)
	basePV.ResourceVersion = "12345"

	b.Run("MergeFromDeepCopy", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur := basePV.DeepCopy()
			orig := cur.DeepCopy()
			cur.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
			if cur.Labels == nil {
				cur.Labels = map[string]string{}
			}
			if cur.Annotations == nil {
				cur.Annotations = map[string]string{}
			}
			cur.Labels[trash.LabelManaged] = trash.ValueTrue
			cur.Annotations[trash.AnnotationOriginalReclaimPolicy] = string(corev1.PersistentVolumeReclaimDelete)
			cur.Annotations[trash.AnnotationNamespaceUID] = "ns-uid-1"
			p := client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
			data, err := p.Data(cur)
			if err != nil || len(data) == 0 {
				b.Fatalf("unexpected patch data error: %v", err)
			}
		}
	})

	b.Run("ZeroReflectRawMergePatch", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			patch := pvMergePatch{
				resourceVersion: basePV.ResourceVersion,
				labels:          []kvPatch{kvSet(trash.LabelManaged, trash.ValueTrue)},
				annotations: []kvPatch{
					kvSet(trash.AnnotationOriginalReclaimPolicy, string(corev1.PersistentVolumeReclaimDelete)),
					kvSet(trash.AnnotationNamespaceUID, "ns-uid-1"),
				},
				reclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			}
			data := marshalPVMergePatch(&patch)
			if len(data) == 0 {
				b.Fatal("empty patch data")
			}
		}
	})
}
