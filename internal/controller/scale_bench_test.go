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
	"github.com/scclabs/voltrash/internal/config"
	"github.com/scclabs/voltrash/internal/trash"
)

func benchScheme(b *testing.B) *k8sruntime.Scheme {
	b.Helper()
	s := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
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
				Namespace:  "ws-bench",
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
			Namespace: "ws-bench",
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
			Namespace: "ws-bench",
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

func BenchmarkTrashConflictingClaimDelete(b *testing.B) {
	s := benchScheme(b)
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			objs := make([]client.Object, 0, n)
			for i := range n {
				objs = append(objs, makeTrashedVolume(i, i == n-1))
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithIndex(&voltrashv1alpha1.TrashedVolume{}, IndexTrashedVolumeRestoreTarget, IndexTVRestoreTargetFunc).
				WithObjects(objs...).
				Build()
			r := &TrashReconciler{Client: c}
			deletedPVC := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("pvc-%05d", n-1),
					Namespace: "ws-bench",
				},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				reqs := r.byConflictingClaimDelete(ctx, deletedPVC)
				if len(reqs) != 1 {
					b.Fatalf("expected 1 request, got %d", len(reqs))
				}
			}
		})
	}
}

func BenchmarkTrashDeleteStaleRestoredClaims(b *testing.B) {
	s := benchScheme(b)
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			objs := make([]client.Object, 0, n)
			for i := range n {
				objs = append(objs, makeRealisticPVC(i))
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithIndex(&corev1.PersistentVolumeClaim{}, IndexPVCRestoredFrom, IndexPVCRestoredFromFunc).
				WithObjects(objs...).
				Build()
			r := &TrashReconciler{Client: c}
			tv := makeTrashedVolume(0, true)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := r.deleteStaleRestoredClaims(ctx, tv, tv.Spec.ClaimName); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkConfigLoaderGet(b *testing.B) {
	s := benchScheme(b)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      config.DefaultConfigMapName,
			Namespace: "workspace-system",
		},
		Data: map[string]string{
			"config.yaml": "namespacePrefix: ws-\nstorageTypes:\n  shared: {storageClass: shared}\ntrainingRetention: 48h\ntrashRetention: 24h\n",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	loader := &config.Loader{
		Reader:    c,
		Namespace: "workspace-system",
		Name:      config.DefaultConfigMapName,
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		cfg, err := loader.Get(ctx)
		if err != nil || cfg.TrashRetention.Duration != 24*time.Hour {
			b.Fatalf("unexpected config result: %v, %v", cfg, err)
		}
	}
}

func BenchmarkTrashIntakeReleasedPVBatch(b *testing.B) {
	s := benchScheme(b)
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			ns := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "ws-bench",
					UID:  "ns-uid-1",
				},
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      config.DefaultConfigMapName,
					Namespace: "workspace-system",
				},
				Data: map[string]string{
					"config.yaml": "namespacePrefix: ws-\nstorageTypes:\n  shared: {storageClass: shared}\ntrashRetention: 24h\n",
				},
			}
			ctx := context.Background()
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				objs := make([]client.Object, 0, n+2)
				objs = append(objs, ns.DeepCopy(), cm.DeepCopy())
				reqs := make([]ctrl.Request, n)
				for i := range n {
					pv := makeRealisticPV(i)
					pv.Status.Phase = corev1.VolumeReleased
					objs = append(objs, pv)
					reqs[i] = ctrl.Request{NamespacedName: types.NamespacedName{Name: pv.Name}}
				}
				c := fake.NewClientBuilder().
					WithScheme(s).
					WithIndex(&voltrashv1alpha1.TrashedVolume{}, IndexTrashedVolumeRestoreTarget, IndexTVRestoreTargetFunc).
					WithIndex(&corev1.PersistentVolumeClaim{}, IndexPVCRestoredFrom, IndexPVCRestoredFromFunc).
					WithObjects(objs...).
					Build()
				r := &TrashReconciler{
					Client: c,
					Config: &config.Loader{Reader: c, Namespace: "workspace-system", Name: config.DefaultConfigMapName},
					Now:    func() time.Time { return time.Unix(1700000000, 0).UTC() },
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

func BenchmarkCacheTransformRetainedSize(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			var lastJSONBytes int64
			for range b.N {
				var totalBytes int64
				keptPVs := make([]*corev1.PersistentVolume, 0, n)
				keptPVCs := make([]*corev1.PersistentVolumeClaim, 0, n)
				for i := range n {
					pvObj, err := transformPV(makeRealisticPV(i))
					if err != nil {
						b.Fatal(err)
					}
					pvcObj, err := transformPVC(makeRealisticPVC(i))
					if err != nil {
						b.Fatal(err)
					}
					pv := pvObj.(*corev1.PersistentVolume)
					pvc := pvcObj.(*corev1.PersistentVolumeClaim)
					keptPVs = append(keptPVs, pv)
					keptPVCs = append(keptPVCs, pvc)
					if i == 0 {
						rawPV, _ := json.Marshal(pv)
						rawPVC, _ := json.Marshal(pvc)
						totalBytes = int64(len(rawPV)+len(rawPVC)) * int64(n)
					}
				}
				lastJSONBytes = totalBytes
				runtime.KeepAlive(keptPVs)
				runtime.KeepAlive(keptPVCs)
			}
			b.ReportMetric(float64(lastJSONBytes)/float64(n), "json-B/pair")
		})
	}
}

func BenchmarkInformerIndexLookup(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("NamespaceScan_N=%d", n), func(b *testing.B) {
			idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
				toolscache.NamespaceIndex: toolscache.MetaNamespaceIndexFunc,
			})
			for i := range n {
				if err := idx.Add(makeTrashedVolume(i, i == n-1)); err != nil {
					b.Fatal(err)
				}
			}
			target := fmt.Sprintf("pvc-%05d", n-1)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				items, err := idx.ByIndex(toolscache.NamespaceIndex, "ws-bench")
				if err != nil {
					b.Fatal(err)
				}
				var found int
				for _, raw := range items {
					tv := raw.(*voltrashv1alpha1.TrashedVolume)
					if tv.Spec.Restore && trash.RestoreTarget(tv.Spec.ClaimName, tv.Spec.RestoreClaimName) == target {
						found++
					}
				}
				if found != 1 {
					b.Fatalf("expected 1 match, got %d", found)
				}
			}
		})
		b.Run(fmt.Sprintf("FieldIndexO1_N=%d", n), func(b *testing.B) {
			idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
				IndexTrashedVolumeRestoreTarget: func(obj any) ([]string, error) {
					o, ok := obj.(client.Object)
					if !ok {
						return nil, nil
					}
					vals := IndexTVRestoreTargetFunc(o)
					out := make([]string, len(vals))
					for i, v := range vals {
						out[i] = o.GetNamespace() + "/" + v
					}
					return out, nil
				},
			})
			for i := range n {
				if err := idx.Add(makeTrashedVolume(i, i == n-1)); err != nil {
					b.Fatal(err)
				}
			}
			key := fmt.Sprintf("ws-bench/pvc-%05d", n-1)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				items, err := idx.ByIndex(IndexTrashedVolumeRestoreTarget, key)
				if err != nil {
					b.Fatal(err)
				}
				if len(items) != 1 {
					b.Fatalf("expected 1 match, got %d", len(items))
				}
			}
		})
	}
}

func BenchmarkPredicateFilterBoundStorm(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			oldPVCs := make([]*corev1.PersistentVolumeClaim, n)
			newPVCs := make([]*corev1.PersistentVolumeClaim, n)
			oldPVs := make([]*corev1.PersistentVolume, n)
			newPVs := make([]*corev1.PersistentVolume, n)
			for i := range n {
				oldPVCs[i] = makeRealisticPVC(i)
				np := oldPVCs[i].DeepCopy()
				np.ResourceVersion = "2"
				np.Annotations["volume.kubernetes.io/selected-node"] = "node-1"
				newPVCs[i] = np

				oldPVs[i] = makeRealisticPV(i)
				npv := oldPVs[i].DeepCopy()
				npv.ResourceVersion = "2"
				newPVs[i] = npv
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var passed int
				for i := range n {
					ePVC := event.UpdateEvent{ObjectOld: oldPVCs[i], ObjectNew: newPVCs[i]}
					if ePVC.ObjectOld.GetResourceVersion() != ePVC.ObjectNew.GetResourceVersion() &&
						pvcChangedRelevant(ePVC.ObjectOld.(*corev1.PersistentVolumeClaim), ePVC.ObjectNew.(*corev1.PersistentVolumeClaim)) {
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
