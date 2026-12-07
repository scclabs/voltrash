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

package cli

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/scclabs/voltrash/internal/trash"
)

func makeBoundPVC(ns, name, pvName string, uid types.UID) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
			UID:       uid,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: pvName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("10Gi"),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound,
		},
	}
}

func makeBoundPV(pvc *corev1.PersistentVolumeClaim, managed bool, policy corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolume {
	var lbls map[string]string
	var ann map[string]string
	if managed {
		lbls = map[string]string{trash.LabelManaged: trash.ValueTrue}
		ann = map[string]string{trash.AnnotationOriginalReclaimPolicy: string(corev1.PersistentVolumeReclaimDelete)}
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pvc.Spec.VolumeName,
			Labels:      lbls,
			Annotations: ann,
		},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: policy,
			ClaimRef: &corev1.ObjectReference{
				Namespace: pvc.Namespace,
				Name:      pvc.Name,
				UID:       pvc.UID,
			},
		},
		Status: corev1.PersistentVolumeStatus{
			Phase: corev1.VolumeBound,
		},
	}
}

func TestHardDelete(t *testing.T) {
	t.Run("managed-pv-labels-skip-waits-unmanage-then-deletes-with-uid-precondition", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "data-0", "pv-1", "pvc-uid-123")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		var deletedWithUID types.UID
		var labelObserved bool
		var mu sync.Mutex
		var wg sync.WaitGroup

		funcs := interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if err := c.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				if patchedPVC, ok := obj.(*corev1.PersistentVolumeClaim); ok && trash.IsSkipped(patchedPVC.Labels) {
					mu.Lock()
					labelObserved = true
					mu.Unlock()
					// Simulate ProtectReconciler unmanaging PV once trash=skip is set.
					wg.Go(func() {
						time.Sleep(10 * time.Millisecond)
						curPV := &corev1.PersistentVolume{}
						if err := c.Get(context.Background(), types.NamespacedName{Name: "pv-1"}, curPV); err == nil {
							delete(curPV.Labels, trash.LabelManaged)
							curPV.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
							_ = c.Update(context.Background(), curPV)
						}
					})
				}
				return nil
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				delOpts := &client.DeleteOptions{}
				delOpts.ApplyOptions(opts)
				if delOpts.Preconditions != nil && delOpts.Preconditions.UID != nil {
					deletedWithUID = *delOpts.Preconditions.UID
				}
				return c.Delete(ctx, obj, opts...)
			},
		}

		h := newTestHarness(t, "demo", funcs, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "data-0", "-y", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("hard-delete error = %v", err)
		}

		mu.Lock()
		gotLabel := labelObserved
		mu.Unlock()
		if !gotLabel {
			t.Fatal("expected PVC to be labeled voltrash.scclabs.dev/trash=skip")
		}
		if deletedWithUID != "pvc-uid-123" {
			t.Fatalf("expected UID precondition 'pvc-uid-123', got %q", deletedWithUID)
		}

		checkPVC := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0"}, checkPVC); !apierrors.IsNotFound(err) {
			t.Fatalf("expected PVC to be deleted, got err=%v", err)
		}
	})

	t.Run("unmanaged-delete-pv-succeeds-immediately", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "data-0", "pv-1", "pvc-uid-456")
		pv := makeBoundPV(pvc, false, corev1.PersistentVolumeReclaimDelete)

		h := newTestHarness(t, "demo", interceptor.Funcs{}, pvc, pv)
		if err := h.app.Run(context.Background(), []string{"hard-delete", "data-0", "--yes", "--timeout", "1s"}); err != nil {
			t.Fatalf("hard-delete unmanaged Delete PV error = %v", err)
		}
		checkPVC := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0"}, checkPVC); !apierrors.IsNotFound(err) {
			t.Fatalf("expected PVC deleted, got %v", err)
		}
	})

	t.Run("native-unmanaged-retain-pv-does-not-hang", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "static-0", "pv-static", "pvc-uid-789")
		pv := makeBoundPV(pvc, false, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", interceptor.Funcs{}, pvc, pv)
		if err := h.app.Run(context.Background(), []string{"hard-delete", "static-0", "-y", "--timeout", "500ms"}); err != nil {
			t.Fatalf("hard-delete native Retain PV error = %v", err)
		}
	})

	t.Run("timeout-does-not-delete-pvc", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "stuck-0", "pv-stuck", "pvc-uid-stuck")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", interceptor.Funcs{}, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "stuck-0", "-y", "--timeout", "25ms"})
		if err == nil || !strings.Contains(err.Error(), "timed out waiting for voltrash to unmanage") {
			t.Fatalf("expected timeout error, got %v", err)
		}
		checkPVC := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "stuck-0"}, checkPVC); err != nil {
			t.Fatalf("expected PVC to remain undeleted on timeout, got %v", err)
		}
	})

	t.Run("confirmation-rejection-does-not-mutate-pvc", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "keep-0", "pv-keep", "pvc-uid-keep")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", interceptor.Funcs{}, pvc, pv)
		h.in.WriteString("n\n")
		err := h.app.Run(context.Background(), []string{"hard-delete", "keep-0"})
		if err == nil || !strings.Contains(err.Error(), "aborted") {
			t.Fatalf("expected aborted error, got %v", err)
		}

		curPVC := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "keep-0"}, curPVC); err != nil {
			t.Fatalf("expected PVC to still exist, got %v", err)
		}
		if trash.IsSkipped(curPVC.Labels) {
			t.Fatal("expected PVC NOT to be labeled trash=skip when confirmation was rejected")
		}
	})
}
