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
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

func TestRestorePatchAndValidation(t *testing.T) {
	t.Run("patches-restore-as-labels-annotations-raw-json", func(t *testing.T) {
		tv := makeTV("demo", "data-0-abcd1234", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)

		var capturedPatch []byte
		var capturedType types.PatchType
		funcs := interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				capturedType = patch.Type()
				var err error
				capturedPatch, err = patch.Data(obj)
				if err != nil {
					return err
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}
		h := newTestHarness(t, "demo", funcs, tv)
		err := h.app.Run(context.Background(), []string{
			"restore", "data-0-abcd1234",
			"--as", "data-0-restored",
			"--label", "app=postgres",
			"--label", "app.kubernetes.io/name=postgres",
			"--annotation", "team=storage",
		})
		if err != nil {
			t.Fatalf("restore error = %v", err)
		}
		if capturedType != types.MergePatchType {
			t.Fatalf("patch type = %v, want MergePatchType", capturedType)
		}

		var body map[string]any
		if err := json.Unmarshal(capturedPatch, &body); err != nil {
			t.Fatalf("unmarshal patch bytes: %v", err)
		}
		spec, _ := body["spec"].(map[string]any)
		if spec["restore"] != true || spec["restoreClaimName"] != "data-0-restored" {
			t.Fatalf("unexpected spec patch: %+v", spec)
		}
		lbls, _ := spec["restoreLabels"].(map[string]any)
		if lbls["app"] != "postgres" || lbls["app.kubernetes.io/name"] != "postgres" {
			t.Fatalf("unexpected restoreLabels: %+v", lbls)
		}
		anns, _ := spec["restoreAnnotations"].(map[string]any)
		if anns["team"] != "storage" {
			t.Fatalf("unexpected restoreAnnotations: %+v", anns)
		}

		updated := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-abcd1234"}, updated); err != nil {
			t.Fatalf("get updated tv: %v", err)
		}
		if !updated.Spec.Restore || updated.Spec.RestoreClaimName != "data-0-restored" {
			t.Fatalf("expected restore=true and restoreClaimName set, got %+v", updated.Spec)
		}
	})

	t.Run("rejects-all-reserved-prefixes", func(t *testing.T) {
		reservedKeys := []string{
			"voltrash.scclabs.dev/trash=skip",
			"kubernetes.io/hostname=node-1",
			"k8s.io/foo=bar",
			"pv.kubernetes.io/bound-by-controller=yes",
			"volume.kubernetes.io/selected-node=n1",
			"volume.beta.kubernetes.io/storage-class=fast",
		}
		for _, kv := range reservedKeys {
			for _, flagName := range []string{"--label", "--annotation"} {
				h := newTestHarness(t, "demo", interceptor.Funcs{})
				err := h.app.Run(context.Background(), []string{"restore", "tv-1", flagName, kv})
				if err == nil || !strings.Contains(err.Error(), "reserved prefix") {
					t.Fatalf("expected reserved prefix error for %s %s, got %v", flagName, kv, err)
				}
			}
		}
	})

	t.Run("rejects-invalid-claim-and-purging-tv", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), []string{"restore", "tv-1", "--as", "INVALID_NAME"}); err == nil {
			t.Fatal("expected invalid claim name error")
		}

		tvPurging := makeTV("demo", "tv-purging", "c1", "pv-1", "fast", "10Gi", "u1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tvPurging.Spec.Purge = true
		h = newTestHarness(t, "demo", interceptor.Funcs{}, tvPurging)
		if err := h.app.Run(context.Background(), []string{"restore", "tv-purging"}); err == nil || !strings.Contains(err.Error(), "purge is already requested") {
			t.Fatalf("expected purge conflict error, got %v", err)
		}
	})
}

func TestRestoreWait(t *testing.T) {
	t.Run("wait-succeeds-when-tv-deleted-and-pvc-bound", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			_ = h.c.Create(context.Background(), &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "data-0"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			})
			_ = h.c.Delete(context.Background(), tv)
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("restore --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), "Restored trashedvolume demo/data-0-1 to pvc/data-0") {
			t.Fatalf("unexpected output: %q", h.out.String())
		}
	})

	t.Run("wait-fails-fast-on-restore-conflict", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			cur := &voltrashv1alpha1.TrashedVolume{}
			if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err == nil {
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhaseRestoreConflict
				cur.Status.RestoreClaimName = "data-0"
				cur.Status.Message = "PersistentVolumeClaim data-0 already exists"
				_ = h.c.Status().Update(context.Background(), cur)
			}
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "PersistentVolumeClaim data-0 already exists") {
			t.Fatalf("expected RestoreConflict error with status.message, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-restore-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid)
		tv.Status.Message = "TrashedVolume does not match PersistentVolume pv-1"
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		if err == nil || !strings.Contains(err.Error(), "does not match PersistentVolume pv-1") {
			t.Fatalf("expected RestoreInvalid error with status.message, got %v", err)
		}
	})

	t.Run("wait-ignores-stale-conflict-for-old-target-name", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreConflict)
		tv.Spec.Restore = true
		tv.Status.RestoreClaimName = "data-0"
		tv.Status.Message = "old conflict"
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(15 * time.Millisecond)
			_ = h.c.Create(context.Background(), &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "data-0-alt"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			})
			_ = h.c.Delete(context.Background(), tv)
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--as", "data-0-alt", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("restore retry --as --wait error = %v", err)
		}
	})
}
