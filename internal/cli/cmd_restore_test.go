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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

func TestRestorePatchAndValidation(t *testing.T) {
	t.Run("patches-restore-as-labels-annotations-with-preconditions", func(t *testing.T) {
		tv := makeTV("demo", "data-0-abcd1234", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv.ResourceVersion = "42"

		var capturedPatch []byte
		hooks := fakeHooks{
			patchTV: func(_, _ string, patch []byte) error {
				capturedPatch = append([]byte(nil), patch...)
				return nil
			},
		}
		h := newTestHarness(t, "demo", hooks, tv)
		err := h.app.Run(context.Background(), []string{
			"restore", "data-0-abcd1234",
			"--as", "data-0-restored",
			"--label", "app=postgres",
			"--label", "app.kubernetes.io/name=postgres",
			"--annotation", "team=storage,platform",
		})
		if err != nil {
			t.Fatalf("restore error = %v", err)
		}

		var body map[string]any
		if err := json.Unmarshal(capturedPatch, &body); err != nil {
			t.Fatalf("unmarshal patch bytes: %v", err)
		}
		meta, _ := body["metadata"].(map[string]any)
		if meta["resourceVersion"] != "42" || meta["uid"] != "tv-uid-1" {
			t.Fatalf("expected RV and UID preconditions in merge patch, got %+v", meta)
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
		// StringArrayVar must preserve commas inside annotation values.
		if anns["team"] != "storage,platform" {
			t.Fatalf("unexpected restoreAnnotations: %+v", anns)
		}

		updated, err := h.c.GetTrashedVolume(context.Background(), "demo", "data-0-abcd1234")
		if err != nil {
			t.Fatalf("get updated tv: %v", err)
		}
		if !updated.Spec.Restore || updated.Spec.RestoreClaimName != "data-0-restored" {
			t.Fatalf("expected restore=true and restoreClaimName set, got %+v", updated.Spec)
		}
	})

	t.Run("rejects-all-reserved-prefixes-including-wildcard-subdomains", func(t *testing.T) {
		reservedKeys := []string{
			"voltrash.scclabs.dev/trash=skip",
			"sub.voltrash.scclabs.dev/foo=bar",
			"kubernetes.io/hostname=node-1",
			"k8s.io/foo=bar",
			"storage.k8s.io/driver=csi",
			"csi.storage.k8s.io/provisioner=p",
			"pv.kubernetes.io/bound-by-controller=yes",
			"volume.kubernetes.io/selected-node=n1",
			"volume.beta.kubernetes.io/storage-class=fast",
			"beta.kubernetes.io/os=linux",
		}
		for _, kv := range reservedKeys {
			for _, flagName := range []string{"--label", "--annotation"} {
				h := newTestHarness(t, "demo", fakeHooks{})
				err := h.app.Run(context.Background(), []string{"restore", "tv-1", flagName, kv})
				if err == nil || !strings.Contains(err.Error(), "reserved prefix") {
					t.Fatalf("expected reserved prefix error for %s %s, got %v", flagName, kv, err)
				}
			}
		}
	})

	t.Run("rejects-combined-restoreLabels-exceeding-32-entries", func(t *testing.T) {
		tv := makeTV("demo", "tv-many", "c1", "pv-1", "fast", "10Gi", "u1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv.Spec.RestoreLabels = make(map[string]string, 32)
		for i := range 32 {
			tv.Spec.RestoreLabels[fmt.Sprintf("k%d", i)] = "v"
		}
		h := newTestHarness(t, "demo", fakeHooks{}, tv)
		err := h.app.Run(context.Background(), []string{"restore", "tv-many", "--label", "extra=1"})
		if err == nil || !strings.Contains(err.Error(), "maximum is 32") {
			t.Fatalf("expected combined max-entries error, got %v", err)
		}
	})

	t.Run("rejects-invalid-claim-purging-tv-and-unsupported-flags", func(t *testing.T) {
		h := newTestHarness(t, "demo", fakeHooks{})
		if err := h.app.Run(context.Background(), []string{"restore", "tv-1", "--as", "INVALID_NAME"}); err == nil {
			t.Fatal("expected invalid claim name error")
		}
		if err := h.app.Run(context.Background(), []string{"-A", "restore", "tv-1"}); err == nil {
			t.Fatal("expected --all-namespaces rejection")
		}
		if err := h.app.Run(context.Background(), []string{"-o", "json", "restore", "tv-1"}); err == nil {
			t.Fatal("expected --output rejection")
		}

		tvPurging := makeTV("demo", "tv-purging", "c1", "pv-1", "fast", "10Gi", "u1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tvPurging.Spec.Purge = true
		h = newTestHarness(t, "demo", fakeHooks{}, tvPurging)
		if err := h.app.Run(context.Background(), []string{"restore", "tv-purging"}); err == nil || !strings.Contains(err.Error(), "purge is already requested") {
			t.Fatalf("expected purge conflict error, got %v", err)
		}
	})
}

func TestRestoreWait(t *testing.T) {
	t.Run("wait-succeeds-via-watch-when-tv-deleted-and-pvc-bound", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			_, _ = h.c.CreatePVC(context.Background(), "demo", &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "data-0"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			})
			h.c.deleteTV("demo", "data-0-1")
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

	t.Run("wait-fails-fast-if-tv-deleted-without-creating-pvc", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			h.c.deleteTV("demo", "data-0-1")
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "deleted without restoring") {
			t.Fatalf("expected fast failure when TV deleted without PVC, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-restore-conflict-respecting-observedGeneration", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreConflict)
		tv.Status.ObservedGeneration = 0 // Stale unobserved conflict must NOT short-circuit
		tv.Status.Message = "stale conflict"
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			h.c.mutateTV("demo", "data-0-1", func(cur *voltrashv1alpha1.TrashedVolume) {
				cur.Status.ObservedGeneration = cur.Generation
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhaseRestoreConflict
				cur.Status.RestoreClaimName = "data-0"
				cur.Status.Message = "PersistentVolumeClaim data-0 already exists"
			})
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "PersistentVolumeClaim data-0 already exists") {
			t.Fatalf("expected fresh RestoreConflict error, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-restore-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			h.c.mutateTV("demo", "data-0-1", func(cur *voltrashv1alpha1.TrashedVolume) {
				cur.Status.ObservedGeneration = cur.Generation
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid
				cur.Status.Message = "TrashedVolume does not match PersistentVolume pv-1"
			})
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "does not match PersistentVolume pv-1") {
			t.Fatalf("expected RestoreInvalid error with status.message, got %v", err)
		}
	})

	t.Run("wait-ignores-stale-conflict-for-old-target-name-and-falls-back-to-poll", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreConflict)
		tv.Spec.Restore = true
		tv.Status.RestoreClaimName = "data-0"
		tv.Status.Message = "old conflict"
		h := newTestHarness(t, "demo", fakeHooks{disableW: true}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(12 * time.Millisecond)
			_, _ = h.c.CreatePVC(context.Background(), "demo", &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "data-0-alt"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			})
			h.c.deleteTV("demo", "data-0-1")
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--as", "data-0-alt", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("restore retry --as --wait error = %v", err)
		}
	})

	t.Run("wait-with-as-waits-for-observedGeneration-past-stale-restore-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid)
		tv.Spec.Restore = true
		tv.Status.RestoreClaimName = "data-0"
		tv.Status.Message = "stale invalid error"
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(12 * time.Millisecond)
			_, _ = h.c.CreatePVC(context.Background(), "demo", &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "data-0-fixed"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			})
			h.c.deleteTV("demo", "data-0-1")
		})

		err := h.app.Run(context.Background(), []string{"restore", "data-0-1", "--as", "data-0-fixed", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("restore retry --as from RestoreInvalid error = %v", err)
		}
	})
}
