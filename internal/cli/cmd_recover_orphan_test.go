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
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func TestRecoverOrphanSuccessAndSafety(t *testing.T) {
	t.Run("recovers-deleted-namespace-orphan-atomically-and-preserves-invariants", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		orphanPV := makeTrashedPV("pv-orphan-1", "deleted-ns", "db-0", "old-claim-uid", "old-ns-uid",
			"db-0-oldclaim", string(trash.AbandonedUID), fixedNow.Add(-1*time.Hour))

		var capturedPatch []byte
		hooks := fakeHooks{
			createPVC: func(_ string, pvc *corev1.PersistentVolumeClaim) error {
				pvc.UID = "new-pvc-uid-999"
				return nil
			},
			patchPV: func(_ string, patch []byte) error {
				capturedPatch = append([]byte(nil), patch...)
				return nil
			},
		}

		h := newTestHarness(t, "default", hooks, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{
			"recover-orphan", "pv-orphan-1",
			"--to-namespace", "recovery-ns",
			"--claim-name", "db-recovered",
			"--label", "env=dr",
			"--annotation", "ticket=INC-42",
			"-y",
		})
		if err != nil {
			t.Fatalf("recover-orphan error = %v", err)
		}

		var raw map[string]any
		if err := json.Unmarshal(capturedPatch, &raw); err != nil {
			t.Fatalf("unmarshal pv patch: %v", err)
		}
		metaMap, _ := raw["metadata"].(map[string]any)
		if metaMap["resourceVersion"] != "100" {
			t.Fatalf("expected optimistic RV lock '100', got %v", metaMap["resourceVersion"])
		}
		specMap, _ := raw["spec"].(map[string]any)
		claimRefMap, _ := specMap["claimRef"].(map[string]any)
		if rvVal, exists := claimRefMap["resourceVersion"]; !exists || rvVal != nil {
			t.Fatalf("expected claimRef.resourceVersion=null in merge patch, got exists=%v val=%v", exists, rvVal)
		}

		pvc, err := h.c.GetPVC(context.Background(), "recovery-ns", "db-recovered")
		if err != nil {
			t.Fatalf("get recovered pvc: %v", err)
		}
		if pvc.Spec.VolumeName != "pv-orphan-1" {
			t.Fatalf("pvc.Spec.VolumeName = %q, want pv-orphan-1", pvc.Spec.VolumeName)
		}
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "standard" {
			t.Fatalf("unexpected pvc storageClassName: %v", pvc.Spec.StorageClassName)
		}
		if q := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; q.String() != "10Gi" {
			t.Fatalf("pvc storage request = %s, want 10Gi", q.String())
		}
		if pvc.Labels["env"] != "dr" || pvc.Annotations["ticket"] != "INC-42" {
			t.Fatalf("unexpected pvc labels/annotations: %v / %v", pvc.Labels, pvc.Annotations)
		}
		if pvc.Annotations[trash.AnnotationRestoredFrom] != "pv-orphan-1" {
			t.Fatalf("missing restored-from annotation: %v", pvc.Annotations)
		}

		updatedPV, err := h.c.GetPV(context.Background(), "pv-orphan-1")
		if err != nil {
			t.Fatalf("get updated pv: %v", err)
		}
		if !trash.IsManaged(updatedPV.Labels) || !trash.IsTrashed(updatedPV.Labels) {
			t.Fatalf("expected managed=true and trash=true preserved until Bound, got %v", updatedPV.Labels)
		}
		if updatedPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			t.Fatalf("expected Retain policy preserved, got %s", updatedPV.Spec.PersistentVolumeReclaimPolicy)
		}
		if updatedPV.Annotations[trash.AnnotationNamespaceUID] != "ns-target-uid" {
			t.Fatalf("expected namespace-uid=ns-target-uid, got %q", updatedPV.Annotations[trash.AnnotationNamespaceUID])
		}
		if updatedPV.Annotations[trash.AnnotationTrashedVolumeUID] != string(trash.AbandonedUID) {
			t.Fatalf("expected trashed-volume-uid=AbandonedUID, got %q", updatedPV.Annotations[trash.AnnotationTrashedVolumeUID])
		}
		if updatedPV.Spec.ClaimRef == nil ||
			updatedPV.Spec.ClaimRef.Namespace != "recovery-ns" ||
			updatedPV.Spec.ClaimRef.Name != "db-recovered" ||
			updatedPV.Spec.ClaimRef.UID != "new-pvc-uid-999" {
			t.Fatalf("unexpected updated claimRef: %+v", updatedPV.Spec.ClaimRef)
		}
		exp, ok := trash.ExpireAtFrom(updatedPV.Annotations)
		if !ok || !exp.After(fixedNow) {
			t.Fatalf("expected expire-at bumped into future during recovery bind, got %v (ok=%v)", exp, ok)
		}
	})

	t.Run("prompts-for-cross-namespace-and-skips-prompt-for-same-namespace", func(t *testing.T) {
		sameNS := makeNS("team-a", "ns-new-uid", false)
		otherNS := makeNS("team-b", "ns-b-uid", false)
		orphanSame := makeTrashedPV("pv-same", "team-a", "db-0", "c1", "ns-old-uid", "db-0-1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		orphanCross := makeTrashedPV("pv-cross", "team-a", "db-1", "c2", "ns-old-uid", "db-1-1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		h := newTestHarness(t, "default", fakeHooks{}, sameNS, otherNS, orphanSame, orphanCross)

		// Same-namespace orphan recovery succeeds without -y and reuses targetNS (only 1 GetNamespace call).
		if err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-same", "--to-namespace", "team-a"}); err != nil {
			t.Fatalf("same-namespace recover-orphan error = %v", err)
		}
		if h.c.hooks.countGetNS != 1 {
			t.Fatalf("expected targetNS reused inside inspectPVOrphan (1 GetNamespace), got %d", h.c.hooks.countGetNS)
		}

		// Cross-namespace recovery requires confirmation without -y.
		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-cross", "--to-namespace", "team-b"})
		if err == nil || !strings.Contains(err.Error(), "no confirmation received") {
			t.Fatalf("expected confirmation prompt for cross-namespace recovery, got %v", err)
		}
		if !strings.Contains(h.err.String(), "Cross-namespace recovery") {
			t.Fatalf("expected cross-namespace caution on stderr:\n%s", h.err.String())
		}
	})

	t.Run("refuses-non-orphan-without-force-and-allows-with-force-and-yes", func(t *testing.T) {
		origNS := makeNS("tenant-a", "ns-a-uid", false)
		targetNS := makeNS("tenant-b", "ns-b-uid", false)
		activeTV := makeTV("tenant-a", "db-0-11111111", "db-0", "pv-live", "standard", "10Gi", "live-tv-uid",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(48*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		livePV := makeTrashedPV("pv-live", "tenant-a", "db-0", "claim-live", "ns-a-uid", "db-0-11111111", "live-tv-uid", fixedNow.Add(48*time.Hour))

		h := newTestHarness(t, "default", fakeHooks{}, origNS, targetNS, activeTV, livePV)

		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-live", "--to-namespace", "tenant-b", "-y"})
		if err == nil || !strings.Contains(err.Error(), "is not orphaned") {
			t.Fatalf("expected refusal for non-orphan PV, got %v", err)
		}
		if _, err := h.c.GetPVC(context.Background(), "tenant-b", "db-0"); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no PVC created when refusing non-orphan, got %v", err)
		}

		if err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-live", "--to-namespace", "tenant-b", "--force", "-y"}); err != nil {
			t.Fatalf("recover-orphan --force -y error = %v", err)
		}
		if _, err := h.c.GetPVC(context.Background(), "tenant-b", "db-0"); err != nil {
			t.Fatalf("expected PVC created with --force -y, got %v", err)
		}
		if _, err := h.c.GetTrashedVolume(context.Background(), "tenant-a", "db-0-11111111"); !apierrors.IsNotFound(err) {
			t.Fatalf("expected superseded TrashedVolume deleted on --force recovery, got err=%v", err)
		}
		updatedLivePV, err := h.c.GetPV(context.Background(), "pv-live")
		if err != nil {
			t.Fatalf("get updated pv-live: %v", err)
		}
		if updatedLivePV.Annotations[trash.AnnotationTrashedVolume] != orphanRecoveryFallbackView {
			t.Fatalf("expected trashed-volume annotation overwritten to %q, got %q",
				orphanRecoveryFallbackView, updatedLivePV.Annotations[trash.AnnotationTrashedVolume])
		}
	})

	t.Run("safety-refusals", func(t *testing.T) {
		targetNS := makeNS("target", "ns-t-uid", false)
		termNS := makeNS("terminating", "ns-term-uid", true)
		existingPVC := makeBoundPVC("target", "db-0", "pv-other", "u-other")

		boundPV := makeTrashedPV("pv-bound", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		boundPV.Status.Phase = corev1.VolumeBound

		unmanagedPV := makeTrashedPV("pv-unmanaged", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		delete(unmanagedPV.Labels, trash.LabelManaged)

		nonTrashPV := makeTrashedPV("pv-nontrash", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		delete(nonTrashPV.Labels, trash.LabelTrash)

		zeroCapPV := makeTrashedPV("pv-zerocap", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		zeroCapPV.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("0")

		noModesPV := makeTrashedPV("pv-nomodes", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))
		noModesPV.Spec.AccessModes = nil

		validOrphan := makeTrashedPV("pv-ok", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		h := newTestHarness(t, "default", fakeHooks{}, targetNS, termNS, existingPVC, boundPV, unmanagedPV, nonTrashPV, zeroCapPV, noModesPV, validOrphan)

		cases := []struct {
			name    string
			args    []string
			wantErr string
		}{
			{name: "missing-to-namespace", args: []string{"recover-orphan", "pv-ok"}, wantErr: "--to-namespace is required"},
			{name: "invalid-to-namespace", args: []string{"recover-orphan", "pv-ok", "--to-namespace", "BAD_NS"}, wantErr: "invalid namespace"},
			{name: "bound-pv", args: []string{"recover-orphan", "pv-bound", "--to-namespace", "target"}, wantErr: "must be in Released phase"},
			{name: "unmanaged-pv", args: []string{"recover-orphan", "pv-unmanaged", "--to-namespace", "target"}, wantErr: "not managed"},
			{name: "non-trashed-pv", args: []string{"recover-orphan", "pv-nontrash", "--to-namespace", "target"}, wantErr: "not marked as trashed"},
			{name: "zero-capacity-pv", args: []string{"recover-orphan", "pv-zerocap", "--to-namespace", "target"}, wantErr: "no positive storage capacity"},
			{name: "no-access-modes-pv", args: []string{"recover-orphan", "pv-nomodes", "--to-namespace", "target"}, wantErr: "no accessModes"},
			{name: "missing-target-ns", args: []string{"recover-orphan", "pv-ok", "--to-namespace", "does-not-exist"}, wantErr: "not found"},
			{name: "terminating-target-ns", args: []string{"recover-orphan", "pv-ok", "--to-namespace", "terminating"}, wantErr: "is terminating"},
			{name: "existing-target-pvc", args: []string{"recover-orphan", "pv-ok", "--to-namespace", "target"}, wantErr: "already exists"},
			{name: "reserved-label-prefix", args: []string{"recover-orphan", "pv-ok", "--to-namespace", "target", "--claim-name", "fresh", "--label", "voltrash.scclabs.dev/trash=skip"}, wantErr: "reserved prefix"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := h.app.Run(context.Background(), tc.args)
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantErr)) {
					t.Fatalf("case %s: got err=%v, want substring %q", tc.name, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("rolls-back-created-pvc-with-uid-and-rv-on-pv-patch-conflict", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		orphanPV := makeTrashedPV("pv-conflict", "deleted-ns", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		var rollbackPre *metav1.Preconditions
		hooks := fakeHooks{
			createPVC: func(_ string, pvc *corev1.PersistentVolumeClaim) error {
				pvc.UID = "rollback-pvc-uid"
				return nil
			},
			patchPV: func(name string, _ []byte) error {
				return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumes"}, name, errors.New("resourceVersion mismatch"))
			},
			deletePVC: func(_, _ string, opts metav1.DeleteOptions) error {
				rollbackPre = opts.Preconditions
				return nil
			},
		}

		h := newTestHarness(t, "default", hooks, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-conflict", "--to-namespace", "recovery-ns", "-y"})
		if err == nil || !apierrors.IsConflict(err) {
			t.Fatalf("expected conflict error, got %v", err)
		}
		if rollbackPre == nil || rollbackPre.UID == nil || *rollbackPre.UID != "rollback-pvc-uid" || rollbackPre.ResourceVersion == nil || *rollbackPre.ResourceVersion == "" {
			t.Fatalf("expected rollback delete to carry UID + ResourceVersion preconditions, got %+v", rollbackPre)
		}
		if _, getErr := h.c.GetPVC(context.Background(), "recovery-ns", "db-0"); !apierrors.IsNotFound(getErr) {
			t.Fatalf("expected newly created PVC to be rolled back after PV conflict, got %v", getErr)
		}
	})

	t.Run("wait-succeeds-via-watch-when-pvc-and-pv-bind-with-matching-uid", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		orphanPV := makeTrashedPV("pv-wait", "deleted-ns", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		var wg sync.WaitGroup
		var h *testHarness
		hooks := fakeHooks{
			createPVC: func(_ string, pvc *corev1.PersistentVolumeClaim) error {
				pvc.UID = "bound-pvc-uid"
				return nil
			},
			patchPV: func(_ string, _ []byte) error {
				wg.Go(func() {
					time.Sleep(10 * time.Millisecond)
					h.c.mutatePVC("recovery-ns", "db-0", func(cur *corev1.PersistentVolumeClaim) {
						cur.Status.Phase = corev1.ClaimBound
					})
					h.c.mutatePV("pv-wait", func(cur *corev1.PersistentVolume) {
						cur.Status.Phase = corev1.VolumeBound
					})
				})
				return nil
			},
		}

		h = newTestHarness(t, "default", hooks, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-wait", "--to-namespace", "recovery-ns", "-y", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("recover-orphan --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), "Recovered orphan pv/pv-wait to bound pvc recovery-ns/db-0") {
			t.Fatalf("unexpected output: %q", h.out.String())
		}
	})
}
