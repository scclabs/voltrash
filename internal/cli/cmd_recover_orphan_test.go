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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func TestRecoverOrphanSuccessAndSafety(t *testing.T) {
	t.Run("recovers-deleted-namespace-orphan-atomically-and-preserves-invariants", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		// Already expired orphan PV to also verify expire-at safety bump.
		orphanPV := makeTrashedPV("pv-orphan-1", "deleted-ns", "db-0", "old-claim-uid", "old-ns-uid",
			"db-0-oldclaim", string(trash.AbandonedUID), fixedNow.Add(-1*time.Hour))

		var capturedPatch []byte
		var pvDeleted bool
		funcs := interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok && pvc.UID == "" {
					pvc.UID = "new-pvc-uid-999"
				}
				return c.Create(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.PersistentVolume); ok {
					var err error
					capturedPatch, err = patch.Data(obj)
					if err != nil {
						return err
					}
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.PersistentVolume); ok {
					pvDeleted = true
				}
				return c.Delete(ctx, obj, opts...)
			},
		}

		h := newTestHarness(t, "default", funcs, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{
			"recover-orphan", "pv-orphan-1",
			"--to-namespace", "recovery-ns",
			"--claim-name", "db-recovered",
			"--label", "env=dr",
			"--annotation", "ticket=INC-42",
		})
		if err != nil {
			t.Fatalf("recover-orphan error = %v", err)
		}
		if pvDeleted {
			t.Fatal("recover-orphan must NEVER delete PersistentVolume")
		}

		// Verify raw PV patch carried optimistic RV lock and cleared claimRef.resourceVersion.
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

		// Verify created PVC uses authoritative PV spec + user metadata.
		pvc := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "recovery-ns", Name: "db-recovered"}, pvc); err != nil {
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

		// Verify updated PV satisfies TrashReconciler / ProtectReconciler invariants.
		updatedPV := &corev1.PersistentVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Name: "pv-orphan-1"}, updatedPV); err != nil {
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

	t.Run("refuses-non-orphan-without-force-and-allows-with-force", func(t *testing.T) {
		origNS := makeNS("tenant-a", "ns-a-uid", false)
		targetNS := makeNS("tenant-b", "ns-b-uid", false)
		activeTV := makeTV("tenant-a", "db-0-11111111", "db-0", "pv-live", "standard", "10Gi", "live-tv-uid",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(48*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		livePV := makeTrashedPV("pv-live", "tenant-a", "db-0", "claim-live", "ns-a-uid", "db-0-11111111", "live-tv-uid", fixedNow.Add(48*time.Hour))

		h := newTestHarness(t, "default", interceptor.Funcs{}, origNS, targetNS, activeTV, livePV)

		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-live", "--to-namespace", "tenant-b"})
		if err == nil || !strings.Contains(err.Error(), "is not orphaned") {
			t.Fatalf("expected refusal for non-orphan PV, got %v", err)
		}
		// Ensure no PVC was created on refusal.
		checkPVC := &corev1.PersistentVolumeClaim{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "tenant-b", Name: "db-0"}, checkPVC); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no PVC created when refusing non-orphan, got %v", err)
		}

		// Explicit --force bypasses orphan check and defaults --claim-name to pv.Spec.ClaimRef.Name.
		if err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-live", "--to-namespace", "tenant-b", "--force"}); err != nil {
			t.Fatalf("recover-orphan --force error = %v", err)
		}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "tenant-b", Name: "db-0"}, checkPVC); err != nil {
			t.Fatalf("expected PVC created with --force, got %v", err)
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

		validOrphan := makeTrashedPV("pv-ok", "gone", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		h := newTestHarness(t, "default", interceptor.Funcs{}, targetNS, termNS, existingPVC, boundPV, unmanagedPV, nonTrashPV, validOrphan)

		cases := []struct {
			name    string
			args    []string
			wantErr string
		}{
			{name: "missing-to-namespace", args: []string{"recover-orphan", "pv-ok"}, wantErr: "--to-namespace is required"},
			{name: "bound-pv", args: []string{"recover-orphan", "pv-bound", "--to-namespace", "target"}, wantErr: "must be in Released phase"},
			{name: "unmanaged-pv", args: []string{"recover-orphan", "pv-unmanaged", "--to-namespace", "target"}, wantErr: "not managed"},
			{name: "non-trashed-pv", args: []string{"recover-orphan", "pv-nontrash", "--to-namespace", "target"}, wantErr: "not marked as trashed"},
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

	t.Run("rolls-back-created-pvc-on-pv-patch-conflict", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		orphanPV := makeTrashedPV("pv-conflict", "deleted-ns", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		funcs := interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok && pvc.UID == "" {
					pvc.UID = "rollback-pvc-uid"
				}
				return c.Create(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.PersistentVolume); ok {
					return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumes"}, obj.GetName(), errors.New("resourceVersion mismatch"))
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}

		h := newTestHarness(t, "default", funcs, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-conflict", "--to-namespace", "recovery-ns"})
		if err == nil || !apierrors.IsConflict(err) {
			t.Fatalf("expected conflict error, got %v", err)
		}

		checkPVC := &corev1.PersistentVolumeClaim{}
		if getErr := h.c.Get(context.Background(), types.NamespacedName{Namespace: "recovery-ns", Name: "db-0"}, checkPVC); !apierrors.IsNotFound(getErr) {
			t.Fatalf("expected newly created PVC to be rolled back after PV conflict, got %v", getErr)
		}
	})

	t.Run("wait-succeeds-when-pvc-and-pv-bind", func(t *testing.T) {
		targetNS := makeNS("recovery-ns", "ns-target-uid", false)
		orphanPV := makeTrashedPV("pv-wait", "deleted-ns", "db-0", "c1", "n1", "t1", string(trash.AbandonedUID), fixedNow.Add(time.Hour))

		var wg sync.WaitGroup
		funcs := interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok && pvc.UID == "" {
					pvc.UID = "bound-pvc-uid"
				}
				return c.Create(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if err := c.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				if _, ok := obj.(*corev1.PersistentVolume); ok {
					wg.Go(func() {
						time.Sleep(10 * time.Millisecond)
						curPVC := &corev1.PersistentVolumeClaim{}
						if err := c.Get(context.Background(), types.NamespacedName{Namespace: "recovery-ns", Name: "db-0"}, curPVC); err == nil {
							curPVC.Status.Phase = corev1.ClaimBound
							_ = c.Status().Update(context.Background(), curPVC)
						}
						curPV := &corev1.PersistentVolume{}
						if err := c.Get(context.Background(), types.NamespacedName{Name: "pv-wait"}, curPV); err == nil {
							curPV.Status.Phase = corev1.VolumeBound
							_ = c.Status().Update(context.Background(), curPV)
						}
					})
				}
				return nil
			},
		}

		h := newTestHarness(t, "default", funcs, targetNS, orphanPV)
		err := h.app.Run(context.Background(), []string{"recover-orphan", "pv-wait", "--to-namespace", "recovery-ns", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("recover-orphan --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), "Recovered orphan pv/pv-wait to bound pvc recovery-ns/db-0") {
			t.Fatalf("unexpected output: %q", h.out.String())
		}
	})
}
