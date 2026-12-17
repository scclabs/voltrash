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
	"k8s.io/apimachinery/pkg/types"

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
	t.Run("managed-pv-labels-skip-with-preconditions-waits-unmanage-then-deletes", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "data-0", "pv-1", "pvc-uid-123")
		pvc.ResourceVersion = "55"
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		var deletedWithUID types.UID
		var capturedPatch []byte
		var wg sync.WaitGroup
		var h *testHarness

		hooks := fakeHooks{
			patchPVC: func(_, _ string, patch []byte) error {
				capturedPatch = append([]byte(nil), patch...)
				wg.Go(func() {
					time.Sleep(10 * time.Millisecond)
					h.c.mutatePV("pv-1", func(cur *corev1.PersistentVolume) {
						delete(cur.Labels, trash.LabelManaged)
						cur.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
					})
				})
				return nil
			},
			deletePVC: func(_, _ string, opts metav1.DeleteOptions) error {
				if opts.Preconditions != nil && opts.Preconditions.UID != nil {
					deletedWithUID = *opts.Preconditions.UID
				}
				return nil
			},
		}

		h = newTestHarness(t, "demo", hooks, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "data-0", "-y", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("hard-delete error = %v", err)
		}

		var patchMap map[string]any
		if err := json.Unmarshal(capturedPatch, &patchMap); err != nil {
			t.Fatalf("unmarshal patch: %v", err)
		}
		meta, _ := patchMap["metadata"].(map[string]any)
		if meta["resourceVersion"] != "55" || meta["uid"] != "pvc-uid-123" {
			t.Fatalf("expected RV+UID preconditions on skip patch, got %+v", meta)
		}
		if deletedWithUID != "pvc-uid-123" {
			t.Fatalf("expected UID precondition 'pvc-uid-123', got %q", deletedWithUID)
		}

		if _, err := h.c.GetPVC(context.Background(), "demo", "data-0"); !apierrors.IsNotFound(err) {
			t.Fatalf("expected PVC to be deleted, got err=%v", err)
		}
	})

	t.Run("forbidden-get-pv-fails-before-prompt-with-fallback-hint", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "data-0", "pv-1", "pvc-uid-403")
		hooks := fakeHooks{
			getPV: func(name string) (*corev1.PersistentVolume, error) {
				return nil, apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumes"}, name, errors.New("denied"))
			},
		}
		h := newTestHarness(t, "demo", hooks, pvc)
		err := h.app.Run(context.Background(), []string{"hard-delete", "data-0"})
		if err == nil || !strings.Contains(err.Error(), "namespace-only fallback") {
			t.Fatalf("expected actionable 403 fallback error before prompt, got %v", err)
		}
		if h.err.Len() != 0 {
			t.Fatalf("expected no confirmation prompt before GetPV RBAC check, got stderr=%q", h.err.String())
		}
	})

	t.Run("unmanaged-delete-pv-succeeds-immediately", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "data-0", "pv-1", "pvc-uid-456")
		pv := makeBoundPV(pvc, false, corev1.PersistentVolumeReclaimDelete)

		h := newTestHarness(t, "demo", fakeHooks{}, pvc, pv)
		if err := h.app.Run(context.Background(), []string{"hard-delete", "data-0", "--yes", "--timeout", "1s"}); err != nil {
			t.Fatalf("hard-delete unmanaged Delete PV error = %v", err)
		}
		if _, err := h.c.GetPVC(context.Background(), "demo", "data-0"); !apierrors.IsNotFound(err) {
			t.Fatalf("expected PVC deleted, got %v", err)
		}
	})

	t.Run("native-unmanaged-retain-pv-warns-in-prompt-and-does-not-hang", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "static-0", "pv-static", "pvc-uid-789")
		pv := makeBoundPV(pvc, false, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", fakeHooks{}, pvc, pv)
		h.in.WriteString("y\n")
		if err := h.app.Run(context.Background(), []string{"hard-delete", "static-0", "--timeout", "500ms"}); err != nil {
			t.Fatalf("hard-delete native Retain PV error = %v", err)
		}
		if !strings.Contains(h.err.String(), "original reclaim policy Retain") {
			t.Fatalf("expected Retain warning in confirmation prompt, got:\n%s", h.err.String())
		}
	})

	t.Run("managed-pv-whose-original-policy-was-retain-does-not-hang", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "orig-retain", "pv-orig-retain", "pvc-uid-999")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)
		pv.Annotations[trash.AnnotationOriginalReclaimPolicy] = string(corev1.PersistentVolumeReclaimRetain)

		var wg sync.WaitGroup
		var h *testHarness
		hooks := fakeHooks{
			patchPVC: func(_, _ string, _ []byte) error {
				wg.Go(func() {
					time.Sleep(10 * time.Millisecond)
					h.c.mutatePV("pv-orig-retain", func(cur *corev1.PersistentVolume) {
						delete(cur.Labels, trash.LabelManaged)
					})
				})
				return nil
			},
		}
		h = newTestHarness(t, "demo", hooks, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "orig-retain", "-y", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("expected managed PV with original Retain policy not to hang, got %v", err)
		}
	})

	t.Run("pending-pvc-deletes-with-rv-precondition-to-prevent-bind-toctou", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       "demo",
				Name:            "pending-0",
				UID:             "uid-pending",
				ResourceVersion: "77",
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		var capturedRV string
		hooks := fakeHooks{
			deletePVC: func(_, _ string, opts metav1.DeleteOptions) error {
				if opts.Preconditions != nil && opts.Preconditions.ResourceVersion != nil {
					capturedRV = *opts.Preconditions.ResourceVersion
				}
				return nil
			},
		}
		h := newTestHarness(t, "demo", hooks, pvc)
		if err := h.app.Run(context.Background(), []string{"hard-delete", "pending-0", "-y"}); err != nil {
			t.Fatalf("hard-delete pending PVC error = %v", err)
		}
		if capturedRV != "77" {
			t.Fatalf("expected ResourceVersion precondition '77' on unbound PVC delete, got %q", capturedRV)
		}
	})

	t.Run("timeout-does-not-delete-pvc", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "stuck-0", "pv-stuck", "pvc-uid-stuck")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", fakeHooks{}, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "stuck-0", "-y", "--timeout", "25ms"})
		if err == nil || !strings.Contains(err.Error(), "timed out waiting for voltrash to unmanage") {
			t.Fatalf("expected timeout error, got %v", err)
		}
		if _, err := h.c.GetPVC(context.Background(), "demo", "stuck-0"); err != nil {
			t.Fatalf("expected PVC to remain undeleted on timeout, got %v", err)
		}
	})

	t.Run("confirmation-rejection-does-not-mutate-pvc", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "keep-0", "pv-keep", "pvc-uid-keep")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)

		h := newTestHarness(t, "demo", fakeHooks{}, pvc, pv)
		h.in.WriteString("n\n")
		err := h.app.Run(context.Background(), []string{"hard-delete", "keep-0"})
		if err == nil || !strings.Contains(err.Error(), "aborted") {
			t.Fatalf("expected aborted error, got %v", err)
		}

		curPVC, err := h.c.GetPVC(context.Background(), "demo", "keep-0")
		if err != nil {
			t.Fatalf("expected PVC to still exist, got %v", err)
		}
		if trash.IsSkipped(curPVC.Labels) {
			t.Fatal("expected PVC NOT to be labeled trash=skip when confirmation was rejected")
		}
	})

	t.Run("pending-pvc-referencing-unrelated-pv-does-not-wait-on-other-pv-and-locks-rv", func(t *testing.T) {
		otherPVC := makeBoundPVC("demo", "owner-0", "pv-shared", "uid-owner")
		otherPV := makeBoundPV(otherPVC, true, corev1.PersistentVolumeReclaimRetain)
		pendingPVC := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       "demo",
				Name:            "pending-spoof",
				UID:             "uid-pending-spoof",
				ResourceVersion: "88",
			},
			Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "pv-shared"},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}

		var capturedRV string
		hooks := fakeHooks{
			deletePVC: func(_, _ string, opts metav1.DeleteOptions) error {
				if opts.Preconditions != nil && opts.Preconditions.ResourceVersion != nil {
					capturedRV = *opts.Preconditions.ResourceVersion
				}
				return nil
			},
		}
		h := newTestHarness(t, "demo", hooks, otherPVC, otherPV, pendingPVC)
		if err := h.app.Run(context.Background(), []string{"hard-delete", "pending-spoof", "-y", "--timeout", "50ms"}); err != nil {
			t.Fatalf("hard-delete pending PVC referencing another claim's PV error = %v", err)
		}
		if capturedRV != "88" {
			t.Fatalf("expected ResourceVersion precondition '88', got %q", capturedRV)
		}
	})

	t.Run("managed-pv-with-missing-annotation-fails-safe-to-retain-without-hanging", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "lost-ann", "pv-lost-ann-cli", "pvc-uid-lost")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)
		// Wipe the recorded original policy; the CLI must not treat the managed
		// PV as safe-to-destroy and must wait for Retain unprotection.
		delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)

		var wg sync.WaitGroup
		var h *testHarness
		hooks := fakeHooks{
			patchPVC: func(_, _ string, _ []byte) error {
				wg.Go(func() {
					time.Sleep(10 * time.Millisecond)
					h.c.mutatePV("pv-lost-ann-cli", func(cur *corev1.PersistentVolume) {
						delete(cur.Labels, trash.LabelManaged)
					})
				})
				return nil
			},
		}
		h = newTestHarness(t, "demo", hooks, pvc, pv)
		err := h.app.Run(context.Background(), []string{"hard-delete", "lost-ann", "-y", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("hard-delete with wiped annotation must not hang on Delete unprotection, got %v", err)
		}
		if !strings.Contains(h.err.String(), "missing or unrecognized") {
			t.Fatalf("expected conservative Retain disclosure for wiped annotation, got:\n%s", h.err.String())
		}
		if _, err := h.c.GetPVC(context.Background(), "demo", "lost-ann"); !apierrors.IsNotFound(err) {
			t.Fatalf("expected PVC deleted, got err=%v", err)
		}
	})

	t.Run("managed-pv-with-missing-annotation-prompt-discloses-retain-assumption", func(t *testing.T) {
		pvc := makeBoundPVC("demo", "lost-ann-2", "pv-lost-ann-2", "pvc-uid-lost-2")
		pv := makeBoundPV(pvc, true, corev1.PersistentVolumeReclaimRetain)
		delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)

		h := newTestHarness(t, "demo", fakeHooks{}, pvc, pv)
		h.in.WriteString("n\n")
		err := h.app.Run(context.Background(), []string{"hard-delete", "lost-ann-2"})
		if err == nil || !strings.Contains(err.Error(), "aborted") {
			t.Fatalf("expected aborted on rejection, got %v", err)
		}
		if !strings.Contains(h.err.String(), "missing or unrecognized") {
			t.Fatalf("expected prompt to disclose wiped-annotation Retain fallback, got:\n%s", h.err.String())
		}
	})
}
