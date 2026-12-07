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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

func TestExtendCalculationsAndValidation(t *testing.T) {
	initialExpire := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	extendedExpire := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	t.Run("by-uses-max-of-status-and-spec-expireAt", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv.Status.ExpireAt = new(metav1.NewTime(extendedExpire))

		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)
		if err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--by", "1d12h"}); err != nil {
			t.Fatalf("extend --by error = %v", err)
		}

		updated := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, updated); err != nil {
			t.Fatalf("get tv: %v", err)
		}
		want := extendedExpire.Add(36 * time.Hour)
		if updated.Spec.ExtendUntil == nil || !updated.Spec.ExtendUntil.Time.Equal(want) {
			t.Fatalf("extendUntil = %v, want %v", updated.Spec.ExtendUntil, want)
		}
		if !strings.Contains(h.out.String(), "RetentionExtended") {
			t.Fatalf("expected RetentionExtended reminder, got:\n%s", h.out.String())
		}
	})

	t.Run("by-falls-back-to-spec-expireAt-when-status-missing", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv.Status.ExpireAt = nil

		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)
		if err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--by", "7d"}); err != nil {
			t.Fatalf("extend --by 7d error = %v", err)
		}
		updated := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, updated); err != nil {
			t.Fatalf("get tv: %v", err)
		}
		want := initialExpire.Add(7 * 24 * time.Hour)
		if updated.Spec.ExtendUntil == nil || !updated.Spec.ExtendUntil.Time.Equal(want) {
			t.Fatalf("extendUntil = %v, want %v", updated.Spec.ExtendUntil, want)
		}
	})

	t.Run("until-rfc3339-valid-and-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		if err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--until", "2026-12-25T00:00:00Z"}); err != nil {
			t.Fatalf("extend --until error = %v", err)
		}
		updated := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, updated); err != nil {
			t.Fatalf("get tv: %v", err)
		}
		if updated.Spec.ExtendUntil == nil || updated.Spec.ExtendUntil.UTC().Format(time.RFC3339) != "2026-12-25T00:00:00Z" {
			t.Fatalf("unexpected extendUntil: %v", updated.Spec.ExtendUntil)
		}

		// Rejects timestamp not after initial expireAt.
		err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--until", "2026-12-16T00:00:00Z"})
		if err == nil || !strings.Contains(err.Error(), "must be after initial expireAt") {
			t.Fatalf("expected expireAt bound error, got %v", err)
		}
	})

	t.Run("mutually-exclusive-and-missing-flags", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), []string{"extend", "tv-1"}); err == nil {
			t.Fatal("expected error when neither --by nor --until is provided")
		}
		if err := h.app.Run(context.Background(), []string{"extend", "tv-1", "--by", "24h", "--until", "2026-12-25T00:00:00Z"}); err == nil {
			t.Fatal("expected mutual exclusion error")
		}
		if err := h.app.Run(context.Background(), []string{"extend", "tv-1", "--by", "-5h"}); err == nil {
			t.Fatal("expected invalid duration error")
		}
	})

	t.Run("rejects-before-patching-when-restore-or-purge-requested", func(t *testing.T) {
		tvRestoring := makeTV("demo", "tv-restoring", "c1", "pv-1", "fast", "10Gi", "u1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseRestoring)
		tvRestoring.Spec.Restore = true

		tvPurging := makeTV("demo", "tv-purging", "c2", "pv-2", "fast", "10Gi", "u2",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tvPurging.Spec.Purge = true

		h := newTestHarness(t, "demo", interceptor.Funcs{}, tvRestoring, tvPurging)

		err := h.app.Run(context.Background(), []string{"extend", "tv-restoring", "--by", "24h"})
		if err == nil || !strings.Contains(err.Error(), "restore is already in progress") {
			t.Fatalf("expected restore-in-progress error, got %v", err)
		}
		cur := &voltrashv1alpha1.TrashedVolume{}
		if getErr := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "tv-restoring"}, cur); getErr != nil {
			t.Fatalf("get tv-restoring: %v", getErr)
		}
		if cur.Spec.ExtendUntil != nil {
			t.Fatalf("expected tv-restoring not to be patched, got extendUntil=%v", cur.Spec.ExtendUntil)
		}

		err = h.app.Run(context.Background(), []string{"extend", "tv-purging", "--by", "24h"})
		if err == nil || !strings.Contains(err.Error(), "purge is already requested") {
			t.Fatalf("expected purge-requested error, got %v", err)
		}
		cur = &voltrashv1alpha1.TrashedVolume{}
		if getErr := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "tv-purging"}, cur); getErr != nil {
			t.Fatalf("get tv-purging: %v", getErr)
		}
		if cur.Spec.ExtendUntil != nil {
			t.Fatalf("expected tv-purging not to be patched, got extendUntil=%v", cur.Spec.ExtendUntil)
		}
	})
}

func TestExtendWait(t *testing.T) {
	initialExpire := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	t.Run("wait-accepted", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		wantExpire := initialExpire.Add(48 * time.Hour)
		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			cur := &voltrashv1alpha1.TrashedVolume{}
			if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err == nil {
				cur.Status.ExpireAt = new(metav1.NewTime(wantExpire))
				cur.Status.Conditions = []metav1.Condition{{
					Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
					Status:  metav1.ConditionTrue,
					Reason:  "RetentionExtended",
					Message: "Expiration extended to " + wantExpire.Format(time.RFC3339),
				}}
				_ = h.c.Status().Update(context.Background(), cur)
			}
		})

		err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--by", "48h", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("extend --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), wantExpire.Format(time.RFC3339)) {
			t.Fatalf("expected extended timestamp in output:\n%s", h.out.String())
		}
	})

	t.Run("wait-rejected", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			cur := &voltrashv1alpha1.TrashedVolume{}
			if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err == nil {
				cur.Status.Conditions = []metav1.Condition{{
					Type:    voltrashv1alpha1.ConditionTypeRetentionExtended,
					Status:  metav1.ConditionFalse,
					Reason:  "ExtendRejected",
					Message: "Requested extendUntil exceeds maximum retention deadline",
				}}
				_ = h.c.Status().Update(context.Background(), cur)
			}
		})

		err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--by", "90d", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "exceeds maximum retention deadline") {
			t.Fatalf("expected rejection error, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-non-extendable-phases", func(t *testing.T) {
		phases := []struct {
			phase   voltrashv1alpha1.TrashedVolumePhase
			message string
		}{
			{phase: voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid, message: "TrashedVolume does not match PersistentVolume pv-1"},
			{phase: voltrashv1alpha1.TrashedVolumePhasePurgeDisabled, message: "Immediate purge is disabled by operator configuration"},
			{phase: voltrashv1alpha1.TrashedVolumePhaseRestoring, message: "Waiting for PersistentVolumeClaim data-0 to bind"},
		}
		for _, tc := range phases {
			t.Run(string(tc.phase), func(t *testing.T) {
				tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
					fixedNow, initialExpire, voltrashv1alpha1.TrashedVolumePhaseTrashed)
				tv.Generation = 2
				tv.Status.ObservedGeneration = 1
				h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

				var wg sync.WaitGroup
				wg.Go(func() {
					time.Sleep(8 * time.Millisecond)
					cur := &voltrashv1alpha1.TrashedVolume{}
					if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err == nil {
						cur.Status.ObservedGeneration = 2
						cur.Status.Phase = tc.phase
						cur.Status.Message = tc.message
						_ = h.c.Status().Update(context.Background(), cur)
					}
				})

				err := h.app.Run(context.Background(), []string{"extend", "data-0-1", "--by", "24h", "--wait", "--timeout", "2s"})
				wg.Wait()
				if err == nil || !strings.Contains(err.Error(), string(tc.phase)) || !strings.Contains(err.Error(), tc.message) {
					t.Fatalf("expected fast-fail error for phase %s with message %q, got %v", tc.phase, tc.message, err)
				}
			})
		}
	})
}
