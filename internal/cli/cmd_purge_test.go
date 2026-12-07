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

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

func TestPurgeConfirmationAndPatching(t *testing.T) {
	t.Run("rejects-on-eof-non-interactive-without-yes", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1"})
		if err == nil || !strings.Contains(err.Error(), "no confirmation received") {
			t.Fatalf("expected non-interactive EOF error, got %v", err)
		}
		// Prompt on stderr must have shown name, claim, capacity.
		for _, want := range []string{"demo/data-0-1", "claim=data-0", "capacity=10Gi"} {
			if !strings.Contains(h.err.String(), want) {
				t.Fatalf("expected %q in confirmation stderr:\n%s", want, h.err.String())
			}
		}

		cur := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err != nil {
			t.Fatalf("get tv: %v", err)
		}
		if cur.Spec.Purge {
			t.Fatal("expected spec.purge to remain false after EOF rejection")
		}
	})

	t.Run("rejects-on-n-and-accepts-on-y", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)
		h.in.WriteString("n\n")

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1"})
		if err == nil || !strings.Contains(err.Error(), "aborted by user") {
			t.Fatalf("expected aborted by user error, got %v", err)
		}

		h.in.Reset()
		h.in.WriteString("yes\n")
		if err := h.app.Run(context.Background(), []string{"purge", "data-0-1"}); err != nil {
			t.Fatalf("purge with 'yes' confirmation error = %v", err)
		}

		cur := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err != nil {
			t.Fatalf("get tv: %v", err)
		}
		if !cur.Spec.Purge {
			t.Fatal("expected spec.purge=true after confirmation")
		}
	})

	t.Run("purge-all-skips-restoring-and-patches-others", func(t *testing.T) {
		tv1 := makeTV("demo", "a-1", "a", "pv-1", "fast", "10Gi", "u1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv2 := makeTV("demo", "b-2", "b", "pv-2", "fast", "20Gi", "u2",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoring)
		tv2.Spec.Restore = true
		tvOther := makeTV("other", "c-3", "c", "pv-3", "fast", "5Gi", "u3",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)

		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv1, tv2, tvOther)
		if err := h.app.Run(context.Background(), []string{"purge", "--all", "-y"}); err != nil {
			t.Fatalf("purge --all -y error = %v", err)
		}
		if !strings.Contains(h.err.String(), "Skipping trashedvolume demo/b-2") {
			t.Fatalf("expected skipping note on stderr:\n%s", h.err.String())
		}

		cur1 := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "a-1"}, cur1); err != nil {
			t.Fatalf("get demo/a-1: %v", err)
		}
		if !cur1.Spec.Purge {
			t.Fatal("expected demo/a-1 spec.purge=true")
		}

		cur2 := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "b-2"}, cur2); err != nil {
			t.Fatalf("get demo/b-2: %v", err)
		}
		if cur2.Spec.Purge {
			t.Fatal("expected restoring demo/b-2 not to be purged")
		}

		cur3 := &voltrashv1alpha1.TrashedVolume{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "other", Name: "c-3"}, cur3); err != nil {
			t.Fatalf("get other/c-3: %v", err)
		}
		if cur3.Spec.Purge {
			t.Fatal("expected other/c-3 not to be purged without -A")
		}
	})

	t.Run("arg-validation", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), []string{"purge"}); err == nil {
			t.Fatal("expected error when neither name nor --all provided")
		}
		if err := h.app.Run(context.Background(), []string{"purge", "foo", "--all"}); err == nil {
			t.Fatal("expected error when both name and --all provided")
		}
		if err := h.app.Run(context.Background(), []string{"purge", "foo", "-A"}); err == nil {
			t.Fatal("expected error when -A used without --all")
		}
	})
}

func TestPurgeWait(t *testing.T) {
	t.Run("wait-succeeds-on-deletion", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			_ = h.c.Delete(context.Background(), tv)
		})

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1", "--yes", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("purge --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), "Purged trashedvolume demo/data-0-1") {
			t.Fatalf("unexpected output: %q", h.out.String())
		}
	})

	t.Run("wait-fails-fast-on-purge-disabled", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(8 * time.Millisecond)
			cur := &voltrashv1alpha1.TrashedVolume{}
			if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "data-0-1"}, cur); err == nil {
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhasePurgeDisabled
				cur.Status.Message = "Immediate purge is disabled by operator configuration"
				_ = h.c.Status().Update(context.Background(), cur)
			}
		})

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1", "-y", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "Immediate purge is disabled") {
			t.Fatalf("expected PurgeDisabled error, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-restore-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid)
		tv.Status.Message = "TrashedVolume does not match PersistentVolume pv-1"
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv)

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1", "-y", "--wait", "--timeout", "2s"})
		if err == nil || !strings.Contains(err.Error(), "does not match PersistentVolume pv-1") {
			t.Fatalf("expected RestoreInvalid error, got %v", err)
		}
	})
}
