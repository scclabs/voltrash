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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

func TestPurgeConfirmationAndPatching(t *testing.T) {
	t.Run("rejects-on-eof-non-interactive-without-yes", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1"})
		if err == nil || !strings.Contains(err.Error(), "no confirmation received") {
			t.Fatalf("expected non-interactive EOF error, got %v", err)
		}
		for _, want := range []string{"demo/data-0-1", "claim=data-0", "capacity=10Gi", "Total: 1 trashed volume(s), 10Gi"} {
			if !strings.Contains(h.err.String(), want) {
				t.Fatalf("expected %q in confirmation stderr:\n%s", want, h.err.String())
			}
		}

		cur, err := h.c.GetTrashedVolume(context.Background(), "demo", "data-0-1")
		if err != nil {
			t.Fatalf("get tv: %v", err)
		}
		if cur.Spec.Purge {
			t.Fatal("expected spec.purge to remain false after EOF rejection")
		}
	})

	t.Run("truncates-large-confirmation-prompt-after-20-items", func(t *testing.T) {
		objs := make([]runtime.Object, 0, 25)
		for i := range 25 {
			objs = append(objs, makeTV("demo", fmt.Sprintf("vol-%02d", i), fmt.Sprintf("c-%02d", i), fmt.Sprintf("pv-%02d", i),
				"fast", "1Gi", types.UID(fmt.Sprintf("u-%02d", i)), fixedNow.Add(-time.Hour), fixedNow.Add(time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed))
		}
		h := newTestHarness(t, "demo", fakeHooks{}, objs...)
		h.in.WriteString("n\n")
		err := h.app.Run(context.Background(), []string{"purge", "--all"})
		if err == nil || !strings.Contains(err.Error(), "aborted by user") {
			t.Fatalf("expected aborted error, got %v", err)
		}
		stderr := h.err.String()
		if !strings.Contains(stderr, "... and 5 more trashed volume(s)") || !strings.Contains(stderr, "Total: 25 trashed volume(s), 25Gi") {
			t.Fatalf("expected truncated summary in stderr:\n%s", stderr)
		}
	})

	t.Run("rejects-on-n-and-accepts-on-y", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)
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

		cur, err := h.c.GetTrashedVolume(context.Background(), "demo", "data-0-1")
		if err != nil {
			t.Fatalf("get tv: %v", err)
		}
		if !cur.Spec.Purge {
			t.Fatal("expected spec.purge=true after confirmation")
		}
	})

	t.Run("purge-all-concurrent-skips-restoring-and-tolerates-notfound", func(t *testing.T) {
		tv1 := makeTV("demo", "a-1", "a", "pv-1", "fast", "10Gi", "u1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tv2 := makeTV("demo", "b-2", "b", "pv-2", "fast", "20Gi", "u2",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseRestoring)
		tv2.Spec.Restore = true
		tv3 := makeTV("demo", "d-4", "d", "pv-4", "fast", "5Gi", "u4",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		tvOther := makeTV("other", "c-3", "c", "pv-3", "fast", "5Gi", "u3",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)

		hooks := fakeHooks{
			patchTV: func(_, name string, _ []byte) error {
				if name == "d-4" {
					return apierrors.NewNotFound(schema.GroupResource{Resource: "trashedvolumes"}, name)
				}
				return nil
			},
		}
		h := newTestHarness(t, "demo", hooks, tv1, tv2, tv3, tvOther)
		if err := h.app.Run(context.Background(), []string{"purge", "--all", "-y", "--chunk-size", "2", "--concurrency", "4"}); err != nil {
			t.Fatalf("purge --all -y error = %v", err)
		}
		if !strings.Contains(h.err.String(), "Skipping trashedvolume demo/b-2") {
			t.Fatalf("expected skipping note on stderr:\n%s", h.err.String())
		}

		cur1, _ := h.c.GetTrashedVolume(context.Background(), "demo", "a-1")
		if !cur1.Spec.Purge {
			t.Fatal("expected demo/a-1 spec.purge=true")
		}
		cur2, _ := h.c.GetTrashedVolume(context.Background(), "demo", "b-2")
		if cur2.Spec.Purge {
			t.Fatal("expected restoring demo/b-2 not to be purged")
		}
		cur3, _ := h.c.GetTrashedVolume(context.Background(), "other", "c-3")
		if cur3.Spec.Purge {
			t.Fatal("expected other/c-3 not to be purged without -A")
		}
	})

	t.Run("arg-validation", func(t *testing.T) {
		h := newTestHarness(t, "demo", fakeHooks{})
		if err := h.app.Run(context.Background(), []string{"purge"}); err == nil {
			t.Fatal("expected error when neither name nor --all provided")
		}
		if err := h.app.Run(context.Background(), []string{"purge", "foo", "--all"}); err == nil {
			t.Fatal("expected error when both name and --all provided")
		}
		if err := h.app.Run(context.Background(), []string{"purge", "foo", "-A"}); err == nil {
			t.Fatal("expected error when -A used without --all")
		}
		if err := h.app.Run(context.Background(), []string{"purge", "--all", "--concurrency", "0"}); err == nil {
			t.Fatal("expected error when --concurrency <= 0")
		}
	})
}

func TestPurgeWait(t *testing.T) {
	t.Run("wait-succeeds-on-deletion-via-watch", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			h.c.deleteTV("demo", "data-0-1")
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

	t.Run("wait-purge-all-uses-watch-not-per-item-get-polling", func(t *testing.T) {
		objs := make([]runtime.Object, 0, 10)
		for i := range 10 {
			objs = append(objs, makeTV("demo", fmt.Sprintf("tv-%02d", i), fmt.Sprintf("c-%02d", i), fmt.Sprintf("pv-%02d", i),
				"fast", "1Gi", types.UID(fmt.Sprintf("u-%02d", i)), fixedNow.Add(-time.Hour), fixedNow.Add(time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed))
		}
		h := newTestHarness(t, "demo", fakeHooks{}, objs...)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(15 * time.Millisecond)
			for i := range 10 {
				h.c.deleteTV("demo", fmt.Sprintf("tv-%02d", i))
			}
		})

		err := h.app.Run(context.Background(), []string{"purge", "--all", "-y", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err != nil {
			t.Fatalf("purge --all --wait error = %v", err)
		}
		if !strings.Contains(h.out.String(), "Purged 10 trashed volumes") {
			t.Fatalf("unexpected output: %q", h.out.String())
		}
		if h.c.hooks.countGetTV != 0 {
			t.Fatalf("expected 0 per-item GetTrashedVolume calls during purge --all --wait, got %d", h.c.hooks.countGetTV)
		}
	})

	t.Run("wait-fails-fast-on-purge-disabled", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			h.c.mutateTV("demo", "data-0-1", func(cur *voltrashv1alpha1.TrashedVolume) {
				cur.Status.ObservedGeneration = cur.Generation
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhasePurgeDisabled
				cur.Status.Message = "Immediate purge is disabled by operator configuration"
			})
		})

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1", "-y", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "Immediate purge is disabled") {
			t.Fatalf("expected PurgeDisabled error, got %v", err)
		}
	})

	t.Run("wait-fails-fast-on-restore-invalid", func(t *testing.T) {
		tv := makeTV("demo", "data-0-1", "data-0", "pv-1", "fast", "10Gi", "tv-uid-1",
			fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
		h := newTestHarness(t, "demo", fakeHooks{}, tv)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(10 * time.Millisecond)
			h.c.mutateTV("demo", "data-0-1", func(cur *voltrashv1alpha1.TrashedVolume) {
				cur.Status.ObservedGeneration = cur.Generation
				cur.Status.Phase = voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid
				cur.Status.Message = "TrashedVolume does not match PersistentVolume pv-1"
			})
		})

		err := h.app.Run(context.Background(), []string{"purge", "data-0-1", "-y", "--wait", "--timeout", "2s"})
		wg.Wait()
		if err == nil || !strings.Contains(err.Error(), "does not match PersistentVolume pv-1") {
			t.Fatalf("expected RestoreInvalid error, got %v", err)
		}
	})
}
