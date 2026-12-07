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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func TestListTrashedVolumes(t *testing.T) {
	tv1 := makeTV("demo", "data-0-11111111", "data-0", "pv-1", "fast", "20Gi", "tv-uid-1",
		fixedNow.Add(-12*time.Hour), fixedNow.Add(6*24*time.Hour+12*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
	tv1.Labels = map[string]string{"app": "db"}

	tv2 := makeTV("demo", "cache-0-22222222", "cache-0", "pv-2", "standard", "5Gi", "tv-uid-2",
		fixedNow.Add(-48*time.Hour), fixedNow.Add(-10*time.Minute), voltrashv1alpha1.TrashedVolumePhaseRestoreConflict)
	tv2.Status.RestoreClaimName = "cache-0"
	tv2.Status.Message = "PVC already exists"

	tvOther := makeTV("other", "logs-0-33333333", "logs-0", "pv-3", "standard", "1Gi", "tv-uid-3",
		fixedNow.Add(-1*time.Hour), fixedNow.Add(45*time.Minute), voltrashv1alpha1.TrashedVolumePhaseTrashed)

	t.Run("default-namespace-table-and-alias-ls", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv1, tv2, tvOther)
		if err := h.app.Run(context.Background(), []string{"ls"}); err != nil {
			t.Fatalf("ls error = %v", err)
		}
		out := h.out.String()
		if strings.Contains(out, "NAMESPACE") {
			t.Fatalf("did not expect NAMESPACE header without -A:\n%s", out)
		}
		for _, want := range []string{"NAME", "CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES", "data-0-11111111", "6d12h", "cache-0-22222222", "EXPIRED"} {
			if !strings.Contains(out, want) {
				t.Fatalf("expected %q in output:\n%s", want, out)
			}
		}
		if strings.Contains(out, "logs-0-33333333") {
			t.Fatalf("did not expect other namespace volume:\n%s", out)
		}
	})

	t.Run("all-namespaces-wide", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv1, tv2, tvOther)
		if err := h.app.Run(context.Background(), []string{"list", "-A", "-o", "wide"}); err != nil {
			t.Fatalf("list -A -o wide error = %v", err)
		}
		out := h.out.String()
		for _, want := range []string{"NAMESPACE", "VOLUME", "TARGET", "MESSAGE", "other", "logs-0-33333333", "45m", "PVC already exists"} {
			if !strings.Contains(out, want) {
				t.Fatalf("expected %q in wide output:\n%s", want, out)
			}
		}
	})

	t.Run("selector-and-global-flag-before-subcommand", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{}, tv1, tv2, tvOther)
		if err := h.app.Run(context.Background(), []string{"-n", "demo", "list", "-l", "app=db"}); err != nil {
			t.Fatalf("list -l error = %v", err)
		}
		out := h.out.String()
		if !strings.Contains(out, "data-0-11111111") || strings.Contains(out, "cache-0-22222222") {
			t.Fatalf("unexpected selector filtered output:\n%s", out)
		}
	})

	t.Run("json-and-yaml-output", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{}, tv1)
		if err := h.app.Run(context.Background(), []string{"list", "-o", "json"}); err != nil {
			t.Fatalf("list -o json error = %v", err)
		}
		var list voltrashv1alpha1.TrashedVolumeList
		if err := json.Unmarshal(h.out.Bytes(), &list); err != nil {
			t.Fatalf("unmarshal list json: %v", err)
		}
		if list.Kind != "TrashedVolumeList" || len(list.Items) != 1 || list.Items[0].Name != "data-0-11111111" {
			t.Fatalf("unexpected json list: %+v", list)
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"list", "-o", "yaml"}); err != nil {
			t.Fatalf("list -o yaml error = %v", err)
		}
		if !strings.Contains(h.out.String(), "kind: TrashedVolumeList") || !strings.Contains(h.out.String(), "name: data-0-11111111") {
			t.Fatalf("unexpected yaml output:\n%s", h.out.String())
		}
	})

	t.Run("invalid-output-format", func(t *testing.T) {
		h := newTestHarness(t, "demo", interceptor.Funcs{})
		err := h.app.Run(context.Background(), []string{"list", "-o", "xml"})
		if err == nil || !strings.Contains(err.Error(), "unsupported output format") {
			t.Fatalf("expected unsupported output format error, got %v", err)
		}
	})
}

func TestListOrphans(t *testing.T) {
	liveNS := makeNS("live-ns", "ns-live-uid", false)
	recreatedNS := makeNS("recreated-ns", "ns-new-uid", false)
	terminatingNS := makeNS("term-ns", "ns-term-uid", true)

	// 1. Healthy non-orphan PV (must be excluded)
	healthyTV := makeTV("live-ns", "ok-claim-11111111", "ok-claim", "pv-healthy", "standard", "10Gi", "tv-healthy-uid",
		fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
	healthyPV := makeTrashedPV("pv-healthy", "live-ns", "ok-claim", "claim-ok", "ns-live-uid", "ok-claim-11111111", "tv-healthy-uid", fixedNow.Add(24*time.Hour))

	// 2. Bound trashed PV mid-finishRestore (must be excluded)
	boundPV := makeTrashedPV("pv-bound", "deleted-ns", "c-bound", "claim-b", "ns-del-uid", "c-bound-1", string(trash.AbandonedUID), fixedNow.Add(24*time.Hour))
	boundPV.Status.Phase = corev1.VolumeBound

	// 3. NamespaceDeleted (missing NS)
	pvMissingNS := makeTrashedPV("pv-ns-del", "gone-ns", "db-0", "claim-1", "ns-gone-uid", "db-0-1", string(trash.AbandonedUID), fixedNow.Add(48*time.Hour))

	// 4. NamespaceDeleted (terminating NS)
	pvTermNS := makeTrashedPV("pv-ns-term", "term-ns", "db-term", "claim-t", "ns-term-uid", "db-term-1", string(trash.AbandonedUID), fixedNow.Add(48*time.Hour))

	// 5. NamespaceRecreated (UID mismatch)
	pvRecreated := makeTrashedPV("pv-ns-recreated", "recreated-ns", "app-0", "claim-2", "ns-old-uid", "app-0-2", string(trash.AbandonedUID), fixedNow.Add(12*time.Hour))

	// 6. Abandoned (same live NS, AbandonedUID)
	pvAbandoned := makeTrashedPV("pv-abandoned", "live-ns", "ab-0", "claim-3", "ns-live-uid", "ab-0-3", string(trash.AbandonedUID), fixedNow.Add(6*time.Hour))

	// 7. ViewMissing (live NS, real TV UID, but TV was deleted)
	pvViewMissing := makeTrashedPV("pv-view-missing", "live-ns", "vm-0", "claim-4", "ns-live-uid", "vm-0-4", "tv-gone-uid", fixedNow.Add(-5*time.Minute))

	// 8. Forged TV (different UID -> ViewMissing)
	forgedTV := makeTV("live-ns", "forged-0-5", "forged-0", "pv-forged", "standard", "10Gi", "forged-uid",
		fixedNow.Add(-1*time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed)
	pvForged := makeTrashedPV("pv-forged", "live-ns", "forged-0", "claim-5", "ns-live-uid", "forged-0-5", "real-tv-uid", fixedNow.Add(24*time.Hour))

	// Non-trashed PV (must be excluded)
	normalPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-normal"},
		Status:     corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}

	objs := []client.Object{
		liveNS, recreatedNS, terminatingNS,
		healthyTV, forgedTV,
		healthyPV, boundPV, pvMissingNS, pvTermNS, pvRecreated, pvAbandoned, pvViewMissing, pvForged, normalPV,
	}

	t.Run("table-lists-all-orphans-regardless-of-kubeconfig-default-ns", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{}, objs...)
		if err := h.app.Run(context.Background(), []string{"list", "--orphans"}); err != nil {
			t.Fatalf("list --orphans error = %v", err)
		}
		out := h.out.String()
		for _, col := range []string{"PV", "ORIG_NAMESPACE", "ORIG_CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES", "REASON"} {
			if !strings.Contains(out, col) {
				t.Fatalf("missing column %q:\n%s", col, out)
			}
		}
		for _, excluded := range []string{"pv-healthy", "pv-bound", "pv-normal"} {
			if strings.Contains(out, excluded) {
				t.Fatalf("did not expect %q in orphans:\n%s", excluded, out)
			}
		}
		for _, want := range []string{
			"pv-ns-del", OrphanReasonNamespaceDeleted,
			"pv-ns-term",
			"pv-ns-recreated", OrphanReasonNamespaceRecreated,
			"pv-abandoned", OrphanReasonAbandoned,
			"pv-view-missing", OrphanReasonViewMissing, "EXPIRED",
			"pv-forged",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("expected %q in orphan output:\n%s", want, out)
			}
		}
	})

	t.Run("explicit-namespace-filters-orphans-and-json-yaml", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{}, objs...)
		if err := h.app.Run(context.Background(), []string{"list", "--orphans", "-n", "recreated-ns", "-o", "json"}); err != nil {
			t.Fatalf("list --orphans -o json error = %v", err)
		}
		var res OrphanVolumeList
		if err := json.Unmarshal(h.out.Bytes(), &res); err != nil {
			t.Fatalf("unmarshal orphan json: %v", err)
		}
		if len(res.Items) != 1 || res.Items[0].PV != "pv-ns-recreated" || res.Items[0].Reason != OrphanReasonNamespaceRecreated {
			t.Fatalf("unexpected filtered orphan json: %+v", res)
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"list", "--orphans", "-n", "recreated-ns", "-o", "yaml"}); err != nil {
			t.Fatalf("list --orphans -o yaml error = %v", err)
		}
		if !strings.Contains(h.out.String(), "reason: NamespaceRecreated") {
			t.Fatalf("unexpected orphan yaml:\n%s", h.out.String())
		}
	})
}
