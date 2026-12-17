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

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

func drainEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func hasEvent(evs []string, substr string) bool {
	for _, ev := range evs {
		if strings.Contains(ev, substr) {
			return true
		}
	}
	return false
}

func newBoundPV(name, ns, claimName, scName string, managed bool) *corev1.PersistentVolume {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			StorageClassName:              scName,
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  ns,
				Name:       claimName,
				UID:        types.UID("uid-" + claimName),
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	if managed {
		pv.Labels = map[string]string{trash.LabelManaged: trash.ValueTrue}
		pv.Annotations = map[string]string{
			trash.AnnotationOriginalReclaimPolicy: string(corev1.PersistentVolumeReclaimDelete),
			trash.AnnotationNamespaceUID:          "uid-" + ns,
		}
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	}
	return pv
}

func newReleasedManagedPV(name, ns, nsUID, claimName, scName, size string) *corev1.PersistentVolume {
	vm := corev1.PersistentVolumeFilesystem
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
			},
			Annotations: map[string]string{
				trash.AnnotationOriginalReclaimPolicy: string(corev1.PersistentVolumeReclaimDelete),
				trash.AnnotationNamespaceUID:          nsUID,
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              scName,
			VolumeMode:                    &vm,
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  ns,
				Name:       claimName,
				UID:        types.UID("uid-" + claimName),
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
}

func TestProtectScopeFilteringStorageClassAndNamespace(t *testing.T) {
	ctx := context.Background()
	nsEnabled := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ns-enabled",
			UID:    "uid-ns-enabled",
			Labels: map[string]string{"voltrash.scclabs.dev/enabled": "true"},
		},
	}
	nsNoLabel := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ns-nolabel",
			UID:  "uid-ns-nolabel",
		},
	}
	nsExcluded := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "kube-system",
			UID:    "uid-kube-system",
			Labels: map[string]string{"voltrash.scclabs.dev/enabled": "true"},
		},
	}
	scAllowed := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "fast"},
		Provisioner: "csi.example.com",
	}
	scSkipped := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "gold", Labels: map[string]string{trash.LabelTrash: trash.ValueSkip}},
		Provisioner: "csi.example.com",
	}

	// 1. Allowed SC + matching NS -> protected.
	pvOK := newBoundPV("pv-ok", "ns-enabled", "c-ok", "fast", false)
	// 2. Excluded SC (even though also in IncludeStorageClasses -> exclude wins) -> unmanaged.
	pvExcludedSC := newBoundPV("pv-exc-sc", "ns-enabled", "c-exc-sc", "both-sc", true)
	// 3. Not in IncludeStorageClasses -> left unmanaged.
	pvNotIncludedSC := newBoundPV("pv-not-inc", "ns-enabled", "c-not-inc", "other-sc", false)
	// 4. StorageClass has trash=skip -> unmanaged.
	pvSkippedSC := newBoundPV("pv-skip-sc", "ns-enabled", "c-skip-sc", "gold", true)
	// 5. Namespace in --exclude-namespaces -> unmanaged.
	pvExcludedNS := newBoundPV("pv-exc-ns", "kube-system", "c-exc-ns", "fast", true)
	// 6. Namespace doesn't match --namespace-selector -> unmanaged.
	pvNoSelector := newBoundPV("pv-nosel", "ns-nolabel", "c-nosel", "fast", true)

	sel, err := labels.Parse("voltrash.scclabs.dev/enabled=true")
	if err != nil {
		t.Fatal(err)
	}
	c := newSecurityClient(t, nsEnabled, nsNoLabel, nsExcluded, scAllowed, scSkipped,
		pvOK, pvExcludedSC, pvNotIncludedSC, pvSkippedSC, pvExcludedNS, pvNoSelector)
	r := &ProtectReconciler{
		Client:                c,
		IncludeStorageClasses: trash.ParseCSVSet("fast,gold,both-sc"),
		ExcludeStorageClasses: trash.ParseCSVSet("both-sc"),
		ExcludeNamespaces:     trash.ParseCSVSet("kube-system"),
		NamespaceSelector:     sel,
	}

	// Verify predicate helper behavior for scope-excluded PVs.
	if !r.pvNeedsProtect(pvExcludedSC) {
		t.Fatal("already-managed excluded-SC PV should be enqueued to unmanage")
	}
	if r.pvNeedsProtect(pvNotIncludedSC) {
		t.Fatal("unmanaged non-included-SC PV should be skipped by predicate")
	}
	if !r.pvNeedsProtect(pvExcludedNS) {
		t.Fatal("already-managed excluded-NS PV should be enqueued to unmanage")
	}

	for _, name := range []string{"pv-ok", "pv-exc-sc", "pv-not-inc", "pv-skip-sc", "pv-exc-ns", "pv-nosel"} {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
			t.Fatalf("Reconcile(%s) error: %v", name, err)
		}
	}

	got := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-ok"}, got); err != nil {
		t.Fatal(err)
	}
	if !trash.IsManaged(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("pv-ok should be protected, got labels=%v policy=%s", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
	}

	for _, name := range []string{"pv-exc-sc", "pv-not-inc", "pv-skip-sc", "pv-exc-ns", "pv-nosel"} {
		if err := c.Get(ctx, types.NamespacedName{Name: name}, got); err != nil {
			t.Fatal(err)
		}
		if trash.IsManaged(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("%s should be unmanaged/Delete, got labels=%v policy=%s", name, got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
		}
	}

	// Verify O(1) StorageClass index returns PVs for sc "gold".
	list := &corev1.PersistentVolumeList{}
	if err := c.List(ctx, list, client.MatchingFields{IndexPVByStorageClass: "gold"}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "pv-skip-sc" {
		t.Fatalf("IndexPVByStorageClass(gold) = %d items, want [pv-skip-sc]", len(list.Items))
	}

	// Verify pvsInNamespace enqueues pv-nosel when ns-nolabel gains the selector label.
	nsNoLabel.Labels = map[string]string{"voltrash.scclabs.dev/enabled": "true"}
	reqs := r.pvsInNamespace(ctx, nsNoLabel)
	if len(reqs) != 1 || reqs[0].Name != "pv-nosel" {
		t.Fatalf("pvsInNamespace after matching selector = %v, want [pv-nosel]", reqs)
	}
}

func TestThreeLevelRetentionAndMaxRetentionCap(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	nsOverride := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "ns-override",
		UID:         "uid-ns-override",
		Annotations: map[string]string{trash.AnnotationRetention: "10h"},
	}}
	nsPlain := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "ns-plain",
		UID:  "uid-ns-plain",
	}}
	nsBad := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "ns-bad",
		UID:         "uid-ns-bad",
		Annotations: map[string]string{trash.AnnotationRetention: "7days"},
	}}
	nsTooHigh := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "ns-high",
		UID:         "uid-ns-high",
		Annotations: map[string]string{trash.AnnotationRetention: "200h"},
	}}

	sc48h := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-48h", Annotations: map[string]string{trash.AnnotationRetention: "48h"}},
		Provisioner: "csi.example.com",
	}
	scBad := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-bad", Annotations: map[string]string{trash.AnnotationRetention: "forever"}},
		Provisioner: "csi.example.com",
	}
	scTooHigh := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-high", Annotations: map[string]string{trash.AnnotationRetention: "120h"}},
		Provisioner: "csi.example.com",
	}

	pvNSWins := newReleasedManagedPV("pv-ns-wins", "ns-override", "uid-ns-override", "c1", "sc-48h", "1Gi")
	pvSCWins := newReleasedManagedPV("pv-sc-wins", "ns-plain", "uid-ns-plain", "c2", "sc-48h", "1Gi")
	pvNSBadFallbackSC := newReleasedManagedPV("pv-ns-bad-sc", "ns-bad", "uid-ns-bad", "c3", "sc-48h", "1Gi")
	pvBothBadFallbackDef := newReleasedManagedPV("pv-both-bad", "ns-bad", "uid-ns-bad", "c4", "sc-bad", "1Gi")
	pvNSCapped := newReleasedManagedPV("pv-ns-capped", "ns-high", "uid-ns-high", "c5", "sc-48h", "1Gi")
	pvSCCapped := newReleasedManagedPV("pv-sc-capped", "ns-plain", "uid-ns-plain", "c6", "sc-high", "1Gi")

	c := newSecurityClient(t, nsOverride, nsPlain, nsBad, nsTooHigh, sc48h, scBad, scTooHigh,
		pvNSWins, pvSCWins, pvNSBadFallbackSC, pvBothBadFallbackDef, pvNSCapped, pvSCCapped)
	rec := events.NewFakeRecorder(30)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		MaxRetention:     72 * time.Hour,
		Recorder:         rec,
		Now:              func() time.Time { return now },
	}

	beforeCapped := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpRetention, metrics.ResultCapped))

	expectations := map[string]time.Duration{
		"pv-ns-wins":   10 * time.Hour,
		"pv-sc-wins":   48 * time.Hour,
		"pv-ns-bad-sc": 48 * time.Hour,
		"pv-both-bad":  24 * time.Hour,
		"pv-ns-capped": 72 * time.Hour,
		"pv-sc-capped": 72 * time.Hour,
	}
	for pvName, wantDur := range expectations {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: pvName}}); err != nil {
			t.Fatalf("Reconcile(%s) error: %v", pvName, err)
		}
		gotPV := &corev1.PersistentVolume{}
		if err := c.Get(ctx, types.NamespacedName{Name: pvName}, gotPV); err != nil {
			t.Fatal(err)
		}
		exp, ok := trash.ExpireAtFrom(gotPV.Annotations)
		if !ok || !exp.Equal(now.Add(wantDur)) {
			t.Fatalf("%s expireAt = %v (ok=%v), want %v", pvName, exp, ok, now.Add(wantDur))
		}
	}

	afterCapped := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpRetention, metrics.ResultCapped))
	if afterCapped != beforeCapped+2 {
		t.Fatalf("retention capped metric = %v, want %v", afterCapped, beforeCapped+2)
	}
	evs := drainEvents(rec)
	if !hasEvent(evs, eventReasonInvalidRetention) {
		t.Fatalf("expected InvalidRetention event, got %v", evs)
	}
	if !hasEvent(evs, eventReasonRetentionCapped) {
		t.Fatalf("expected RetentionCapped event, got %v", evs)
	}
}

func TestReconcileExtendDoesNotInflateCapFromUncappedInitialRetention(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	trashedAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	// Suppose volume entered trash when max-retention was higher (initial 10d = 240h).
	storedExpire := trashedAt.Add(240 * time.Hour)
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-uncapped", "ns-demo", "uid-demo", "data", "claim-1", tvName, "tv-uid-1")
	pv.Annotations[trash.AnnotationTrashedAt] = trashedAt.Format(time.RFC3339)
	pv.Annotations[trash.AnnotationExpireAt] = storedExpire.Format(time.RFC3339)

	// User tries to extend even further to 300h after operator lowered max-retention to 72h.
	reqFurther := metav1.NewTime(trashedAt.Add(300 * time.Hour))
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-uid-1", Generation: 2},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-uncapped",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(trashedAt),
			ExpireAt:         metav1.NewTime(storedExpire),
			ExtendUntil:      &reqFurther,
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		MaxRetention:     72 * time.Hour,
		Recorder:         events.NewFakeRecorder(10),
		Now:              func() time.Time { return trashedAt.Add(time.Hour) },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-uncapped"}}); err != nil {
		t.Fatal(err)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-uncapped"}, gotPV); err != nil {
		t.Fatal(err)
	}
	// Stored PV expire-at must neither increase past maxRetention nor be shortened.
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(storedExpire) {
		t.Fatalf("PV expire-at = %v, want unchanged %v", exp, storedExpire)
	}
	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != eventReasonExtendRejected {
		t.Fatalf("expected ExtendRejected condition, got %+v", cond)
	}
}

func TestNamespaceAllowPurgeOverride(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	cases := []struct {
		name              string
		globalAllowPurge  bool
		nsAnnotations     map[string]string
		wantPurged        bool
		wantInvalidEvent  bool
		wantDisabledEvent bool
	}{
		{
			name:             "global true and namespace false disables purge",
			globalAllowPurge: true,
			nsAnnotations:    map[string]string{trash.AnnotationAllowPurge: "false"},
			wantPurged:       false, wantDisabledEvent: true,
		},
		{
			name:             "global true and namespace invalid fails closed with InvalidAllowPurge",
			globalAllowPurge: true,
			nsAnnotations:    map[string]string{trash.AnnotationAllowPurge: "maybe"},
			wantPurged:       false, wantInvalidEvent: true, wantDisabledEvent: true,
		},
		{
			name:             "global true and namespace empty string fails closed with InvalidAllowPurge",
			globalAllowPurge: true,
			nsAnnotations:    map[string]string{trash.AnnotationAllowPurge: ""},
			wantPurged:       false, wantInvalidEvent: true, wantDisabledEvent: true,
		},
		{
			name:             "global true and namespace true allows purge",
			globalAllowPurge: true,
			nsAnnotations:    map[string]string{trash.AnnotationAllowPurge: "true"},
			wantPurged:       true,
		},
		{
			name:             "global false cannot be relaxed by namespace true",
			globalAllowPurge: false,
			nsAnnotations:    map[string]string{trash.AnnotationAllowPurge: "true"},
			wantPurged:       false, wantDisabledEvent: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:        "ns-purge",
				UID:         "uid-ns-purge",
				Annotations: tc.nsAnnotations,
			}}
			tvName := trash.TrashedVolumeName("data", "claim-p")
			pv := newTrashedPV("pv-p", "ns-purge", "uid-ns-purge", "data", "claim-p", tvName, "tv-uid-p")
			pv.Annotations[trash.AnnotationTrashedAt] = now.Add(-time.Hour).Format(time.RFC3339)
			pv.Annotations[trash.AnnotationExpireAt] = now.Add(24 * time.Hour).Format(time.RFC3339)
			tv := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-purge", UID: "tv-uid-p", Generation: 2},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "data",
					VolumeName:       "pv-p",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(now.Add(-time.Hour)),
					ExpireAt:         metav1.NewTime(now.Add(24 * time.Hour)),
					Purge:            true,
				},
			}

			c := newSecurityClient(t, ns, pv, tv)
			rec := events.NewFakeRecorder(10)
			r := &TrashReconciler{
				Client:     c,
				AllowPurge: tc.globalAllowPurge,
				Recorder:   rec,
				Now:        func() time.Time { return now },
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-p"}}); err != nil {
				t.Fatal(err)
			}

			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-p"}, gotPV); err != nil {
				t.Fatal(err)
			}
			evs := drainEvents(rec)
			if tc.wantPurged {
				if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
					t.Fatalf("expected PV purged to Delete, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
				}
				return
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				t.Fatalf("expected PV retained, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
			}
			gotTV := &voltrashv1alpha1.TrashedVolume{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-purge", Name: tvName}, gotTV); err != nil {
				t.Fatal(err)
			}
			if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
				t.Fatalf("TV phase = %q, want PurgeDisabled", gotTV.Status.Phase)
			}
			if tc.wantInvalidEvent && !hasEvent(evs, eventReasonInvalidAllowPurge) {
				t.Fatalf("expected InvalidAllowPurge event, got %v", evs)
			}
			if tc.wantDisabledEvent && !hasEvent(evs, eventReasonPurgeDisabled) {
				t.Fatalf("expected PurgeDisabled event, got %v", evs)
			}
		})
	}
}

// TestPurgeDenyByDefaultConfiguration proves the runtime contract behind the
// deny-by-default --allow-purge flag: with the operator configured with the
// default (AllowPurge left at its zero value, i.e. false), a TrashedVolume with
// spec.purge=true must NOT be reclaimed (it enters PurgeDisabled); only an
// explicit AllowPurge: true honors the request.
func TestPurgeDenyByDefaultConfiguration(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)

	cases := []struct {
		name        string
		allowPurge  bool
		wantPurged  bool
		wantDisable bool
	}{
		{name: "default configuration denies purge", allowPurge: false, wantPurged: false, wantDisable: true},
		{name: "explicit enable honors purge", allowPurge: true, wantPurged: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "ns-default",
				UID:  "uid-ns-default",
			}}
			tvName := trash.TrashedVolumeName("data", "claim-d")
			pv := newTrashedPV("pv-d", "ns-default", "uid-ns-default", "data", "claim-d", tvName, "tv-uid-d")
			pv.Annotations[trash.AnnotationTrashedAt] = now.Add(-time.Hour).Format(time.RFC3339)
			pv.Annotations[trash.AnnotationExpireAt] = now.Add(24 * time.Hour).Format(time.RFC3339)
			tv := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-default", UID: "tv-uid-d", Generation: 2},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "data",
					VolumeName:       "pv-d",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(now.Add(-time.Hour)),
					ExpireAt:         metav1.NewTime(now.Add(24 * time.Hour)),
					Purge:            true,
				},
			}

			c := newSecurityClient(t, ns, pv, tv)
			rec := events.NewFakeRecorder(10)
			r := &TrashReconciler{
				Client:     c,
				AllowPurge: tc.allowPurge,
				Recorder:   rec,
				Now:        func() time.Time { return now },
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-d"}}); err != nil {
				t.Fatal(err)
			}

			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-d"}, gotPV); err != nil {
				t.Fatal(err)
			}
			evs := drainEvents(rec)
			if tc.wantPurged {
				if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
					t.Fatalf("expected PV purged to Delete, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
				}
				return
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				t.Fatalf("expected PV retained under default config, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
			}
			gotTV := &voltrashv1alpha1.TrashedVolume{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-default", Name: tvName}, gotTV); err != nil {
				t.Fatal(err)
			}
			if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
				t.Fatalf("TV phase = %q, want PurgeDisabled", gotTV.Status.Phase)
			}
			if tc.wantDisable && !hasEvent(evs, eventReasonPurgeDisabled) {
				t.Fatalf("expected PurgeDisabled event, got %v", evs)
			}
		})
	}
}

func TestPerNamespaceQuotaSkipAndAnnotations(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	// Namespace sets tighter volume limit (1) and invalid byte limit (falls back to global 20Gi).
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "ns-q",
		UID:  "uid-ns-q",
		Annotations: map[string]string{
			trash.AnnotationMaxTrashedVolumes: "1",
			trash.AnnotationMaxTrashedBytes:   "not-a-qty",
		},
	}}
	existingPV := newTrashedPV("pv-existing", "ns-q", "uid-ns-q", "c-old", "uid-old", "c-old-11111111", "tv-old")
	incomingPV := newReleasedManagedPV("pv-incoming", "ns-q", "uid-ns-q", "c-new", "standard", "1Gi")

	c := newSecurityClient(t, ns, existingPV, incomingPV)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:                        c,
		DefaultRetention:              24 * time.Hour,
		MaxTrashedVolumesPerNamespace: 5, // tighter NS annotation 1 wins
		MaxTrashedBytesPerNamespace:   20 * 1024 * 1024 * 1024,
		QuotaExceededPolicy:           trash.QuotaPolicySkip,
		Recorder:                      rec,
		Now:                           func() time.Time { return now },
	}

	beforeExceeded := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultExceeded))
	beforeInvalid := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultInvalid))

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-incoming"}}); err != nil {
		t.Fatal(err)
	}

	// Incoming PV must be reclaimed immediately to Delete; existing trashed PV untouched.
	gotIn := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-incoming"}, gotIn); err != nil {
		t.Fatal(err)
	}
	if gotIn.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsManaged(gotIn.Labels) || trash.IsTrashed(gotIn.Labels) {
		t.Fatalf("incoming PV should be reclaimed on skip quota, got policy=%s labels=%v", gotIn.Spec.PersistentVolumeReclaimPolicy, gotIn.Labels)
	}
	gotOld := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-existing"}, gotOld); err != nil {
		t.Fatal(err)
	}
	if !trash.IsTrashed(gotOld.Labels) || gotOld.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("existing trashed PV must remain untouched on skip policy")
	}

	if got := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultExceeded)); got != beforeExceeded+1 {
		t.Fatalf("quota exceeded metric = %v, want %v", got, beforeExceeded+1)
	}
	if got := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultInvalid)); got != beforeInvalid+1 {
		t.Fatalf("quota invalid metric = %v, want %v", got, beforeInvalid+1)
	}
	evs := drainEvents(rec)
	if !hasEvent(evs, eventReasonInvalidQuota) || !hasEvent(evs, eventReasonTrashQuotaExceeded) {
		t.Fatalf("expected InvalidQuota and TrashQuotaExceeded events, got %v", evs)
	}
}

func TestPerNamespaceQuotaEvictOldestSkipsRestoringAndHandlesFallback(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-evict", UID: "uid-ns-evict"}}

	// PV1 expires earliest (+1h) BUT its TrashedVolume has restore=true -> MUST NOT be evicted!
	tv1Name := trash.TrashedVolumeName("c1", "uid-c1")
	pv1 := newTrashedPV("pv-1-restoring", "ns-evict", "uid-ns-evict", "c1", "uid-c1", tv1Name, "tv-uid-1")
	pv1.Annotations[trash.AnnotationExpireAt] = now.Add(1 * time.Hour).Format(time.RFC3339)
	pv1.Annotations[trash.AnnotationTrashedAt] = now.Add(-5 * time.Hour).Format(time.RFC3339)
	tv1 := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tv1Name, Namespace: "ns-evict", UID: "tv-uid-1"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName: "c1", VolumeName: "pv-1-restoring", Capacity: resource.MustParse("10Gi"),
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:   metav1.NewTime(now.Add(-5 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(1 * time.Hour)),
			Restore: true,
		},
	}

	// PV2 and PV3 have identical expireAt (+2h); PV2 has earlier trashedAt -> PV2 evicted first!
	tv2Name := trash.TrashedVolumeName("c2", "uid-c2")
	pv2 := newTrashedPV("pv-2-oldest", "ns-evict", "uid-ns-evict", "c2", "uid-c2", tv2Name, "tv-uid-2")
	pv2.Annotations[trash.AnnotationExpireAt] = now.Add(2 * time.Hour).Format(time.RFC3339)
	pv2.Annotations[trash.AnnotationTrashedAt] = now.Add(-4 * time.Hour).Format(time.RFC3339)
	tv2 := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tv2Name, Namespace: "ns-evict", UID: "tv-uid-2"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName: "c2", VolumeName: "pv-2-oldest", Capacity: resource.MustParse("10Gi"),
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:   metav1.NewTime(now.Add(-4 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(2 * time.Hour)),
		},
	}

	tv3Name := trash.TrashedVolumeName("c3", "uid-c3")
	pv3 := newTrashedPV("pv-3-newer", "ns-evict", "uid-ns-evict", "c3", "uid-c3", tv3Name, "tv-uid-3")
	pv3.Annotations[trash.AnnotationExpireAt] = now.Add(2 * time.Hour).Format(time.RFC3339)
	pv3.Annotations[trash.AnnotationTrashedAt] = now.Add(-2 * time.Hour).Format(time.RFC3339)
	tv3 := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tv3Name, Namespace: "ns-evict", UID: "tv-uid-3"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName: "c3", VolumeName: "pv-3-newer", Capacity: resource.MustParse("10Gi"),
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:   metav1.NewTime(now.Add(-2 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(2 * time.Hour)),
		},
	}

	pvNew := newReleasedManagedPV("pv-4-new", "ns-evict", "uid-ns-evict", "c4", "standard", "10Gi")

	c := newSecurityClient(t, ns, pv1, tv1, pv2, tv2, pv3, tv3, pvNew)
	rec := events.NewFakeRecorder(20)
	r := &TrashReconciler{
		Client:                        c,
		DefaultRetention:              24 * time.Hour,
		MaxTrashedVolumesPerNamespace: 3,
		QuotaExceededPolicy:           trash.QuotaPolicyEvictOldest,
		Recorder:                      rec,
		Now:                           func() time.Time { return now },
	}

	beforeEvicted := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultEvicted))
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-4-new"}}); err != nil {
		t.Fatal(err)
	}

	// PV2 evicted (Delete + TV deleted); PV1 (restoring) & PV3 remain; PV4 entered trash!
	got := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-2-oldest"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsTrashed(got.Labels) {
		t.Fatalf("pv-2-oldest should be evicted, got policy=%s labels=%v", got.Spec.PersistentVolumeReclaimPolicy, got.Labels)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-evict", Name: tv2Name}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
		t.Fatalf("evicted tv2 should be deleted, got err=%v", err)
	}
	for _, kept := range []string{"pv-1-restoring", "pv-3-newer", "pv-4-new"} {
		if err := c.Get(ctx, types.NamespacedName{Name: kept}, got); err != nil {
			t.Fatal(err)
		}
		if !trash.IsTrashed(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			t.Fatalf("%s should remain trashed/Retain, got policy=%s labels=%v", kept, got.Spec.PersistentVolumeReclaimPolicy, got.Labels)
		}
	}
	if gotVal := testutil.ToFloat64(metrics.OperationsTotal.WithLabelValues(metrics.OpQuota, metrics.ResultEvicted)); gotVal != beforeEvicted+1 {
		t.Fatalf("quota evicted metric = %v, want %v", gotVal, beforeEvicted+1)
	}
	evs := drainEvents(rec)
	if !hasEvent(evs, eventReasonTrashQuotaEvicted) {
		t.Fatalf("expected TrashQuotaEvicted event, got %v", evs)
	}

	// Oversized incoming PV (50Gi > 20Gi byte limit) must NOT evict existing PVs; falls back to skip!
	pvHuge := newReleasedManagedPV("pv-huge", "ns-evict", "uid-ns-evict", "c-huge", "standard", "50Gi")
	if err := c.Create(ctx, pvHuge); err != nil {
		t.Fatal(err)
	}
	r.MaxTrashedVolumesPerNamespace = 10
	r.MaxTrashedBytesPerNamespace = 20 * 1024 * 1024 * 1024
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-huge"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-huge"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsTrashed(got.Labels) {
		t.Fatalf("oversized pv-huge should fall back to skip/Delete, got policy=%s labels=%v", got.Spec.PersistentVolumeReclaimPolicy, got.Labels)
	}
	// Existing pv-3-newer must NOT have been evicted!
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-3-newer"}, got); err != nil {
		t.Fatal(err)
	}
	if !trash.IsTrashed(got.Labels) {
		t.Fatal("existing pv-3-newer should not be evicted when incoming PV cannot fit")
	}
}

func TestPauseExpirySkipsAutoReclaimButAllowsPurgeAndUnpauseClearsCondition(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-pause", UID: "uid-ns-pause"}}
	tvName := trash.TrashedVolumeName("data", "claim-pause")
	pv := newTrashedPV("pv-pause", "ns-pause", "uid-ns-pause", "data", "claim-pause", tvName, "tv-uid-pause")
	// Already past expiry!
	pv.Annotations[trash.AnnotationTrashedAt] = now.Add(-48 * time.Hour).Format(time.RFC3339)
	pv.Annotations[trash.AnnotationExpireAt] = now.Add(-1 * time.Hour).Format(time.RFC3339)
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-pause", UID: "tv-uid-pause", Generation: 1},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName: "data", VolumeName: "pv-pause", Capacity: resource.MustParse("10Gi"),
			StorageClassName: "standard", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt: metav1.NewTime(now.Add(-48 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(-1 * time.Hour)),
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	r := &TrashReconciler{
		Client:                c,
		AllowPurge:            true,
		PauseExpiry:           true,
		ExpiringSoonThreshold: 24 * time.Hour,
		Recorder:              events.NewFakeRecorder(10),
		Now:                   func() time.Time { return now },
	}

	// While paused: overdue PV is NOT reclaimed, Phase stays Trashed, ExpiryPaused=True condition set.
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pause"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected zero RequeueAfter while paused, got %v", res.RequeueAfter)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-pause"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !trash.IsTrashed(gotPV.Labels) {
		t.Fatalf("paused overdue PV must remain Retain/trashed, got policy=%s labels=%v", gotPV.Spec.PersistentVolumeReclaimPolicy, gotPV.Labels)
	}
	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-pause", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed {
		t.Fatalf("TV phase = %q, want Trashed", gotTV.Status.Phase)
	}
	pausedCond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused)
	if pausedCond == nil || pausedCond.Status != metav1.ConditionTrue || pausedCond.Reason != eventReasonExpiryPaused {
		t.Fatalf("expected ExpiryPaused=True condition, got %+v", pausedCond)
	}

	// Unpausing with future expire removes ExpiryPaused condition.
	r.PauseExpiry = false
	gotPV.Annotations[trash.AnnotationExpireAt] = now.Add(48 * time.Hour).Format(time.RFC3339)
	if err := c.Update(ctx, gotPV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pause"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-pause", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused); cond != nil {
		t.Fatalf("ExpiryPaused condition should be removed when unpaused, got %+v", cond)
	}

	// Re-pause and verify explicit spec.purge=true STILL reclaims immediately!
	r.PauseExpiry = true
	gotTV.Spec.Purge = true
	gotTV.Generation = 2
	if err := c.Update(ctx, gotTV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pause"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-pause"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("explicit purge must still reclaim while PauseExpiry=true, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}
}

func TestExpiringSoonConditionRequeueAndOncePerExpirationEvent(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	expire := now.Add(48 * time.Hour)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-soon", UID: "uid-ns-soon"}}
	tvName := trash.TrashedVolumeName("data", "claim-soon")
	pv := newTrashedPV("pv-soon", "ns-soon", "uid-ns-soon", "data", "claim-soon", tvName, "tv-uid-soon")
	pv.Annotations[trash.AnnotationTrashedAt] = now.Format(time.RFC3339)
	pv.Annotations[trash.AnnotationExpireAt] = expire.Format(time.RFC3339)
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-soon", UID: "tv-uid-soon", Generation: 1},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName: "data", VolumeName: "pv-soon", Capacity: resource.MustParse("10Gi"),
			StorageClassName: "standard", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt: metav1.NewTime(now), ExpireAt: metav1.NewTime(expire),
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:                c,
		DefaultRetention:      48 * time.Hour,
		MaxRetention:          168 * time.Hour,
		ExpiringSoonThreshold: 24 * time.Hour,
		Recorder:              rec,
		Now:                   func() time.Time { return now },
	}

	// 1. Outside window (48h left > 24h threshold): no ExpiringSoon condition, RequeueAfter capped at 24h.
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-soon"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 24*time.Hour {
		t.Fatalf("RequeueAfter = %v, want 24h", res.RequeueAfter)
	}
	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-soon", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon); cond != nil {
		t.Fatalf("expected no ExpiringSoon condition outside window, got %+v", cond)
	}
	if evs := drainEvents(rec); hasEvent(evs, eventReasonExpiringSoon) {
		t.Fatalf("unexpected ExpiringSoon event outside window: %v", evs)
	}

	// 2. Advance into window (12h left <= 24h threshold): condition set + Warning Event emitted once.
	now = expire.Add(-12 * time.Hour)
	res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-soon"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 12*time.Hour {
		t.Fatalf("RequeueAfter inside window = %v, want 12h", res.RequeueAfter)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-soon", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon)
	if cond == nil || cond.Status != metav1.ConditionTrue || !strings.Contains(cond.Message, expire.Format(time.RFC3339)) {
		t.Fatalf("expected ExpiringSoon=True citing expireAt, got %+v", cond)
	}
	if evs := drainEvents(rec); !hasEvent(evs, eventReasonExpiringSoon) {
		t.Fatalf("expected ExpiringSoon event, got %v", evs)
	}

	// 3. Second reconcile for same expiration timestamp must NOT emit duplicate ExpiringSoon event.
	now = expire.Add(-6 * time.Hour)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-soon"}}); err != nil {
		t.Fatal(err)
	}
	if evs := drainEvents(rec); hasEvent(evs, eventReasonExpiringSoon) {
		t.Fatalf("duplicate ExpiringSoon event emitted for same expiration timestamp: %v", evs)
	}

	// 4. Extending past threshold clears ExpiringSoon condition; re-entering later emits again for new expireAt.
	newExpire := metav1.NewTime(expire.Add(72 * time.Hour))
	gotTV.Spec.ExtendUntil = &newExpire
	gotTV.Generation = 2
	if err := c.Update(ctx, gotTV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-soon"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-soon", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon); cond != nil {
		t.Fatalf("expected ExpiringSoon cleared after extend, got %+v", cond)
	}
	drainEvents(rec)

	now = newExpire.Add(-2 * time.Hour)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-soon"}}); err != nil {
		t.Fatal(err)
	}
	if evs := drainEvents(rec); !hasEvent(evs, eventReasonExpiringSoon) {
		t.Fatalf("expected ExpiringSoon event for new expiration timestamp, got %v", evs)
	}
}

func TestRestoreMetadataDefenseInDepthAndSearchableLabels(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	// Searchable labels attached when valid; >63-char claim name omitted cleanly.
	pvShort := newReleasedManagedPV("pv-short", "ns-a", "uid-a", "my-claim", "fast-ssd", "5Gi")
	tvShort := buildTrashedVolume(pvShort, "my-claim-12345678", now, now.Add(24*time.Hour))
	if tvShort.Labels[trash.LabelStorageClass] != "fast-ssd" ||
		tvShort.Labels[trash.LabelClaim] != "my-claim" ||
		tvShort.Labels[trash.LabelVolume] != "pv-short" {
		t.Fatalf("unexpected searchable labels: %v", tvShort.Labels)
	}

	longClaim := strings.Repeat("a", 70)
	pvLong := newReleasedManagedPV("pv-long", "ns-a", "uid-a", longClaim, "fast-ssd", "5Gi")
	tvLong := buildTrashedVolume(pvLong, "tv-long", now, now.Add(24*time.Hour))
	if _, exists := tvLong.Labels[trash.LabelClaim]; exists {
		t.Fatalf("invalid >63-char claim label should be omitted, got %v", tvLong.Labels)
	}
	if tvLong.Labels[trash.LabelStorageClass] != "fast-ssd" || tvLong.Labels[trash.LabelVolume] != "pv-long" {
		t.Fatalf("valid labels should still be attached, got %v", tvLong.Labels)
	}

	// buildRestoredPVC copies allowed labels/annotations, drops all reserved prefixes, and forces restored-from.
	tvWithMeta := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "my-claim-12345678", Namespace: "ns-a"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:  "my-claim",
			VolumeName: "pv-short",
			RestoreLabels: map[string]string{
				"app.kubernetes.io/name":       "postgres",
				"team":                         "payments",
				"voltrash.scclabs.dev/trash":   "skip",
				"kubernetes.io/metadata.name":  "spoof",
				"k8s.io/evil":                  "1",
				"pv.kubernetes.io/bind":        "1",
				"volume.kubernetes.io/prov":    "1",
				"volume.beta.kubernetes.io/sc": "1",
			},
			RestoreAnnotations: map[string]string{
				"backup.example.com/policy":             "daily",
				"voltrash.scclabs.dev/restored-from":    "spoofed-tv",
				"pv.kubernetes.io/bind-completed":       "yes",
				"volume.kubernetes.io/selected-node":    "node-1",
				"volume.beta.kubernetes.io/storage-cls": "gold",
			},
		},
	}
	pvc := buildRestoredPVC(pvShort, tvWithMeta, "restored-claim")
	if pvc.Labels["app.kubernetes.io/name"] != "postgres" || pvc.Labels["team"] != "payments" || len(pvc.Labels) != 2 {
		t.Fatalf("unexpected restored PVC labels: %v", pvc.Labels)
	}
	if pvc.Annotations["backup.example.com/policy"] != "daily" ||
		pvc.Annotations[trash.AnnotationRestoredFrom] != "my-claim-12345678" ||
		len(pvc.Annotations) != 2 {
		t.Fatalf("unexpected restored PVC annotations: %v", pvc.Annotations)
	}

	// isAuthenticView rejects pre-created TVs containing restoreLabels, restoreAnnotations,
	// finalizers, or forged expireAt/trashedAt timestamps.
	preTV := buildTrashedVolume(pvShort, "my-claim-12345678", now, now.Add(24*time.Hour))
	preTV.Spec.RestoreLabels = map[string]string{"team": "spoof"}
	if isAuthenticView(preTV, pvShort, now, now.Add(24*time.Hour)) {
		t.Fatal("isAuthenticView must reject pre-created TV with restoreLabels")
	}
	preTV.Spec.RestoreLabels = nil
	preTV.Spec.RestoreAnnotations = map[string]string{"note": "spoof"}
	if isAuthenticView(preTV, pvShort, now, now.Add(24*time.Hour)) {
		t.Fatal("isAuthenticView must reject pre-created TV with restoreAnnotations")
	}
	preTV.Spec.RestoreAnnotations = nil
	preTV.Finalizers = []string{"attacker.example.com/hold"}
	if isAuthenticView(preTV, pvShort, now, now.Add(24*time.Hour)) {
		t.Fatal("isAuthenticView must reject pre-created TV with finalizers")
	}
	preTV.Finalizers = nil
	preTV.Spec.ExpireAt = metav1.NewTime(now.Add(10 * 24 * time.Hour))
	if isAuthenticView(preTV, pvShort, now, now.Add(24*time.Hour)) {
		t.Fatal("isAuthenticView must reject pre-created TV with forged expireAt")
	}
	preTV.Spec.ExpireAt = metav1.NewTime(now.Add(24 * time.Hour))
	if !isAuthenticView(preTV, pvShort, now, now.Add(24*time.Hour)) {
		t.Fatal("isAuthenticView must accept matching authentic view")
	}
}

// staleTVClient simulates controller-runtime informer cache lag where cached
// Get hides a specific TrashedVolume while APIReader and writes hit the live store.
type staleTVClient struct {
	client.Client
	hiddenTV types.NamespacedName
}

func (c *staleTVClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*voltrashv1alpha1.TrashedVolume); ok && key == c.hiddenTV {
		return apierrors.NewNotFound(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: "trashedvolumes"}, key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestPerNamespaceQuotaEvictOldestAPIReaderCacheLagGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	t.Run("skips evicting PV whose live TrashedVolume has restore=true despite stale cache", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-lag", UID: "uid-ns-lag"}}

		tv1Name := trash.TrashedVolumeName("c1", "uid-c1")
		pv1 := newTrashedPV("pv-1-lag-restore", "ns-lag", "uid-ns-lag", "c1", "uid-c1", tv1Name, "tv-uid-1")
		pv1.Annotations[trash.AnnotationExpireAt] = now.Add(1 * time.Hour).Format(time.RFC3339)
		tv1 := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: tv1Name, Namespace: "ns-lag", UID: "tv-uid-1"},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName: "c1", VolumeName: "pv-1-lag-restore", Capacity: resource.MustParse("10Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   metav1.NewTime(now.Add(-2 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(1 * time.Hour)),
				Restore: true,
			},
		}

		tv2Name := trash.TrashedVolumeName("c2", "uid-c2")
		pv2 := newTrashedPV("pv-2-evictable", "ns-lag", "uid-ns-lag", "c2", "uid-c2", tv2Name, "tv-uid-2")
		pv2.Annotations[trash.AnnotationExpireAt] = now.Add(2 * time.Hour).Format(time.RFC3339)
		tv2 := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: tv2Name, Namespace: "ns-lag", UID: "tv-uid-2"},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName: "c2", VolumeName: "pv-2-evictable", Capacity: resource.MustParse("10Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   metav1.NewTime(now.Add(-1 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(2 * time.Hour)),
			},
		}

		pvNew := newReleasedManagedPV("pv-3-new", "ns-lag", "uid-ns-lag", "c3", "standard", "10Gi")

		liveClient := newSecurityClient(t, ns, pv1, tv1, pv2, tv2, pvNew)
		cachedClient := &staleTVClient{
			Client:   liveClient,
			hiddenTV: types.NamespacedName{Namespace: "ns-lag", Name: tv1Name},
		}
		r := &TrashReconciler{
			Client:                        cachedClient,
			APIReader:                     liveClient,
			DefaultRetention:              24 * time.Hour,
			MaxTrashedVolumesPerNamespace: 2,
			QuotaExceededPolicy:           trash.QuotaPolicyEvictOldest,
			Recorder:                      events.NewFakeRecorder(10),
			Now:                           func() time.Time { return now },
		}

		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-3-new"}}); err != nil {
			t.Fatal(err)
		}

		// pv-1-lag-restore must be preserved because APIReader found live restore=true.
		gotPV1 := &corev1.PersistentVolume{}
		if err := liveClient.Get(ctx, types.NamespacedName{Name: "pv-1-lag-restore"}, gotPV1); err != nil {
			t.Fatal(err)
		}
		if !trash.IsTrashed(gotPV1.Labels) || gotPV1.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			t.Fatalf("pv-1-lag-restore was evicted despite live restore=true: policy=%s labels=%v", gotPV1.Spec.PersistentVolumeReclaimPolicy, gotPV1.Labels)
		}

		// pv-2-evictable should be evicted instead, and pv-3-new enters trash.
		gotPV2 := &corev1.PersistentVolume{}
		if err := liveClient.Get(ctx, types.NamespacedName{Name: "pv-2-evictable"}, gotPV2); err != nil {
			t.Fatal(err)
		}
		if gotPV2.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("pv-2-evictable should be evicted, got policy=%s", gotPV2.Spec.PersistentVolumeReclaimPolicy)
		}
		gotPV3 := &corev1.PersistentVolume{}
		if err := liveClient.Get(ctx, types.NamespacedName{Name: "pv-3-new"}, gotPV3); err != nil {
			t.Fatal(err)
		}
		if !trash.IsTrashed(gotPV3.Labels) {
			t.Fatal("pv-3-new should enter trash after evicting pv-2-evictable")
		}
	})

	t.Run("deletes live non-restoring TrashedVolume discovered via APIReader instead of orphaning it", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-lag2", UID: "uid-ns-lag2"}}

		tv1Name := trash.TrashedVolumeName("c1", "uid-c1")
		pv1 := newTrashedPV("pv-1-lag-evict", "ns-lag2", "uid-ns-lag2", "c1", "uid-c1", tv1Name, "tv-uid-1")
		pv1.Annotations[trash.AnnotationExpireAt] = now.Add(1 * time.Hour).Format(time.RFC3339)
		tv1 := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: tv1Name, Namespace: "ns-lag2", UID: "tv-uid-1"},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName: "c1", VolumeName: "pv-1-lag-evict", Capacity: resource.MustParse("10Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   metav1.NewTime(now.Add(-2 * time.Hour)), ExpireAt: metav1.NewTime(now.Add(1 * time.Hour)),
			},
		}
		pvNew := newReleasedManagedPV("pv-2-new", "ns-lag2", "uid-ns-lag2", "c2", "standard", "10Gi")

		liveClient := newSecurityClient(t, ns, pv1, tv1, pvNew)
		cachedClient := &staleTVClient{
			Client:   liveClient,
			hiddenTV: types.NamespacedName{Namespace: "ns-lag2", Name: tv1Name},
		}
		r := &TrashReconciler{
			Client:                        cachedClient,
			APIReader:                     liveClient,
			DefaultRetention:              24 * time.Hour,
			MaxTrashedVolumesPerNamespace: 1,
			QuotaExceededPolicy:           trash.QuotaPolicyEvictOldest,
			Recorder:                      events.NewFakeRecorder(10),
			Now:                           func() time.Time { return now },
		}

		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-2-new"}}); err != nil {
			t.Fatal(err)
		}

		// Live tv1 must be deleted alongside evicting pv-1-lag-evict.
		if err := liveClient.Get(ctx, types.NamespacedName{Namespace: "ns-lag2", Name: tv1Name}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
			t.Fatalf("live tv1 should have been deleted on eviction, got err=%v", err)
		}
		gotPV1 := &corev1.PersistentVolume{}
		if err := liveClient.Get(ctx, types.NamespacedName{Name: "pv-1-lag-evict"}, gotPV1); err != nil {
			t.Fatal(err)
		}
		if gotPV1.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("pv-1-lag-evict should be evicted to Delete, got %s", gotPV1.Spec.PersistentVolumeReclaimPolicy)
		}
	})
}

// TestEffectiveMaxRetentionNeverUnbounded guards against the fail-open sentinel
// where MaxRetention == 0 previously disabled the retention cap entirely. A
// zero-value reconciler (both MaxRetention and DefaultRetention unset) must
// still enforce trash.DefaultMaxRetention so tenants cannot extend retention
// without bound via spec.extendUntil or Namespace/StorageClass annotations.
func TestEffectiveMaxRetentionNeverUnbounded(t *testing.T) {
	if got := (&TrashReconciler{}).effectiveMaxRetention(); got < trash.DefaultMaxRetention {
		t.Fatalf("zero-value reconciler => %v, want >= trash.DefaultMaxRetention (%v)", got, trash.DefaultMaxRetention)
	}
	if got := (&TrashReconciler{}).effectiveMaxRetention(); got <= 0 {
		t.Fatalf("zero-value reconciler => %v, want a positive cap (0 no longer means unbounded)", got)
	}
	if got := (&TrashReconciler{DefaultRetention: 40 * 24 * time.Hour}).effectiveMaxRetention(); got != 40*24*time.Hour {
		t.Fatalf("DefaultRetention=40d, MaxRetention=0 => %v, want 40d (default must never be capped below itself)", got)
	}
	if got := (&TrashReconciler{MaxRetention: 72 * time.Hour}).effectiveMaxRetention(); got != trash.DefaultRetention {
		t.Fatalf("DefaultRetention=0, MaxRetention=72h => %v, want DefaultRetention (%v)", got, trash.DefaultRetention)
	}
	if got := (&TrashReconciler{MaxRetention: 720 * time.Hour}).effectiveMaxRetention(); got != 720*time.Hour {
		t.Fatalf("DefaultRetention=0, MaxRetention=720h => %v, want 720h", got)
	}
	if got := (&TrashReconciler{DefaultRetention: 24 * time.Hour, MaxRetention: 72 * time.Hour}).effectiveMaxRetention(); got != 72*time.Hour {
		t.Fatalf("DefaultRetention=24h, MaxRetention=72h => %v, want 72h", got)
	}
}

// TestReconcileExtendAlwaysCapped verifies that the retention cap is enforced
// against spec.extendUntil in every configuration, including a zero-value
// reconciler (MaxRetention unset falls back to trash.DefaultMaxRetention) and
// absurdly large extension requests (100 years). The backing PV's expire-at must
// never be pushed past trashedAt + effectiveMax.
func TestReconcileExtendAlwaysCapped(t *testing.T) {
	trashedAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	storedExpire := trashedAt.Add(24 * time.Hour)
	const hundredYears = 100 * 365 * 24 * time.Hour

	cases := []struct {
		name             string
		maxRetention     time.Duration
		defaultRetention time.Duration
	}{
		{name: "zero-value reconciler falls back to DefaultMaxRetention", maxRetention: 0, defaultRetention: 0},
		{name: "explicit cap rejects 100-year extension", maxRetention: 720 * time.Hour, defaultRetention: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-capped", UID: "uid-capped"}}
			tvName := trash.TrashedVolumeName("data", "claim-capped")
			pv := newTrashedPV("pv-capped", "ns-capped", "uid-capped", "data", "claim-capped", tvName, "tv-uid-capped")
			pv.Annotations[trash.AnnotationTrashedAt] = trashedAt.Format(time.RFC3339)
			pv.Annotations[trash.AnnotationExpireAt] = storedExpire.Format(time.RFC3339)

			requested := metav1.NewTime(trashedAt.Add(hundredYears))
			tv := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-capped", UID: "tv-uid-capped", Generation: 2},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "data",
					VolumeName:       "pv-capped",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(trashedAt),
					ExpireAt:         metav1.NewTime(storedExpire),
					ExtendUntil:      &requested,
				},
			}

			c := newSecurityClient(t, ns, pv, tv)
			r := &TrashReconciler{
				Client:           c,
				MaxRetention:     tc.maxRetention,
				DefaultRetention: tc.defaultRetention,
				Recorder:         events.NewFakeRecorder(10),
				Now:              func() time.Time { return trashedAt.Add(time.Hour) },
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-capped"}}); err != nil {
				t.Fatal(err)
			}

			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-capped"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(storedExpire) {
				t.Fatalf("PV expire-at = %v, want unchanged %v (100-year extension must be rejected)", exp, storedExpire)
			}

			gotTV := &voltrashv1alpha1.TrashedVolume{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-capped", Name: tvName}, gotTV); err != nil {
				t.Fatal(err)
			}
			cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != eventReasonExtendRejected {
				t.Fatalf("expected ExtendRejected condition, got %+v", cond)
			}
		})
	}
}

type staleNamespaceAndSkipPVCClient struct {
	client.Client
	hideNS      string
	filterPVCSk bool
}

func (c *staleNamespaceAndSkipPVCClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.hideNS != "" && key.Namespace == "" && key.Name == c.hideNS {
		switch obj.(type) {
		case *corev1.Namespace, *metav1.PartialObjectMetadata:
			return apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, key.Name)
		}
	}
	if c.filterPVCSk {
		if _, ok := obj.(*corev1.PersistentVolumeClaim); ok {
			live := &corev1.PersistentVolumeClaim{}
			if err := c.Client.Get(ctx, key, live, opts...); err != nil {
				return err
			}
			if !trash.IsSkipped(live.Labels) {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, key.Name)
			}
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestProtectReconcilerNamespaceLagAndSkipRaces(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-fast", UID: "uid-ns-fast"}}

	t.Run("protects PV when Namespace informer lags behind PV informer", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "c-fast", Namespace: "ns-fast", UID: "uid-c-fast"},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-fast"},
		}
		pv := newBoundPV("pv-fast", "ns-fast", "c-fast", "standard", false)
		live := newSecurityClient(t, ns, pvc, pv)
		cached := &staleNamespaceAndSkipPVCClient{Client: live, hideNS: "ns-fast", filterPVCSk: true}

		r := &ProtectReconciler{Client: cached, APIReader: live}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-fast"}}); err != nil {
			t.Fatal(err)
		}
		got := &corev1.PersistentVolume{}
		if err := live.Get(ctx, types.NamespacedName{Name: "pv-fast"}, got); err != nil {
			t.Fatal(err)
		}
		if !trash.IsManaged(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			t.Fatalf("expected pv-fast protected via APIReader fallback, got labels=%v policy=%s", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
		}
	})

	t.Run("unmanages PV on rapid skip-unskip-skip toggle with pendingSkipVerify", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "c-toggle",
				Namespace: "ns-fast",
				UID:       "uid-c-toggle",
				Labels:    map[string]string{trash.LabelTrash: trash.ValueSkip},
			},
			Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-toggle"},
		}
		pv := newBoundPV("pv-toggle", "ns-fast", "c-toggle", "standard", true)
		pv.Spec.ClaimRef.UID = pvc.UID
		live := newSecurityClient(t, ns, pvc, pv)
		cached := &staleNamespaceAndSkipPVCClient{Client: live, filterPVCSk: true}

		r := &ProtectReconciler{Client: cached, APIReader: live}
		r.enqueueSkipVerify("pv-toggle", pendingSkipVerify{
			namespace: "ns-fast",
			claimName: "c-toggle",
			claimUID:  pvc.UID,
		})
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-toggle"}}); err != nil {
			t.Fatal(err)
		}
		got := &corev1.PersistentVolume{}
		if err := live.Get(ctx, types.NamespacedName{Name: "pv-toggle"}, got); err != nil {
			t.Fatal(err)
		}
		if trash.IsManaged(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("expected pv-toggle unmanaged after re-adding trash=skip, got labels=%v policy=%s", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
		}
	})

	t.Run("does not protect PV whose claim was already hard-deleted before first reconcile", func(t *testing.T) {
		pv := newBoundPV("pv-hard-del", "ns-fast", "c-gone", "standard", false)
		live := newSecurityClient(t, ns, pv)
		cached := &staleNamespaceAndSkipPVCClient{Client: live, filterPVCSk: true}

		r := &ProtectReconciler{Client: cached, APIReader: live}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-hard-del"}}); err != nil {
			t.Fatal(err)
		}
		got := &corev1.PersistentVolume{}
		if err := live.Get(ctx, types.NamespacedName{Name: "pv-hard-del"}, got); err != nil {
			t.Fatal(err)
		}
		if trash.IsManaged(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("expected pv-hard-del left unmanaged when claim is already gone, got labels=%v policy=%s", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
		}
	})
}

func TestQuotaTrackerRVOrderingBoundExclusionAndSelfHeal(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	var qt namespaceQuotaTracker

	// Worker intakes pv-1 at RV=10, then reclaims pv-1 at RV=11.
	qt.recordTrashed("pv-1", "ns-q", 1024, "10", now)
	qt.recordRemoved("pv-1", "11", false)

	// Stale buffered informer event at RV=10 must NOT resurrect pv-1.
	stalePV := newTrashedPV("pv-1", "ns-q", "uid-q", "c1", "u1", "tv1", "tvu1")
	stalePV.ResourceVersion = "10"
	qt.observePV(stalePV)
	if cnt, bytes := qt.usageExcluding("ns-q", ""); cnt != 0 || bytes != 0 {
		t.Fatalf("stale RV=10 informer event resurrected reclaimed PV: cnt=%d bytes=%d", cnt, bytes)
	}

	// Informer event at RV=11 (untrashed) clears tombstone cleanly.
	untrashedPV := stalePV.DeepCopy()
	untrashedPV.ResourceVersion = "11"
	untrashedPV.Labels = nil
	qt.observePV(untrashedPV)
	if len(qt.byPV) != 0 {
		t.Fatalf("expected tombstone cleaned up after informer caught up, got %v", qt.byPV)
	}

	// VolumeBound trashed PV (mid-finishRestore) must be excluded from quota tracker and index.
	boundTrashed := newTrashedPV("pv-bound", "ns-q", "uid-q", "c2", "u2", "tv2", "tvu2")
	boundTrashed.Status.Phase = corev1.VolumeBound
	qt.observePV(boundTrashed)
	if cnt, _ := qt.usageExcluding("ns-q", ""); cnt != 0 {
		t.Fatalf("VolumeBound PV should not count against trashed quota, got cnt=%d", cnt)
	}
	if keys := IndexPVByTrashedNamespaceFunc(boundTrashed); len(keys) != 0 {
		t.Fatalf("IndexPVByTrashedNamespaceFunc should exclude VolumeBound PV, got %v", keys)
	}

	// Non-recent phantom entry self-heals instead of reporting in-flight lag forever.
	qt.recordTrashed("pv-phantom", "ns-q", 2048, "20", now.Add(-10*time.Second))
	cnt, bytes, lag := qt.reconcileNamespaceWithIndexed("ns-q", "", map[string]struct{}{}, now)
	if lag || cnt != 0 || bytes != 0 {
		t.Fatalf("expected stale phantom entry pruned (cnt=0 bytes=0 lag=false), got cnt=%d bytes=%d lag=%v", cnt, bytes, lag)
	}
}

func TestPurgeRecoveryUnderPauseExpiryAndFinishRestoreCacheLag(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-p", UID: "uid-ns-p"}}

	t.Run("completes interrupted purge even when PauseExpiry is enabled", func(t *testing.T) {
		pv := newTrashedPV("pv-purging", "ns-p", "uid-ns-p", "c1", "u1", "tv-gone", "tv-uid-1")
		pv.Annotations[trash.AnnotationPurging] = trash.ValueTrue
		pv.Annotations[trash.AnnotationExpireAt] = trash.FormatTime(now)

		c := newSecurityClient(t, ns, pv)
		r := &TrashReconciler{
			Client:      c,
			AllowPurge:  true,
			PauseExpiry: true,
			Now:         func() time.Time { return now },
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-purging"}}); err != nil {
			t.Fatal(err)
		}
		got := &corev1.PersistentVolume{}
		if err := c.Get(ctx, types.NamespacedName{Name: "pv-purging"}, got); err != nil {
			t.Fatal(err)
		}
		if trash.IsManaged(got.Labels) || trash.IsTrashed(got.Labels) || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("expected pv-purging reclaimed despite PauseExpiry=true, got labels=%v policy=%s", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
		}
		if got.Annotations[trash.AnnotationPurging] != "" {
			t.Fatalf("expected purging annotation cleared, got %v", got.Annotations)
		}
	})

	t.Run("finishRestore deletes TrashedVolume via APIReader when TV cache lags", func(t *testing.T) {
		tvName := trash.TrashedVolumeName("c-rest", "u-rest")
		pv := newTrashedPV("pv-rest-bound", "ns-p", "uid-ns-p", "c-rest", "u-rest", tvName, "tv-uid-rest")
		pv.Status.Phase = corev1.VolumeBound
		tv := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-p", UID: "tv-uid-rest"},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName: "c-rest", VolumeName: "pv-rest-bound", Capacity: resource.MustParse("10Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   metav1.NewTime(now.Add(-time.Hour)), ExpireAt: metav1.NewTime(now.Add(time.Hour)),
				Restore: true,
			},
		}
		live := newSecurityClient(t, ns, pv, tv)
		cached := &staleTVClient{Client: live, hiddenTV: types.NamespacedName{Namespace: "ns-p", Name: tvName}}
		r := &TrashReconciler{Client: cached, APIReader: live, Now: func() time.Time { return now }}

		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-rest-bound"}}); err != nil {
			t.Fatal(err)
		}
		if err := live.Get(ctx, types.NamespacedName{Namespace: "ns-p", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected TrashedVolume deleted via APIReader fallback, got err=%v", err)
		}
	})
}

func TestExpireFailsSafeToRetainWhenOriginalPolicyAnnotationMissing(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	// A managed, trashed, Released PV whose original-reclaim-policy annotation was
	// wiped; expire-at is already in the past so Reconcile reaches the expiry
	// reclaim path that restores the recorded policy.
	pv := newTrashedPV("pv-lost-ann", "ns-demo", "uid-demo", "data", "claim-1", "tv-lost-ann", "tv-uid-lost-ann")
	expired := time.Unix(1700000000, 0).UTC()
	pv.Annotations[trash.AnnotationExpireAt] = expired.Add(-time.Hour).Format(time.RFC3339)
	delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "tv-lost-ann", Namespace: "ns-demo", UID: "tv-uid-lost-ann"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-lost-ann",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(expired.Add(-24 * time.Hour)),
			ExpireAt:         metav1.NewTime(expired),
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	rec := events.NewFakeRecorder(30)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		Recorder:         rec,
		Now:              func() time.Time { return expired.Add(time.Hour) },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-lost-ann"}}); err != nil {
		t.Fatal(err)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-lost-ann"}, gotPV); err != nil {
		t.Fatal(err)
	}
	// Fail-safe: restoring Delete here would hand the PV to the CSI for storage
	// destruction after the TrashedVolume (recovery view) is already deleted.
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("expired PV with wiped annotation reclaim policy = %q, want Retain (fail-safe)", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}
	if trash.IsManaged(gotPV.Labels) || trash.IsTrashed(gotPV.Labels) {
		t.Fatalf("expected PV unmanaged after reclaim, got labels=%v", gotPV.Labels)
	}
	if evs := drainEvents(rec); !hasEvent(evs, eventReasonOriginalReclaimPolicyUnknown) {
		t.Fatalf("expected %s Warning Event, got %v", eventReasonOriginalReclaimPolicyUnknown, evs)
	}
}

func TestUnmanageFailsSafeToRetainWhenOriginalPolicyAnnotationMissing(t *testing.T) {
	ctx := context.Background()
	pv := newBoundPV("pv-unmanage-lost", "ns-enabled", "c-um", "fast", true)
	delete(pv.Annotations, trash.AnnotationOriginalReclaimPolicy)

	c := newSecurityClient(t, pv)
	rec := events.NewFakeRecorder(10)
	r := &ProtectReconciler{Client: c, Recorder: rec}
	if err := r.unmanagePV(ctx, pv); err != nil {
		t.Fatal(err)
	}

	got := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-unmanage-lost"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("unmanaged PV with wiped annotation reclaim policy = %q, want Retain (fail-safe)", got.Spec.PersistentVolumeReclaimPolicy)
	}
	if trash.IsManaged(got.Labels) {
		t.Fatalf("expected managed label removed, got %v", got.Labels)
	}
	if evs := drainEvents(rec); !hasEvent(evs, eventReasonOriginalReclaimPolicyUnknown) {
		t.Fatalf("expected %s Warning Event, got %v", eventReasonOriginalReclaimPolicyUnknown, evs)
	}
}
