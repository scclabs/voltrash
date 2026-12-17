package trash

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

func TestLabelHelpers(t *testing.T) {
	if IsManaged(nil) || IsManaged(map[string]string{LabelManaged: "false"}) {
		t.Error("IsManaged returned true unexpectedly")
	}
	if !IsManaged(map[string]string{LabelManaged: ValueTrue}) {
		t.Error("IsManaged returned false for managed=true")
	}

	if IsTrashed(nil) || IsTrashed(map[string]string{LabelTrash: "false"}) || IsTrashed(map[string]string{LabelTrash: ValueSkip}) {
		t.Error("IsTrashed returned true unexpectedly")
	}
	if !IsTrashed(map[string]string{LabelTrash: ValueTrue}) {
		t.Error("IsTrashed returned false for trash=true")
	}

	if IsSkipped(nil) || IsSkipped(map[string]string{LabelTrash: ValueTrue}) {
		t.Error("IsSkipped returned true unexpectedly")
	}
	if !IsSkipped(map[string]string{LabelTrash: ValueSkip}) {
		t.Error("IsSkipped returned false for trash=skip")
	}
}

func TestFormatAndTimeFromAnnotation(t *testing.T) {
	want := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)

	if got := FormatTime(time.Time{}); got != "" {
		t.Errorf("FormatTime(zero) = %q, want empty", got)
	}
	if got := FormatTime(want.Add(750 * time.Millisecond)); got != "2026-11-01T08:00:00Z" {
		t.Errorf("FormatTime() = %q, want 2026-11-01T08:00:00Z", got)
	}

	tests := []struct {
		name        string
		annotations map[string]string
		wantOK      bool
		want        time.Time
	}{
		{"canonical UTC", map[string]string{AnnotationTrashedAt: want.Format(time.RFC3339)}, true, want},
		{"offset RFC3339 fallback", map[string]string{AnnotationTrashedAt: "2026-11-01T16:00:00+08:00"}, true, want},
		{"leap day valid", map[string]string{AnnotationTrashedAt: "2024-02-29T12:00:00Z"}, true, time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC)},
		{"non-leap Feb 29 invalid", map[string]string{AnnotationTrashedAt: "2026-02-29T12:00:00Z"}, false, time.Time{}},
		{"missing", nil, false, time.Time{}},
		{"empty", map[string]string{AnnotationTrashedAt: ""}, false, time.Time{}},
		{"malformed", map[string]string{AnnotationTrashedAt: "not-a-time"}, false, time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := TrashedAtFrom(tt.annotations)
			if ok != tt.wantOK {
				t.Fatalf("TrashedAtFrom() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !got.Equal(tt.want) {
				t.Errorf("TrashedAtFrom() = %v, want %v", got, tt.want)
			}
		})
	}

	if got, ok := ExpireAtFrom(map[string]string{AnnotationExpireAt: FormatTime(want)}); !ok || !got.Equal(want) {
		t.Fatalf("ExpireAtFrom() = (%v, %v), want (%v, true)", got, ok, want)
	}
}

func BenchmarkTimeFromAnnotation(b *testing.B) {
	ann := map[string]string{AnnotationExpireAt: "2026-12-14T13:14:34Z"}
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := ExpireAtFrom(ann); !ok {
			b.Fatal("expected valid timestamp")
		}
	}
}

func TestTrashedVolumeName(t *testing.T) {
	tests := []struct {
		name      string
		claimName string
		claimUID  types.UID
		want      string
	}{
		{
			name:      "normal pvc and uuid",
			claimName: "data-0",
			claimUID:  "8f9e1a2b-3c4d-5e6f-7a8b-9c0d1e2f3a4b",
			want:      "data-0-8f9e1a2b",
		},
		{
			name:      "long pvc name truncated cleanly without trailing hyphen",
			claimName: strings.Repeat("a", 53) + "-extra-long-name",
			claimUID:  "12345678-90ab-cdef-1234-567890abcdef",
			want:      strings.Repeat("a", 53) + "-12345678",
		},
		{
			name:      "long pvc name ending with dot after truncation",
			claimName: strings.Repeat("a", 53) + ".sub.domain",
			claimUID:  "abcdef01-2345",
			want:      strings.Repeat("a", 53) + "-abcdef01",
		},
		{
			name:      "leading hyphen or dot trimmed",
			claimName: "-.data.-",
			claimUID:  "abcdef01",
			want:      "data-abcdef01",
		},
		{
			name:      "empty uid fallback",
			claimName: "data",
			claimUID:  "",
			want:      "data-00000000",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TrashedVolumeName(tt.claimName, tt.claimUID)
			if got != tt.want {
				t.Errorf("TrashedVolumeName(%q, %q) = %q, want %q", tt.claimName, tt.claimUID, got, tt.want)
			}
			if len(got) > maxTrashedVolumeName {
				t.Errorf("len(%q) = %d > %d", got, len(got), maxTrashedVolumeName)
			}
		})
	}
}

func TestOriginalReclaimPolicy(t *testing.T) {
	// Fail-safe: a lost or corrupted annotation is NOT proof the original policy
	// was Delete. Falling back to Delete would let the CSI destroy the backing
	// storage on expiry, so any unrecognized value must fall back to Retain.
	if got := OriginalReclaimPolicy(nil); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("OriginalReclaimPolicy(nil) = %q, want Retain (fail-safe)", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: ""}); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("OriginalReclaimPolicy(empty) = %q, want Retain (fail-safe)", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: "Retain"}); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("OriginalReclaimPolicy(Retain) = %q, want Retain", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: "Delete"}); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("OriginalReclaimPolicy(Delete) = %q, want Delete", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: "InvalidPolicy"}); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("OriginalReclaimPolicy(InvalidPolicy) = %q, want Retain (fail-safe)", got)
	}
}

func TestKnownOriginalReclaimPolicy(t *testing.T) {
	cases := []struct {
		name   string
		ann    map[string]string
		want   corev1.PersistentVolumeReclaimPolicy
		wantOK bool
	}{
		{name: "retain", ann: map[string]string{AnnotationOriginalReclaimPolicy: "Retain"}, want: corev1.PersistentVolumeReclaimRetain, wantOK: true},
		{name: "delete", ann: map[string]string{AnnotationOriginalReclaimPolicy: "Delete"}, want: corev1.PersistentVolumeReclaimDelete, wantOK: true},
		{name: "nil", ann: nil, want: corev1.PersistentVolumeReclaimRetain, wantOK: false},
		{name: "empty", ann: map[string]string{AnnotationOriginalReclaimPolicy: ""}, want: corev1.PersistentVolumeReclaimRetain, wantOK: false},
		{name: "invalid", ann: map[string]string{AnnotationOriginalReclaimPolicy: "Recycle"}, want: corev1.PersistentVolumeReclaimRetain, wantOK: false},
	}
	for _, tc := range cases {
		got, ok := KnownOriginalReclaimPolicy(tc.ann)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("%s: KnownOriginalReclaimPolicy() = (%q, %v), want (%q, %v)", tc.name, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestRestoreTarget(t *testing.T) {
	if got := RestoreTarget("orig", ""); got != "orig" {
		t.Errorf("RestoreTarget(orig, empty) = %q, want orig", got)
	}
	if got := RestoreTarget("orig", "custom"); got != "custom" {
		t.Errorf("RestoreTarget(orig, custom) = %q, want custom", got)
	}
}

func TestPVStorageBytesAndLabelValue(t *testing.T) {
	if got := PVStorageBytes(nil); got != 0 {
		t.Errorf("PVStorageBytes(nil) = %d, want 0", got)
	}
	pv := &corev1.PersistentVolume{
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("10Gi"),
			},
		},
	}
	if got := PVStorageBytes(pv); got != 10*1024*1024*1024 {
		t.Errorf("PVStorageBytes(10Gi) = %d", got)
	}
	if v, ok := LabelValue("fast-ssd"); !ok || v != "fast-ssd" {
		t.Errorf("LabelValue(fast-ssd) = (%q, %v)", v, ok)
	}
	if _, ok := LabelValue(""); ok {
		t.Error("LabelValue('') should be false")
	}
	if _, ok := LabelValue("bad value with spaces"); ok {
		t.Error("LabelValue with spaces should be false")
	}
}

func TestClassifyOrphan(t *testing.T) {
	base := func() OrphanCheckInput {
		return OrphanCheckInput{
			PVName:           "pv-1",
			PVPhase:          corev1.VolumeReleased,
			PVLabels:         map[string]string{LabelManaged: ValueTrue, LabelTrash: ValueTrue},
			PVAnnotations:    map[string]string{AnnotationNamespaceUID: "ns-uid-1", AnnotationTrashedVolumeUID: "tv-uid-1"},
			LiveNamespaceUID: "ns-uid-1",
			NamespaceExists:  true,
			LiveTVUID:        "tv-uid-1",
			TVExists:         true,
			TVVolumeName:     "pv-1",
		}
	}

	if _, ok := ClassifyOrphan(base()); ok {
		t.Fatal("healthy trashed PV should not be orphaned")
	}

	unmanaged := base()
	delete(unmanaged.PVLabels, LabelManaged)
	if _, ok := ClassifyOrphan(unmanaged); ok {
		t.Fatal("unmanaged PV should not be orphaned")
	}

	bound := base()
	bound.PVPhase = corev1.VolumeBound
	if _, ok := ClassifyOrphan(bound); ok {
		t.Fatal("Bound PV should not be orphaned")
	}

	nsMissing := base()
	nsMissing.NamespaceExists = false
	nsMissing.PVAnnotations[AnnotationTrashedVolumeUID] = AbandonedTrashedVolumeUID
	if reason, ok := ClassifyOrphan(nsMissing); !ok || reason != OrphanReasonNamespaceMissing {
		t.Fatalf("nsMissing = (%q, %v), want NamespaceMissing", reason, ok)
	}

	nsRecreated := base()
	nsRecreated.LiveNamespaceUID = "ns-uid-2"
	nsRecreated.PVAnnotations[AnnotationTrashedVolumeUID] = AbandonedTrashedVolumeUID
	if reason, ok := ClassifyOrphan(nsRecreated); !ok || reason != OrphanReasonNamespaceRecreated {
		t.Fatalf("nsRecreated = (%q, %v), want NamespaceRecreated", reason, ok)
	}

	abandoned := base()
	abandoned.PVAnnotations[AnnotationTrashedVolumeUID] = AbandonedTrashedVolumeUID
	if reason, ok := ClassifyOrphan(abandoned); !ok || reason != OrphanReasonViewAbandoned {
		t.Fatalf("abandoned = (%q, %v), want ViewAbandoned", reason, ok)
	}

	emptyTVUID := base()
	emptyTVUID.PVAnnotations[AnnotationTrashedVolumeUID] = ""
	if reason, ok := ClassifyOrphan(emptyTVUID); !ok || reason != OrphanReasonViewMissing {
		t.Fatalf("emptyTVUID = (%q, %v), want ViewMissing", reason, ok)
	}

	tvMissing := base()
	tvMissing.TVExists = false
	if reason, ok := ClassifyOrphan(tvMissing); !ok || reason != OrphanReasonViewMissing {
		t.Fatalf("tvMissing = (%q, %v), want ViewMissing", reason, ok)
	}

	tvMismatch := base()
	tvMismatch.LiveTVUID = "tv-uid-other"
	if reason, ok := ClassifyOrphan(tvMismatch); !ok || reason != OrphanReasonViewMismatch {
		t.Fatalf("tvMismatch = (%q, %v), want ViewMismatch", reason, ok)
	}
}

func TestParseDuration(t *testing.T) {
	tests := []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{raw: "168h", want: 7 * 24 * time.Hour},
		{raw: "1h30m", want: 90 * time.Minute},
		{raw: " 72h ", want: 72 * time.Hour},
		{raw: "7d", want: 7 * 24 * time.Hour},
		{raw: "30d", want: 30 * 24 * time.Hour},
		{raw: "1d12h", want: 36 * time.Hour},
		{raw: "0d30m", want: 30 * time.Minute},
		{raw: "", wantErr: true},
		{raw: "   ", wantErr: true},
		{raw: "0h", wantErr: true},
		{raw: "0d", wantErr: true},
		{raw: "-5h", wantErr: true},
		{raw: "-1d", wantErr: true},
		{raw: "d", wantErr: true},
		{raw: "1d-2h", wantErr: true},
		{raw: "1d+2h", wantErr: true},
		{raw: "1.5d", wantErr: true},
		{raw: "1d2d", wantErr: true},
		{raw: "forever", wantErr: true},
		{raw: "999999999999d", wantErr: true},
		{raw: "106751d23h47m17s", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			got, err := ParseDuration(tt.raw)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseDuration(%q) error = %v, wantErr %v", tt.raw, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("ParseDuration(%q) = %v, want %v", tt.raw, got, tt.want)
			}
		})
	}
}

func TestParseNonNegativeDuration(t *testing.T) {
	tests := []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{raw: "0", want: 0},
		{raw: " 0h ", want: 0},
		{raw: "0d", want: 0},
		{raw: "0s", want: 0},
		{raw: "0m", want: 0},
		{raw: "30d", want: 30 * 24 * time.Hour},
		{raw: "720h", want: 720 * time.Hour},
		{raw: "-1h", wantErr: true},
		{raw: "", wantErr: true},
		{raw: "forever", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			got, err := ParseNonNegativeDuration(tt.raw)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseNonNegativeDuration(%q) error = %v, wantErr %v", tt.raw, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("ParseNonNegativeDuration(%q) = %v, want %v", tt.raw, got, tt.want)
			}
		})
	}
}

func TestIsReservedMetadataKeyAndValidateRestore(t *testing.T) {
	tests := []struct {
		key  string
		want bool
	}{
		{"", true},
		{"voltrash.scclabs.dev/trash", true},
		{"sub.voltrash.scclabs.dev/foo", true},
		{"kubernetes.io/metadata.name", true},
		{"k8s.io/foo", true},
		{"storage.k8s.io/foo", true},
		{"csi.storage.k8s.io/node-publish-secret-name", true},
		{"pv.kubernetes.io/bind-completed", true},
		{"volume.kubernetes.io/storage-provisioner", true},
		{"volume.beta.kubernetes.io/storage-class", true},
		{"beta.kubernetes.io/os", true},
		{"alpha.kubernetes.io/foo", true},
		{"node.kubernetes.io/instance-type", true},
		{"topology.kubernetes.io/zone", true},
		{"app.kubernetes.io/name", false},
		{"app.kubernetes.io/managed-by", false},
		{"team", false},
		{"example.com/owner", false},
	}
	for _, tt := range tests {
		if got := IsReservedMetadataKey(tt.key); got != tt.want {
			t.Errorf("IsReservedMetadataKey(%q) = %v, want %v", tt.key, got, tt.want)
		}
	}

	if err := ValidateRestoreLabels(map[string]string{"app.kubernetes.io/name": "db", "env": "prod"}); err != nil {
		t.Fatalf("ValidateRestoreLabels valid failed: %v", err)
	}
	if err := ValidateRestoreLabels(map[string]string{"storage.k8s.io/x": "1"}); err == nil {
		t.Fatal("expected error for reserved label prefix")
	}
	if err := ValidateRestoreLabels(map[string]string{"env": "bad value with spaces"}); err == nil {
		t.Fatal("expected error for invalid label value")
	}
	tooMany := make(map[string]string, MaxRestoreMetadataEntries+1)
	for i := range MaxRestoreMetadataEntries + 1 {
		tooMany[fmt.Sprintf("k-%d", i)] = "v"
	}
	if err := ValidateRestoreLabels(tooMany); err == nil {
		t.Fatal("expected error for >32 restoreLabels")
	}

	if err := ValidateRestoreAnnotations(map[string]string{"example.com/note": "ok"}); err != nil {
		t.Fatalf("ValidateRestoreAnnotations valid failed: %v", err)
	}
	// Multi-byte UTF-8 up to 1024 runes (matching CRD CEL size(self[k]) <= 1024) must succeed in Go too.
	if err := ValidateRestoreAnnotations(map[string]string{"example.com/cjk": strings.Repeat("卷", MaxRestoreAnnotationValueLen)}); err != nil {
		t.Fatalf("ValidateRestoreAnnotations 1024 CJK runes failed: %v", err)
	}
	if err := ValidateRestoreAnnotations(map[string]string{"example.com/cjk-big": strings.Repeat("卷", MaxRestoreAnnotationValueLen+1)}); err == nil {
		t.Fatal("expected error for >1024 CJK runes")
	}
	if err := ValidateRestoreAnnotations(map[string]string{"example.com/bad-utf8": string([]byte{0xff, 0xfe})}); err == nil {
		t.Fatal("expected error for invalid UTF-8 annotation value")
	}
	if err := ValidateRestoreAnnotations(map[string]string{"beta.kubernetes.io/x": "1"}); err == nil {
		t.Fatal("expected error for reserved annotation prefix")
	}
	if err := ValidateRestoreAnnotations(map[string]string{"example.com/big": strings.Repeat("a", MaxRestoreAnnotationValueLen+1)}); err == nil {
		t.Fatal("expected error for oversized annotation value")
	}
}

func TestParseRetentionAnnotation(t *testing.T) {
	d, present, raw, err := ParseRetentionAnnotation(nil)
	if present || d != 0 || raw != "" || err != nil {
		t.Fatalf("nil annotations = (%v, %v, %q, %v), want (0, false, \"\", nil)", d, present, raw, err)
	}
	d, present, raw, err = ParseRetentionAnnotation(map[string]string{AnnotationRetention: "2d12h"})
	if !present || err != nil || d != 60*time.Hour || raw != "2d12h" {
		t.Fatalf("valid annotation = (%v, %v, %q, %v), want (60h, true, 2d12h, nil)", d, present, raw, err)
	}
	_, present, raw, err = ParseRetentionAnnotation(map[string]string{AnnotationRetention: "bogus"})
	if !present || err == nil || raw != "bogus" {
		t.Fatalf("invalid annotation = (present=%v, raw=%q, err=%v), want (true, bogus, non-nil)", present, raw, err)
	}
}

func TestParseAllowPurgeAnnotation(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		wantAllowed bool
		wantPresent bool
		wantErr     bool
	}{
		{"absent", nil, true, false, false},
		{"true", map[string]string{AnnotationAllowPurge: "true"}, true, true, false},
		{"false", map[string]string{AnnotationAllowPurge: "false"}, false, true, false},
		{"empty fails closed", map[string]string{AnnotationAllowPurge: ""}, false, true, true},
		{"invalid fails closed", map[string]string{AnnotationAllowPurge: "yes"}, false, true, true},
		{"uppercase fails closed", map[string]string{AnnotationAllowPurge: "TRUE"}, false, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allowed, present, _, err := ParseAllowPurgeAnnotation(tt.annotations)
			if allowed != tt.wantAllowed || present != tt.wantPresent || (err != nil) != tt.wantErr {
				t.Fatalf("ParseAllowPurgeAnnotation() = (allowed=%v, present=%v, err=%v), want (%v, %v, err=%v)",
					allowed, present, err, tt.wantAllowed, tt.wantPresent, tt.wantErr)
			}
		})
	}
}

func TestParseQuotaHelpers(t *testing.T) {
	if v, err := ParseMaxTrashedVolumes("0"); err != nil || v != 0 {
		t.Fatalf("ParseMaxTrashedVolumes(0) = (%d, %v), want (0, nil)", v, err)
	}
	if v, err := ParseMaxTrashedVolumes(" 25 "); err != nil || v != 25 {
		t.Fatalf("ParseMaxTrashedVolumes(25) = (%d, %v), want (25, nil)", v, err)
	}
	for _, bad := range []string{"", "   ", "-1", "abc", "1.5"} {
		if _, err := ParseMaxTrashedVolumes(bad); err == nil {
			t.Errorf("ParseMaxTrashedVolumes(%q) succeeded unexpectedly", bad)
		}
	}

	if b, err := ParseMaxTrashedBytes("0"); err != nil || b != 0 {
		t.Fatalf("ParseMaxTrashedBytes(0) = (%d, %v), want (0, nil)", b, err)
	}
	if b, err := ParseMaxTrashedBytes("10Gi"); err != nil || b != 10*1024*1024*1024 {
		t.Fatalf("ParseMaxTrashedBytes(10Gi) = (%d, %v), want (10Gi, nil)", b, err)
	}
	for _, bad := range []string{"", "   ", "-5Gi", "500m", "bogus", "999999999999999Ei"} {
		if _, err := ParseMaxTrashedBytes(bad); err == nil {
			t.Errorf("ParseMaxTrashedBytes(%q) succeeded unexpectedly", bad)
		}
	}

	if p, err := ParseQuotaExceededPolicy("skip"); err != nil || p != QuotaPolicySkip {
		t.Fatalf("ParseQuotaExceededPolicy(skip) = (%q, %v)", p, err)
	}
	if p, err := ParseQuotaExceededPolicy(" evict-oldest "); err != nil || p != QuotaPolicyEvictOldest {
		t.Fatalf("ParseQuotaExceededPolicy(evict-oldest) = (%q, %v)", p, err)
	}
	if _, err := ParseQuotaExceededPolicy("drop"); err == nil {
		t.Fatal("ParseQuotaExceededPolicy(drop) succeeded unexpectedly")
	}
}

func TestParseCSVSet(t *testing.T) {
	if got := ParseCSVSet("  "); got != nil {
		t.Fatalf("ParseCSVSet(blank) = %v, want nil", got)
	}
	got := ParseCSVSet(" fast , standard, ,fast ")
	if len(got) != 2 {
		t.Fatalf("ParseCSVSet len = %d, want 2 (%v)", len(got), got)
	}
	if _, ok := got["fast"]; !ok {
		t.Error("expected fast in set")
	}
	if _, ok := got["standard"]; !ok {
		t.Error("expected standard in set")
	}
}
