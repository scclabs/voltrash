package trash

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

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

func TestTrashedAtFrom(t *testing.T) {
	want := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		annotations map[string]string
		wantOK      bool
	}{
		{"valid RFC3339", map[string]string{AnnotationTrashedAt: want.Format(time.RFC3339)}, true},
		{"missing", nil, false},
		{"empty", map[string]string{AnnotationTrashedAt: ""}, false},
		{"malformed", map[string]string{AnnotationTrashedAt: "not-a-time"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := TrashedAtFrom(tt.annotations)
			if ok != tt.wantOK {
				t.Fatalf("TrashedAtFrom() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !got.Equal(want) {
				t.Errorf("TrashedAtFrom() = %v, want %v", got, want)
			}
		})
	}
}

func TestExpireAtFrom(t *testing.T) {
	want := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		annotations map[string]string
		wantOK      bool
	}{
		{"valid RFC3339", map[string]string{AnnotationExpireAt: want.Format(time.RFC3339)}, true},
		{"missing", nil, false},
		{"empty", map[string]string{AnnotationExpireAt: ""}, false},
		{"malformed", map[string]string{AnnotationExpireAt: "not-a-time"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ExpireAtFrom(tt.annotations)
			if ok != tt.wantOK {
				t.Fatalf("ExpireAtFrom() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !got.Equal(want) {
				t.Errorf("ExpireAtFrom() = %v, want %v", got, want)
			}
		})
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
	if got := OriginalReclaimPolicy(nil); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("OriginalReclaimPolicy(nil) = %q, want Delete", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: "Retain"}); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("OriginalReclaimPolicy(Retain) = %q, want Retain", got)
	}
	if got := OriginalReclaimPolicy(map[string]string{AnnotationOriginalReclaimPolicy: "InvalidPolicy"}); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("OriginalReclaimPolicy(InvalidPolicy) = %q, want Delete", got)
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

func TestResolveRetentionFromAnnotationsReportsInvalid(t *testing.T) {
	d, bad, err := ResolveRetentionFromAnnotations(map[string]string{AnnotationRetention: "7days"}, 24*time.Hour)
	if d != 24*time.Hour || bad != "7days" || err == nil {
		t.Fatalf("ResolveRetentionFromAnnotations() = (%v, %q, %v), want (24h, 7days, non-nil err)", d, bad, err)
	}
}

func TestRetention(t *testing.T) {
	const fallback = 24 * time.Hour

	tests := []struct {
		name             string
		objects          []client.Object
		ns               string
		defaultRetention time.Duration
		want             time.Duration
	}{
		{
			name: "namespace retention annotation with Go duration overrides default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name:        "ns-demo",
					Annotations: map[string]string{AnnotationRetention: "1h0m0s"},
				}},
			},
			ns:               "ns-demo",
			defaultRetention: fallback,
			want:             time.Hour,
		},
		{
			name: "namespace retention annotation with day unit overrides default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name:        "ns-days",
					Annotations: map[string]string{AnnotationRetention: "3d"},
				}},
			},
			ns:               "ns-days",
			defaultRetention: fallback,
			want:             72 * time.Hour,
		},
		{
			name: "namespace without retention annotation uses default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-plain"}},
			},
			ns:               "ns-plain",
			defaultRetention: fallback,
			want:             fallback,
		},
		{
			name: "invalid namespace retention annotation falls back to default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name:        "ns-bad",
					Annotations: map[string]string{AnnotationRetention: "forever"},
				}},
			},
			ns:               "ns-bad",
			defaultRetention: fallback,
			want:             fallback,
		},
		{
			name: "non-positive namespace retention annotation falls back to default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name:        "ns-neg",
					Annotations: map[string]string{AnnotationRetention: "-2h"},
				}},
			},
			ns:               "ns-neg",
			defaultRetention: fallback,
			want:             fallback,
		},
		{
			name:             "missing namespace uses default",
			objects:          nil,
			ns:               "nowhere",
			defaultRetention: fallback,
			want:             fallback,
		},
		{
			name:             "non-positive defaultRetention falls back to DefaultRetention",
			objects:          nil,
			ns:               "nowhere",
			defaultRetention: 0,
			want:             DefaultRetention,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(tt.objects...).Build()
			got, err := Retention(context.Background(), c, tt.ns, tt.defaultRetention)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("Retention() = %v, want %v", got, tt.want)
			}
		})
	}
}
