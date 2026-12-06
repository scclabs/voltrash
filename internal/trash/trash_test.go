package trash

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	s.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "Workspace"},
		&unstructured.Unstructured{},
	)
	return s
}

func newWorkspaceObj(name, trashRetention string) *unstructured.Unstructured {
	ws := &unstructured.Unstructured{}
	ws.SetGroupVersionKind(workspaceGVK)
	ws.SetName(name)
	if trashRetention != "" {
		ws.Object["spec"] = map[string]any{"trashRetention": trashRetention}
	}
	return ws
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

func TestExpireAtFromAndExpireAt(t *testing.T) {
	want := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)

	if got, ok := ExpireAtFrom(map[string]string{AnnotationExpireAt: want.Format(time.RFC3339)}); !ok || !got.Equal(want) {
		t.Fatalf("ExpireAtFrom() = (%v, %v), want (%v, true)", got, ok, want)
	}
	if _, ok := ExpireAtFrom(map[string]string{AnnotationExpireAt: "not-a-time"}); ok {
		t.Fatal("ExpireAtFrom() accepted malformed timestamp")
	}

	tests := []struct {
		name        string
		labels      map[string]string
		annotations map[string]string
		wantOK      bool
	}{
		{"valid annotation RFC3339", nil, map[string]string{AnnotationExpireAt: want.Format(time.RFC3339)}, true},
		{"valid label compact UTC", map[string]string{AnnotationExpireAt: want.Format(compactTimestampLayout)}, nil, true},
		{"missing", nil, nil, false},
		{"malformed", nil, map[string]string{AnnotationExpireAt: "tomorrow"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Labels: tt.labels, Annotations: tt.annotations}}
			got, ok := ExpireAt(pvc)
			if ok != tt.wantOK {
				t.Fatalf("ExpireAt() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !got.Equal(want) {
				t.Errorf("ExpireAt() = %v, want %v", got, want)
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
}

func TestRestoreTarget(t *testing.T) {
	if got := RestoreTarget("orig", ""); got != "orig" {
		t.Errorf("RestoreTarget(orig, empty) = %q, want orig", got)
	}
	if got := RestoreTarget("orig", "custom"); got != "custom" {
		t.Errorf("RestoreTarget(orig, custom) = %q, want custom", got)
	}
}

func TestRetention(t *testing.T) {
	const platform = 7 * 24 * time.Hour

	tests := []struct {
		name    string
		objects []client.Object
		ns      string
		want    time.Duration
	}{
		{
			name: "workspace retention overrides the platform default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-demo", Labels: map[string]string{LabelWorkspace: "demo"}}},
				newWorkspaceObj("demo", "1h0m0s"),
			},
			ns:   "ws-demo",
			want: time.Hour,
		},
		{
			name: "legacy workspace label fallback works",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-demo", Labels: map[string]string{LabelLegacyWorkspace: "demo"}}},
				newWorkspaceObj("demo", "2h"),
			},
			ns:   "ws-demo",
			want: 2 * time.Hour,
		},
		{
			name: "workspace without retention uses the platform default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-demo", Labels: map[string]string{LabelWorkspace: "demo"}}},
				newWorkspaceObj("demo", ""),
			},
			ns:   "ws-demo",
			want: platform,
		},
		{
			name: "namespace without workspace label uses the platform default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-plain"}},
			},
			ns:   "ws-plain",
			want: platform,
		},
		{
			name: "missing workspace uses the platform default",
			objects: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-gone", Labels: map[string]string{LabelWorkspace: "gone"}}},
			},
			ns:   "ws-gone",
			want: platform,
		},
		{
			name:    "missing namespace uses the platform default",
			objects: nil,
			ns:      "nowhere",
			want:    platform,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(tt.objects...).Build()
			got, err := Retention(context.Background(), c, tt.ns, platform)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("Retention() = %v, want %v", got, tt.want)
			}
		})
	}
}
