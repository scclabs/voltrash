package trash

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

func TestIsTrashed(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{"nil labels", nil, false},
		{"ignore label", map[string]string{LabelIgnore: "true"}, true},
		{"ignore label false", map[string]string{LabelIgnore: "false"}, false},
		{"unrelated label", map[string]string{"app": "demo"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTrashed(tt.labels); got != tt.want {
				t.Errorf("IsTrashed(%v) = %v, want %v", tt.labels, got, tt.want)
			}
		})
	}
}

func TestExpireAt(t *testing.T) {
	want := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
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
