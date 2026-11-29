// Package trash decides when a trashed PersistentVolumeClaim expires and finds
// the retention period that governs it.
package trash

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// LabelIgnore marks a volume in the trash. The FileServer operator does not
	// serve volumes with this label. Set to "true" when a volume is trashed.
	LabelIgnore = "fileserver.scclabs.dev/ignore"

	// LabelWorkspace names the Workspace owning a namespace.
	LabelWorkspace = "workspace.scclabs.dev/name"
	// LabelLegacyWorkspace is the fallback workspace label on older namespaces.
	LabelLegacyWorkspace = "workspace.scclabs.dev/project"

	// AnnotationTrashedAt records when a volume entered the trash (RFC3339).
	AnnotationTrashedAt = "voltrash.scclabs.dev/trashed-at"
	// AnnotationExpireAt is when a trashed volume is purged (RFC3339 in
	// annotations, or compact 20060102T150405Z when set as a label).
	AnnotationExpireAt = "voltrash.scclabs.dev/expire-at"

	compactTimestampLayout = "20060102T150405Z"
	literalTrue            = "true"
)

var workspaceGVK = schema.GroupVersionKind{
	Group:   "workspace.scclabs.dev",
	Version: "v1alpha1",
	Kind:    "Workspace",
}

// IsTrashed reports whether the labels mark a volume as trashed.
func IsTrashed(labels map[string]string) bool {
	return labels[LabelIgnore] == literalTrue
}

// InTrash reports whether a PersistentVolumeClaim is marked as trashed.
func InTrash(pvc *corev1.PersistentVolumeClaim) bool {
	return IsTrashed(pvc.Labels)
}

// ExpireAt returns when a trashed PVC is purged from either its annotation
// (RFC3339) or its label (compact UTC timestamp or RFC3339).
func ExpireAt(pvc *corev1.PersistentVolumeClaim) (time.Time, bool) {
	if raw := pvc.Annotations[AnnotationExpireAt]; raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			return t, true
		}
	}
	if raw := pvc.Labels[AnnotationExpireAt]; raw != "" {
		if t, err := time.Parse(compactTimestampLayout, raw); err == nil {
			return t, true
		}
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// Retention returns how long a volume trashed in namespace ns is kept: the
// owning workspace's spec.trashRetention when set, else platformDefault. A
// missing namespace, missing workspace, or unregistered Workspace CRD yields platformDefault.
func Retention(ctx context.Context, c client.Reader, ns string, platformDefault time.Duration) (time.Duration, error) {
	nsObj := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: ns}, nsObj); err != nil {
		return platformDefault, client.IgnoreNotFound(err)
	}
	name := nsObj.Labels[LabelWorkspace]
	if name == "" {
		name = nsObj.Labels[LabelLegacyWorkspace]
	}
	if name == "" {
		return platformDefault, nil
	}
	ws := &unstructured.Unstructured{}
	ws.SetGroupVersionKind(workspaceGVK)
	if err := c.Get(ctx, types.NamespacedName{Name: name}, ws); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return platformDefault, nil
		}
		return 0, err
	}
	raw, found, err := unstructured.NestedString(ws.Object, "spec", "trashRetention")
	if err != nil || !found || raw == "" {
		return platformDefault, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return platformDefault, nil
	}
	return d, nil
}
