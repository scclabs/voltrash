// Package trash defines the metadata contract, naming rules, expiry parsing,
// and retention lookup shared by the voltrash controllers.
package trash

import (
	"context"
	"strings"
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
	// LabelManaged marks a PersistentVolume whose reclaim policy voltrash
	// changed from Delete to Retain.
	LabelManaged = "voltrash.scclabs.dev/managed"

	// LabelTrash marks a volume in the trash ("true" on a PV, or legacy on a
	// PVC) or opts a PVC/Namespace out of the trash ("skip").
	LabelTrash = "voltrash.scclabs.dev/trash"

	// ValueTrue is the enabled label value.
	ValueTrue = "true"
	// ValueSkip opts a PVC or Namespace out of trash management.
	ValueSkip = "skip"

	// LabelWorkspace names the Workspace owning a namespace.
	LabelWorkspace = "workspace.scclabs.dev/name"
	// LabelLegacyWorkspace is the fallback workspace label on older namespaces.
	LabelLegacyWorkspace = "workspace.scclabs.dev/project"

	// AnnotationOriginalReclaimPolicy records a managed PV's reclaim policy
	// before voltrash changed it to Retain.
	AnnotationOriginalReclaimPolicy = "voltrash.scclabs.dev/original-reclaim-policy"
	// AnnotationTrashedAt records when a volume entered the trash (RFC3339).
	AnnotationTrashedAt = "voltrash.scclabs.dev/trashed-at"
	// AnnotationExpireAt records when a trashed volume expires (RFC3339 in
	// annotations, or compact 20060102T150405Z when set as a legacy PVC label).
	AnnotationExpireAt = "voltrash.scclabs.dev/expire-at"
	// AnnotationTrashedVolume records the TrashedVolume name created for a PV.
	// Its presence prevents recreating a TrashedVolume if the original is lost.
	AnnotationTrashedVolume = "voltrash.scclabs.dev/trashed-volume"
	// AnnotationTrashedVolumeUID records the UID of the controller-created
	// TrashedVolume (or AbandonedUID when view creation was skipped/rejected),
	// preventing forged TrashedVolume objects from restoring the PV.
	AnnotationTrashedVolumeUID = "voltrash.scclabs.dev/trashed-volume-uid"
	// AnnotationNamespaceUID records the UID of the namespace a managed PV's
	// claim lived in, so a recreated namespace of the same name never gets a
	// TrashedVolume for the old data.
	AnnotationNamespaceUID = "voltrash.scclabs.dev/namespace-uid"
	// AnnotationClaimUID records the UID of the deleted claim of a trashed PV,
	// used to release the PV again if a restore is abandoned.
	AnnotationClaimUID = "voltrash.scclabs.dev/claim-uid"
	// AnnotationRestoredFrom marks a PVC created by restoring a TrashedVolume.
	AnnotationRestoredFrom = "voltrash.scclabs.dev/restored-from"

	// AbandonedUID is a sentinel UID used for abandoned claimRefs or blocked
	// TrashedVolume views that no live Kubernetes object can match.
	AbandonedUID types.UID = "00000000-0000-0000-0000-000000000000"

	compactTimestampLayout = "20060102T150405Z"
	maxTrashedVolumeName   = 63
	uidSuffixLength        = 8
)

var workspaceGVK = schema.GroupVersionKind{
	Group:   "workspace.scclabs.dev",
	Version: "v1alpha1",
	Kind:    "Workspace",
}

// IsManaged reports whether the labels mark a PersistentVolume as managed by voltrash.
func IsManaged(labels map[string]string) bool {
	return labels[LabelManaged] == ValueTrue
}

// IsTrashed reports whether the labels mark a volume as trashed.
func IsTrashed(labels map[string]string) bool {
	return labels[LabelTrash] == ValueTrue
}

// IsSkipped reports whether the labels opt a PVC or Namespace out of the trash.
func IsSkipped(labels map[string]string) bool {
	return labels[LabelTrash] == ValueSkip
}

// ExpireAtFrom parses the RFC3339 expiry timestamp from annotations.
func ExpireAtFrom(annotations map[string]string) (time.Time, bool) {
	if raw := annotations[AnnotationExpireAt]; raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// ExpireAt returns when a legacy trashed PVC expires from either its annotation
// (RFC3339) or its label (compact UTC timestamp or RFC3339).
func ExpireAt(pvc *corev1.PersistentVolumeClaim) (time.Time, bool) {
	if t, ok := ExpireAtFrom(pvc.Annotations); ok {
		return t, true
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

// OriginalReclaimPolicy returns the saved reclaim policy from annotations,
// defaulting to Delete when absent.
func OriginalReclaimPolicy(annotations map[string]string) corev1.PersistentVolumeReclaimPolicy {
	if raw := annotations[AnnotationOriginalReclaimPolicy]; raw != "" {
		return corev1.PersistentVolumeReclaimPolicy(raw)
	}
	return corev1.PersistentVolumeReclaimDelete
}

// RestoreTarget returns the target PVC name for restoration: restoreClaimName
// when non-empty, otherwise the original claimName.
func RestoreTarget(claimName, restoreClaimName string) string {
	if restoreClaimName != "" {
		return restoreClaimName
	}
	return claimName
}

// TrashedVolumeName derives a deterministic, DNS-1123 valid TrashedVolume name
// of at most 63 characters from the original PVC name and UID.
func TrashedVolumeName(claimName string, claimUID types.UID) string {
	var b strings.Builder
	for _, r := range strings.ToLower(string(claimUID)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			if b.Len() == uidSuffixLength {
				break
			}
		}
	}
	suffix := b.String()
	if suffix == "" {
		suffix = "00000000"
	}

	maxPrefix := maxTrashedVolumeName - 1 - len(suffix)
	prefix := strings.ToLower(claimName)
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.TrimRight(prefix, "-.")
	if prefix == "" {
		prefix = "pvc"
	}
	return prefix + "-" + suffix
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
