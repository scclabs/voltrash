// Package trash defines the metadata contract, naming rules, expiry parsing,
// and retention lookup shared by the voltrash controllers.
package trash

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultRetention is kept when neither the Namespace annotation nor the
	// operator flag specifies a positive retention duration.
	DefaultRetention = 7 * 24 * time.Hour

	// DefaultMaxRetention is the default upper bound on total retention from
	// trashedAt when tenants extend expiration via TrashedVolume.spec.extendUntil.
	DefaultMaxRetention = 30 * 24 * time.Hour

	// LabelManaged marks a PersistentVolume whose reclaim policy voltrash
	// changed from Delete to Retain.
	LabelManaged = "voltrash.scclabs.dev/managed"

	// LabelTrash marks a PersistentVolume in the trash ("true") or opts a
	// PVC/Namespace out of the trash ("skip").
	LabelTrash = "voltrash.scclabs.dev/trash"

	// ValueTrue is the enabled label value.
	ValueTrue = "true"
	// ValueSkip opts a PVC or Namespace out of trash management.
	ValueSkip = "skip"

	// AnnotationRetention overrides the default trash retention on a Namespace
	// (e.g. "72h", "7d", "1d12h").
	AnnotationRetention = "voltrash.scclabs.dev/retention"

	// AnnotationOriginalReclaimPolicy records a managed PV's reclaim policy
	// before voltrash changed it to Retain.
	AnnotationOriginalReclaimPolicy = "voltrash.scclabs.dev/original-reclaim-policy"
	// AnnotationTrashedAt records when a volume entered the trash (RFC3339).
	AnnotationTrashedAt = "voltrash.scclabs.dev/trashed-at"
	// AnnotationExpireAt records when a trashed volume expires (RFC3339).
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

	dayDuration          = 24 * time.Hour
	maxTrashedVolumeName = 63
	uidSuffixLength      = 8
)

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

// TimeFromAnnotation parses an RFC3339 timestamp from annotations[key].
func TimeFromAnnotation(annotations map[string]string, key string) (time.Time, bool) {
	if raw := annotations[key]; raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// TrashedAtFrom parses the RFC3339 trashed-at timestamp from annotations.
func TrashedAtFrom(annotations map[string]string) (time.Time, bool) {
	return TimeFromAnnotation(annotations, AnnotationTrashedAt)
}

// ExpireAtFrom parses the RFC3339 expiry timestamp from annotations.
func ExpireAtFrom(annotations map[string]string) (time.Time, bool) {
	return TimeFromAnnotation(annotations, AnnotationExpireAt)
}

// OriginalReclaimPolicy returns the saved reclaim policy from annotations,
// allowing only Retain or Delete and defaulting to Delete otherwise.
func OriginalReclaimPolicy(annotations map[string]string) corev1.PersistentVolumeReclaimPolicy {
	if annotations[AnnotationOriginalReclaimPolicy] == string(corev1.PersistentVolumeReclaimRetain) {
		return corev1.PersistentVolumeReclaimRetain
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

// TrashedVolumeName derives a deterministic, DNS-1123 subdomain valid
// TrashedVolume name of at most 63 characters from the original PVC name and UID.
func TrashedVolumeName(claimName string, claimUID types.UID) string {
	var suffixBuf [uidSuffixLength]byte
	n := 0
	for i := 0; i < len(claimUID) && n < uidSuffixLength; i++ {
		c := claimUID[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			suffixBuf[n] = c
			n++
		}
	}
	suffix := string(suffixBuf[:n])
	if suffix == "" {
		suffix = "00000000"
	}

	maxPrefix := maxTrashedVolumeName - 1 - len(suffix)
	prefix := claimName
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.TrimRight(strings.ToLower(prefix), "-.")
	if prefix == "" {
		prefix = "pvc"
	}
	return prefix + "-" + suffix
}

// ParseDuration parses a positive duration string supporting standard Go
// duration units (e.g. "168h", "30m", "1h30m") as well as a leading integer
// day component (e.g. "7d", "1d12h").
func ParseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if idx := strings.IndexByte(s, 'd'); idx >= 0 {
		if idx == 0 {
			return 0, fmt.Errorf("invalid duration %q", raw)
		}
		dayPart := s[:idx]
		for i := range len(dayPart) {
			if dayPart[i] < '0' || dayPart[i] > '9' {
				return 0, fmt.Errorf("invalid duration %q", raw)
			}
		}
		days, err := strconv.ParseInt(dayPart, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
		}
		const maxDays = math.MaxInt64 / int64(dayDuration)
		if days > maxDays {
			return 0, fmt.Errorf("duration %q overflows", raw)
		}
		total := time.Duration(days) * dayDuration
		if rest := s[idx+1:]; rest != "" {
			if rest[0] == '+' || rest[0] == '-' {
				return 0, fmt.Errorf("invalid duration %q", raw)
			}
			rem, err := time.ParseDuration(rest)
			if err != nil {
				return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
			}
			if rem < 0 || total > math.MaxInt64-rem {
				return 0, fmt.Errorf("invalid duration %q", raw)
			}
			total += rem
		}
		if total <= 0 {
			return 0, fmt.Errorf("duration %q must be positive", raw)
		}
		return total, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("duration %q must be positive", raw)
	}
	return d, nil
}

// ParseNonNegativeDuration parses a duration string where zero ("0", "0s",
// "0m", "0h", "0d") disables a limit and any other value must satisfy ParseDuration.
func ParseNonNegativeDuration(raw string) (time.Duration, error) {
	switch strings.TrimSpace(raw) {
	case "0", "0s", "0m", "0h", "0d":
		return 0, nil
	default:
		return ParseDuration(raw)
	}
}

// ResolveRetentionFromAnnotations parses the Namespace retention annotation
// from annotations, falling back to defaultRetention (or DefaultRetention when
// defaultRetention <= 0). When the annotation is present but malformed, it also
// returns the raw invalid value and parse error for diagnostics.
func ResolveRetentionFromAnnotations(annotations map[string]string, defaultRetention time.Duration) (time.Duration, string, error) {
	if defaultRetention <= 0 {
		defaultRetention = DefaultRetention
	}
	raw := annotations[AnnotationRetention]
	if raw == "" {
		return defaultRetention, "", nil
	}
	d, err := ParseDuration(raw)
	if err != nil {
		return defaultRetention, raw, err
	}
	return d, "", nil
}

// RetentionFromAnnotations parses the Namespace retention annotation from
// annotations, falling back to defaultRetention (or DefaultRetention when
// defaultRetention <= 0).
func RetentionFromAnnotations(annotations map[string]string, defaultRetention time.Duration) time.Duration {
	d, _, _ := ResolveRetentionFromAnnotations(annotations, defaultRetention)
	return d
}

// Retention returns how long a volume trashed in namespace ns is kept: the
// Namespace's voltrash.scclabs.dev/retention annotation when valid and positive,
// else defaultRetention (or DefaultRetention when defaultRetention <= 0). A
// missing namespace yields the default.
func Retention(ctx context.Context, c client.Reader, ns string, defaultRetention time.Duration) (time.Duration, error) {
	if defaultRetention <= 0 {
		defaultRetention = DefaultRetention
	}
	nsObj := &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
	}
	if err := c.Get(ctx, types.NamespacedName{Name: ns}, nsObj); err != nil {
		return defaultRetention, client.IgnoreNotFound(err)
	}
	return RetentionFromAnnotations(nsObj.Annotations, defaultRetention), nil
}
