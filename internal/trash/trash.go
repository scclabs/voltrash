// Package trash defines the metadata contract, naming rules, expiry parsing,
// metadata validation, orphan classification, and retention parsing shared by
// the voltrash controllers, metrics collector, and kubectl-voltrash CLI.
package trash

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// DefaultRetention is kept when neither the Namespace/StorageClass
	// annotation nor the operator flag specifies a positive retention duration.
	DefaultRetention = 7 * 24 * time.Hour

	// DefaultMaxRetention is the default upper bound on total retention from
	// trashedAt when tenants extend expiration via TrashedVolume.spec.extendUntil
	// or override retention via Namespace/StorageClass annotations.
	DefaultMaxRetention = 30 * 24 * time.Hour

	// DefaultExpiringSoonThreshold is the default lead time before expiry
	// during which trashed volumes emit ExpiringSoon warnings and metrics.
	DefaultExpiringSoonThreshold = 24 * time.Hour

	// MaxRestoreMetadataEntries matches the CRD MaxProperties limit on
	// spec.restoreLabels and spec.restoreAnnotations.
	MaxRestoreMetadataEntries = 32
	// MaxRestoreAnnotationValueLen matches the CRD value limit on spec.restoreAnnotations.
	MaxRestoreAnnotationValueLen = 1024

	// LabelManaged marks a PersistentVolume whose reclaim policy voltrash
	// changed from Delete to Retain.
	LabelManaged = "voltrash.scclabs.dev/managed"

	// LabelTrash marks a PersistentVolume in the trash ("true") or opts a
	// PVC, Namespace, or StorageClass out of the trash ("skip").
	LabelTrash = "voltrash.scclabs.dev/trash"

	// LabelStorageClass records the backing PV's StorageClass on controller-created
	// TrashedVolume objects for label-selector queries.
	LabelStorageClass = "voltrash.scclabs.dev/storageclass"
	// LabelClaim records the original PVC name on controller-created
	// TrashedVolume objects for label-selector queries.
	LabelClaim = "voltrash.scclabs.dev/claim"
	// LabelVolume records the backing PV name on controller-created
	// TrashedVolume objects for label-selector queries.
	LabelVolume = "voltrash.scclabs.dev/volume"

	// ValueTrue is the enabled label/annotation value.
	ValueTrue = "true"
	// ValueFalse is the disabled annotation value.
	ValueFalse = "false"
	// ValueSkip opts a PVC, Namespace, or StorageClass out of trash management.
	ValueSkip = "skip"

	// QuotaPolicySkip reclaims a newly Released PV immediately when its
	// namespace's trash quota would be exceeded, preserving existing trashed volumes.
	QuotaPolicySkip = "skip"
	// QuotaPolicyEvictOldest evicts the earliest-expiring non-restoring trashed
	// volumes in a namespace until room is available for a newly Released PV.
	QuotaPolicyEvictOldest = "evict-oldest"

	// AnnotationRetention overrides the default trash retention on a Namespace
	// or StorageClass (e.g. "72h", "7d", "1d12h").
	AnnotationRetention = "voltrash.scclabs.dev/retention"
	// AnnotationAllowPurge optionally disables immediate purge for a Namespace
	// ("false") when the operator's global --allow-purge flag is enabled.
	AnnotationAllowPurge = "voltrash.scclabs.dev/allow-purge"
	// AnnotationMaxTrashedVolumes optionally caps the number of trashed volumes
	// in a Namespace (further capped by the global flag if set).
	AnnotationMaxTrashedVolumes = "voltrash.scclabs.dev/max-trashed-volumes"
	// AnnotationMaxTrashedBytes optionally caps the total trashed storage bytes
	// in a Namespace (further capped by the global flag if set).
	AnnotationMaxTrashedBytes = "voltrash.scclabs.dev/max-trashed-bytes"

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
	// AnnotationPurging marks a trashed PV whose explicit spec.purge=true was
	// authorized, ensuring crash/conflict recovery finishes reclamation even when
	// --pause-expiry=true is enabled.
	AnnotationPurging = "voltrash.scclabs.dev/purging"
	// AnnotationRestoredFrom marks a PVC created by restoring a TrashedVolume.
	AnnotationRestoredFrom = "voltrash.scclabs.dev/restored-from"

	// AbandonedTrashedVolumeUID is the string form of AbandonedUID.
	AbandonedTrashedVolumeUID = "00000000-0000-0000-0000-000000000000"
	// AbandonedUID is a sentinel UID used for abandoned claimRefs or blocked
	// TrashedVolume views that no live Kubernetes object can match.
	AbandonedUID types.UID = AbandonedTrashedVolumeUID

	dayDuration          = 24 * time.Hour
	maxTrashedVolumeName = 63
	uidSuffixLength      = 8
)

// OrphanReason classifies why a trashed PersistentVolume cannot be self-service restored.
type OrphanReason string

const (
	// OrphanReasonNamespaceMissing indicates the original namespace no longer exists or is terminating.
	OrphanReasonNamespaceMissing OrphanReason = "NamespaceMissing"
	// OrphanReasonNamespaceRecreated indicates the namespace was deleted and recreated with a new UID.
	OrphanReasonNamespaceRecreated OrphanReason = "NamespaceRecreated"
	// OrphanReasonViewAbandoned indicates view creation was skipped or rejected (AbandonedUID).
	OrphanReasonViewAbandoned OrphanReason = "ViewAbandoned"
	// OrphanReasonViewMissing indicates the backing TrashedVolume is missing, terminating, or unbound.
	OrphanReasonViewMissing OrphanReason = "ViewMissing"
	// OrphanReasonViewMismatch indicates the existing TrashedVolume UID or volumeName does not match the PV.
	OrphanReasonViewMismatch OrphanReason = "ViewMismatch"
)

// OrphanCheckInput supplies all PV, Namespace, and TrashedVolume fields needed
// by ClassifyOrphan without allocating intermediate wrappers.
type OrphanCheckInput struct {
	PVName            string
	PVPhase           corev1.PersistentVolumePhase
	PVLabels          map[string]string
	PVAnnotations     map[string]string
	LiveNamespaceUID  types.UID
	NamespaceExists   bool
	NamespaceDeleting bool
	LiveTVUID         types.UID
	TVExists          bool
	TVDeleting        bool
	TVVolumeName      string
}

// ClassifyOrphan reports whether a PV is an orphaned trashed volume and the root cause.
// Only managed, trashed, Released PVs are considered; non-qualifying PVs return ("", false).
// Precedence preserves root cause: NamespaceMissing -> NamespaceRecreated -> ViewAbandoned -> ViewMissing -> ViewMismatch.
func ClassifyOrphan(in OrphanCheckInput) (OrphanReason, bool) {
	return ClassifyOrphanFields(
		in.PVName,
		in.PVPhase,
		IsManaged(in.PVLabels),
		IsTrashed(in.PVLabels),
		types.UID(in.PVAnnotations[AnnotationNamespaceUID]),
		types.UID(in.PVAnnotations[AnnotationTrashedVolumeUID]),
		in.LiveNamespaceUID,
		in.NamespaceExists,
		in.NamespaceDeleting,
		in.LiveTVUID,
		in.TVExists,
		in.TVDeleting,
		in.TVVolumeName,
	)
}

// ClassifyOrphanFields evaluates the shared orphan contract directly from pre-extracted
// scalar fields without allocating intermediate label or annotation maps.
func ClassifyOrphanFields(
	pvName string,
	pvPhase corev1.PersistentVolumePhase,
	managed, trashed bool,
	origNSUID, expectedTVUID, liveNSUID types.UID,
	nsExists, nsDeleting bool,
	liveTVUID types.UID,
	tvExists, tvDeleting bool,
	tvVolumeName string,
) (OrphanReason, bool) {
	if !managed || !trashed || pvPhase != corev1.VolumeReleased {
		return "", false
	}
	if !nsExists || nsDeleting {
		return OrphanReasonNamespaceMissing, true
	}
	if origNSUID == "" || liveNSUID != origNSUID {
		return OrphanReasonNamespaceRecreated, true
	}
	if expectedTVUID == AbandonedUID {
		return OrphanReasonViewAbandoned, true
	}
	if expectedTVUID == "" || !tvExists || tvDeleting {
		return OrphanReasonViewMissing, true
	}
	if liveTVUID != expectedTVUID || (tvVolumeName != "" && tvVolumeName != pvName) {
		return OrphanReasonViewMismatch, true
	}
	return "", false
}

// IsManaged reports whether the labels mark a PersistentVolume as managed by voltrash.
func IsManaged(labels map[string]string) bool {
	return labels[LabelManaged] == ValueTrue
}

// IsTrashed reports whether the labels mark a volume as trashed.
func IsTrashed(labels map[string]string) bool {
	return labels[LabelTrash] == ValueTrue
}

// IsSkipped reports whether the labels opt a PVC, Namespace, or StorageClass out of the trash.
func IsSkipped(labels map[string]string) bool {
	return labels[LabelTrash] == ValueSkip
}

// FormatTime formats t in canonical UTC RFC3339 second precision, returning ""
// when t is zero.
func FormatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Truncate(time.Second).Format(time.RFC3339)
}

// parseCanonicalRFC3339UTC parses exact "YYYY-MM-DDTHH:MM:SSZ" timestamps with
// zero allocations. Returns false for any non-canonical layout so callers fall
// back to time.Parse(time.RFC3339, raw).
func parseCanonicalRFC3339UTC(s string) (time.Time, bool) {
	if len(s) != 20 || s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':' || s[19] != 'Z' {
		return time.Time{}, false
	}
	y1, ok1 := parse2Digits(s[0], s[1])
	y2, ok2 := parse2Digits(s[2], s[3])
	mon, ok3 := parse2Digits(s[5], s[6])
	day, ok4 := parse2Digits(s[8], s[9])
	hr, ok5 := parse2Digits(s[11], s[12])
	minVal, ok6 := parse2Digits(s[14], s[15])
	sec, ok7 := parse2Digits(s[17], s[18])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || !ok7 {
		return time.Time{}, false
	}
	year := y1*100 + y2
	if mon < 1 || mon > 12 || day < 1 || hr > 23 || minVal > 59 || sec > 59 {
		return time.Time{}, false
	}
	if day > daysInMonth(year, mon) {
		return time.Time{}, false
	}
	return time.Date(year, time.Month(mon), day, hr, minVal, sec, 0, time.UTC), true
}

func parse2Digits(a, b byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

func daysInMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// TimeFromAnnotation parses an RFC3339 timestamp from annotations[key].
func TimeFromAnnotation(annotations map[string]string, key string) (time.Time, bool) {
	raw := annotations[key]
	if raw == "" {
		return time.Time{}, false
	}
	if t, ok := parseCanonicalRFC3339UTC(raw); ok {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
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

// PVStorageBytes returns the non-negative storage capacity of pv in bytes.
func PVStorageBytes(pv *corev1.PersistentVolume) int64 {
	if pv == nil {
		return 0
	}
	qty, ok := pv.Spec.Capacity[corev1.ResourceStorage]
	if !ok {
		return 0
	}
	v := qty.Value()
	if v < 0 {
		return 0
	}
	return v
}

// LabelValue validates s as a non-empty Kubernetes label value and returns it
// along with whether it is valid.
func LabelValue(s string) (string, bool) {
	if s == "" || len(validation.IsValidLabelValue(s)) > 0 {
		return "", false
	}
	return s, true
}

// KnownOriginalReclaimPolicy returns the original reclaim policy recorded on a
// managed PV and whether the annotation held a recognized value. It only
// recognizes an exact "Retain" or "Delete": any other value (including a
// missing or empty annotation) reports ok=false together with the conservative
// Retain policy, so callers never restore Delete and risk the CSI destroying the
// underlying storage on a lost or corrupted annotation.
func KnownOriginalReclaimPolicy(annotations map[string]string) (corev1.PersistentVolumeReclaimPolicy, bool) {
	switch annotations[AnnotationOriginalReclaimPolicy] {
	case string(corev1.PersistentVolumeReclaimRetain):
		return corev1.PersistentVolumeReclaimRetain, true
	case string(corev1.PersistentVolumeReclaimDelete):
		return corev1.PersistentVolumeReclaimDelete, true
	default:
		return corev1.PersistentVolumeReclaimRetain, false
	}
}

// OriginalReclaimPolicy returns the saved reclaim policy from annotations. It
// fails safe to Retain when the annotation is missing, empty, or holds any value
// other than Retain or Delete, so a lost or corrupted annotation can never cause
// the CSI to destroy the backing storage. Callers that must distinguish a
// recognized value from the fail-safe fallback should use
// KnownOriginalReclaimPolicy.
func OriginalReclaimPolicy(annotations map[string]string) corev1.PersistentVolumeReclaimPolicy {
	policy, _ := KnownOriginalReclaimPolicy(annotations)
	return policy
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
	prefix = strings.Trim(strings.ToLower(prefix), "-.")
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

// IsReservedMetadataKey reports whether key is empty or uses a reserved
// Kubernetes or voltrash domain prefix forbidden on tenant-supplied restore metadata.
// Standard user-facing app.kubernetes.io/* keys remain allowed.
func IsReservedMetadataKey(key string) bool {
	if key == "" {
		return true
	}
	prefix, _, hasSlash := strings.Cut(key, "/")
	if !hasSlash {
		return false
	}
	p := strings.ToLower(prefix)
	if p == "voltrash.scclabs.dev" || strings.HasSuffix(p, ".voltrash.scclabs.dev") {
		return true
	}
	if p == "k8s.io" || strings.HasSuffix(p, ".k8s.io") {
		return true
	}
	if p == "kubernetes.io" || (strings.HasSuffix(p, ".kubernetes.io") && p != "app.kubernetes.io") {
		return true
	}
	return false
}

// ValidateRestoreLabels validates tenant-supplied spec.restoreLabels entries
// against count, reserved-prefix, and Kubernetes label syntax constraints.
func ValidateRestoreLabels(labels map[string]string) error {
	if len(labels) > MaxRestoreMetadataEntries {
		return fmt.Errorf("restoreLabels has %d entries; maximum is %d", len(labels), MaxRestoreMetadataEntries)
	}
	for k, v := range labels {
		if IsReservedMetadataKey(k) {
			return fmt.Errorf("restoreLabels key %q uses a reserved prefix", k)
		}
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return fmt.Errorf("invalid restoreLabels key %q: %s", k, strings.Join(errs, "; "))
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return fmt.Errorf("invalid restoreLabels value for %q: %s", k, strings.Join(errs, "; "))
		}
	}
	return nil
}

// ValidateRestoreAnnotations validates tenant-supplied spec.restoreAnnotations
// entries against count, reserved-prefix, key syntax, UTF-8 validity, and
// character-count constraints (matching CRD CEL size(self[k]) <= 1024).
func ValidateRestoreAnnotations(annotations map[string]string) error {
	if len(annotations) > MaxRestoreMetadataEntries {
		return fmt.Errorf("restoreAnnotations has %d entries; maximum is %d", len(annotations), MaxRestoreMetadataEntries)
	}
	for k, v := range annotations {
		if IsReservedMetadataKey(k) {
			return fmt.Errorf("restoreAnnotations key %q uses a reserved prefix", k)
		}
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return fmt.Errorf("invalid restoreAnnotations key %q: %s", k, strings.Join(errs, "; "))
		}
		if !utf8.ValidString(v) {
			return fmt.Errorf("restoreAnnotations value for %q is not valid UTF-8", k)
		}
		if utf8.RuneCountInString(v) > MaxRestoreAnnotationValueLen {
			return fmt.Errorf("restoreAnnotations value for %q exceeds %d characters", k, MaxRestoreAnnotationValueLen)
		}
	}
	return nil
}

// ParseRetentionAnnotation parses voltrash.scclabs.dev/retention from
// annotations. When the annotation is absent or empty, present is false.
func ParseRetentionAnnotation(annotations map[string]string) (time.Duration, bool, string, error) {
	raw := annotations[AnnotationRetention]
	if raw == "" {
		return 0, false, "", nil
	}
	d, err := ParseDuration(raw)
	if err != nil {
		return 0, true, raw, err
	}
	return d, true, raw, nil
}

// ParseAllowPurgeAnnotation parses voltrash.scclabs.dev/allow-purge from
// annotations. When absent, it returns (true, false, "", nil). Valid values
// are exact "true" and "false"; any other present value fails closed
// (allowed=false) and returns an error.
func ParseAllowPurgeAnnotation(annotations map[string]string) (allowed, present bool, raw string, err error) {
	raw, present = annotations[AnnotationAllowPurge]
	if !present {
		return true, false, "", nil
	}
	switch raw {
	case ValueTrue:
		return true, true, raw, nil
	case ValueFalse:
		return false, true, raw, nil
	default:
		return false, true, raw, fmt.Errorf("invalid %s value %q: must be %q or %q", AnnotationAllowPurge, raw, ValueTrue, ValueFalse)
	}
}

// ParseMaxTrashedVolumes parses a non-negative integer volume count quota.
// Zero disables the volume count limit.
func ParseMaxTrashedVolumes(raw string) (int, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty volume quota")
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid volume quota %q: %w", raw, err)
	}
	if v < 0 {
		return 0, fmt.Errorf("volume quota %q must be non-negative", raw)
	}
	return v, nil
}

// ParseMaxTrashedBytes parses a non-negative Kubernetes resource.Quantity byte
// quota (e.g. "0", "500Gi", "1Ti"). Zero disables the byte limit.
func ParseMaxTrashedBytes(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty byte quota")
	}
	qty, err := resource.ParseQuantity(s)
	if err != nil {
		return 0, fmt.Errorf("invalid byte quota %q: %w", raw, err)
	}
	if qty.Sign() < 0 {
		return 0, fmt.Errorf("byte quota %q must be non-negative", raw)
	}
	val, ok := qty.AsInt64()
	if !ok {
		return 0, fmt.Errorf("byte quota %q must be an integer byte quantity", raw)
	}
	return val, nil
}

// ParseQuotaExceededPolicy validates a --quota-exceeded-policy value.
func ParseQuotaExceededPolicy(raw string) (string, error) {
	switch strings.TrimSpace(raw) {
	case QuotaPolicySkip:
		return QuotaPolicySkip, nil
	case QuotaPolicyEvictOldest:
		return QuotaPolicyEvictOldest, nil
	default:
		return "", fmt.Errorf("invalid quota exceeded policy %q: must be %q or %q", raw, QuotaPolicySkip, QuotaPolicyEvictOldest)
	}
}

// ParseCSVSet splits a comma-separated list into a trimmed set of non-empty
// strings. Returns nil when no non-empty items exist.
func ParseCSVSet(raw string) map[string]struct{} {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out map[string]struct{}
	for part := range strings.SplitSeq(raw, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if out == nil {
			out = make(map[string]struct{})
		}
		out[item] = struct{}{}
	}
	return out
}
