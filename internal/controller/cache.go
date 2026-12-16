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
	"maps"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	// IndexPVByClaimNamespace indexes Bound managed/Delete PersistentVolumes by
	// claim namespace for O(1) lookup when a Namespace's skip/selector labels change.
	IndexPVByClaimNamespace = "voltrash.pv.claimNamespace"

	// IndexPVByStorageClass indexes Bound managed/Delete PersistentVolumes by
	// storageClassName for O(1) lookup when a StorageClass's trash=skip label changes.
	IndexPVByStorageClass = "voltrash.pv.storageClass"

	// IndexPVByTrashedNamespace indexes managed trashed PersistentVolumes by
	// claim namespace for O(1) per-namespace trash quota and allow-purge lookups.
	IndexPVByTrashedNamespace = "voltrash.pv.trashedNamespace"

	maxInternedBoundAnnMaps = 16384
)

var (
	skipPVCSelector = labels.SelectorFromSet(labels.Set{
		trash.LabelTrash: trash.ValueSkip,
	})

	// Shared immutable label maps eliminate ~320B per-PV map allocations across
	// 10k-100k cached PVs, PVCs, Namespaces, and StorageClasses.
	// Safe because controllers never mutate cached objects (DefaultUnsafeDisableDeepCopy).
	internedManagedLabels           = map[string]string{trash.LabelManaged: trash.ValueTrue}
	internedManagedAndTrashedLabels = map[string]string{trash.LabelManaged: trash.ValueTrue, trash.LabelTrash: trash.ValueTrue}
	internedTrashedLabels           = map[string]string{trash.LabelTrash: trash.ValueTrue}
	internedSkipLabels              = map[string]string{trash.LabelTrash: trash.ValueSkip}
)

type boundAnnKey struct {
	origPolicy string
	nsUID      string
}

type boundAnnInterner struct {
	m     sync.Map // boundAnnKey -> map[string]string
	count atomic.Int64
}

func (in *boundAnnInterner) get(origPolicy, nsUID string) map[string]string {
	if origPolicy == "" && nsUID == "" {
		return nil
	}
	key := boundAnnKey{origPolicy: origPolicy, nsUID: nsUID}
	if v, ok := in.m.Load(key); ok {
		return v.(map[string]string)
	}
	ann := make(map[string]string, 2)
	if origPolicy != "" {
		ann[trash.AnnotationOriginalReclaimPolicy] = origPolicy
	}
	if nsUID != "" {
		ann[trash.AnnotationNamespaceUID] = nsUID
	}
	if in.count.Load() < maxInternedBoundAnnMaps {
		if actual, loaded := in.m.LoadOrStore(key, ann); loaded {
			return actual.(map[string]string)
		}
		in.count.Add(1)
	}
	return ann
}

var defaultBoundAnnInterner boundAnnInterner

func newNamespaceMeta() *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
	}
}

func newPVCMeta() *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
	}
}

func newStorageClassMeta() *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: "storage.k8s.io/v1", Kind: "StorageClass"},
	}
}

type cacheConfig struct {
	namespaceSelector     labels.Selector
	includeStorageClasses map[string]struct{}
	excludeStorageClasses map[string]struct{}
	excludeNamespaces     map[string]struct{}
}

func (c *cacheConfig) isUnmanagedPVOutOfScope(pv *corev1.PersistentVolume) bool {
	if len(c.excludeStorageClasses) > 0 {
		if _, excluded := c.excludeStorageClasses[pv.Spec.StorageClassName]; excluded {
			return true
		}
	}
	if len(c.includeStorageClasses) > 0 {
		if _, included := c.includeStorageClasses[pv.Spec.StorageClassName]; !included {
			return true
		}
	}
	if len(c.excludeNamespaces) > 0 && pv.Spec.ClaimRef != nil {
		if _, excluded := c.excludeNamespaces[pv.Spec.ClaimRef.Namespace]; excluded {
			return true
		}
	}
	return false
}

// CacheOption customizes CacheOptions.
type CacheOption func(*cacheConfig)

// WithNamespaceSelector preserves Namespace label keys referenced by sel in
// the metadata-only Namespace informer cache.
func WithNamespaceSelector(sel labels.Selector) CacheOption {
	return func(cfg *cacheConfig) {
		cfg.namespaceSelector = sel
	}
}

// WithProtectionScope allows the PV cache transform to strip out-of-scope
// unmanaged PVs to minimal skeletons and exclude them from field indexes.
func WithProtectionScope(includeSC, excludeSC, excludeNS map[string]struct{}) CacheOption {
	return func(cfg *cacheConfig) {
		cfg.includeStorageClasses = includeSC
		cfg.excludeStorageClasses = excludeSC
		cfg.excludeNamespaces = excludeNS
	}
}

// CacheOptions returns controller-runtime cache options tuned for very large
// clusters (10k-100k+ PVs/PVCs):
//   - PersistentVolumeClaim informer uses a server-side trash=skip label
//     selector, caching only the ~0.1% opted-out PVCs (retaining only Name,
//     Namespace, UID, RV, DeletionTimestamp, skip label, and Spec.VolumeName)
//     so ProtectReconciler maps skip-PVCs to PVs in O(1) without IndexPVByClaim.
//   - Namespace and StorageClass informers use metadata-only projection,
//     stripping Spec/Status on the API server before transfer.
//   - PersistentVolume transform interns immutable label/annotation maps and
//     drops unused/out-of-scope fields.
//   - TrashedVolume transform strips Labels, Annotations, Spec.RestoreLabels,
//     Spec.RestoreAnnotations (up to 55 KB/TV), and unused spec fields; live
//     restore metadata is fetched via APIReader only during active restoration.
//   - DefaultUnsafeDisableDeepCopy eliminates per-Get/List DeepCopy overhead
//     because controllers never mutate cached objects.
//   - ReaderFailOnMissingInformer guarantees no accidental full typed PVC,
//     Namespace, or StorageClass informer can start silently.
func CacheOptions(opts ...CacheOption) cache.Options {
	var cfg cacheConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cache.Options{
		DefaultTransform:             stripCommonMetadata,
		DefaultUnsafeDisableDeepCopy: new(true),
		ReaderFailOnMissingInformer:  true,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.PersistentVolume{}: {
				Transform: newPVTransform(cfg),
			},
			&corev1.PersistentVolumeClaim{}: {
				Label:     skipPVCSelector,
				Transform: transformSkipPVC,
			},
			&corev1.Namespace{}: {
				Transform: newNamespaceTransform(cfg.namespaceSelector),
			},
			&storagev1.StorageClass{}: {
				Transform: transformStorageClass,
			},
			&voltrashv1alpha1.TrashedVolume{}: {
				Transform: transformTrashedVolume,
			},
		},
	}
}

func stripCommonMetadata(obj any) (any, error) {
	if m, ok := obj.(metav1.Object); ok {
		if m.GetManagedFields() != nil {
			m.SetManagedFields(nil)
		}
		m.SetFinalizers(nil)
		m.SetOwnerReferences(nil)
		m.SetGenerateName("")
		m.SetGeneration(0)
		m.SetCreationTimestamp(metav1.Time{})
	}
	return obj, nil
}

func keepPVLabels(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	managed := in[trash.LabelManaged]
	trashed := in[trash.LabelTrash]
	if managed == "" && trashed == "" {
		return nil
	}
	if managed == trash.ValueTrue && trashed == "" {
		return internedManagedLabels
	}
	if managed == trash.ValueTrue && trashed == trash.ValueTrue {
		return internedManagedAndTrashedLabels
	}
	if managed == "" && trashed == trash.ValueTrue {
		return internedTrashedLabels
	}
	out := make(map[string]string, 2)
	if managed != "" {
		out[trash.LabelManaged] = managed
	}
	if trashed != "" {
		out[trash.LabelTrash] = trashed
	}
	return out
}

func keepPVAnnotations(in map[string]string, bound bool) map[string]string {
	if len(in) == 0 {
		return nil
	}
	if bound {
		origPolicy := in[trash.AnnotationOriginalReclaimPolicy]
		nsUID := in[trash.AnnotationNamespaceUID]
		// Bound PVs transiently carrying trash markers (right before finishRestore)
		// still need trashed-volume annotations to delete the owning TrashedVolume.
		if in[trash.AnnotationTrashedVolume] == "" && in[trash.AnnotationTrashedVolumeUID] == "" && in[trash.AnnotationPurging] == "" {
			return defaultBoundAnnInterner.get(origPolicy, nsUID)
		}
	}
	var out map[string]string
	for _, k := range [...]string{
		trash.AnnotationOriginalReclaimPolicy,
		trash.AnnotationNamespaceUID,
		trash.AnnotationTrashedAt,
		trash.AnnotationExpireAt,
		trash.AnnotationTrashedVolume,
		trash.AnnotationTrashedVolumeUID,
		trash.AnnotationClaimUID,
		trash.AnnotationPurging,
	} {
		if v := in[k]; v != "" {
			if out == nil {
				out = make(map[string]string, 4)
			}
			out[k] = v
		}
	}
	return out
}

func keepSkipLabel(in map[string]string) map[string]string {
	if in[trash.LabelTrash] == trash.ValueSkip {
		return internedSkipLabels
	}
	return nil
}

func newPVTransform(cfg cacheConfig) func(any) (any, error) {
	return func(obj any) (any, error) {
		return transformPVWithConfig(obj, &cfg)
	}
}

func transformPV(obj any) (any, error) {
	return transformPVWithConfig(obj, nil)
}

func transformPVWithConfig(obj any, cfg *cacheConfig) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok {
		return obj, nil
	}

	phase := pv.Status.Phase
	policy := pv.Spec.PersistentVolumeReclaimPolicy
	keptLabels := keepPVLabels(pv.Labels)
	managed := trash.IsManaged(keptLabels)

	pv.Status = corev1.PersistentVolumeStatus{Phase: phase}

	// Unmanaged static/non-Delete/out-of-scope PVs are never acted on; retain
	// only the bare minimum needed by predicates and identity checks.
	if !managed && (phase != corev1.VolumeBound ||
		policy != corev1.PersistentVolumeReclaimDelete ||
		(cfg != nil && cfg.isUnmanagedPVOutOfScope(pv))) {
		pv.UID = ""
		pv.Labels = nil
		pv.Annotations = nil
		pv.Spec = corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: policy,
		}
		return pv, nil
	}

	pv.Labels = keptLabels
	pv.Annotations = keepPVAnnotations(pv.Annotations, phase == corev1.VolumeBound)

	var claimRef *corev1.ObjectReference
	if ref := pv.Spec.ClaimRef; ref != nil {
		claimRef = &corev1.ObjectReference{
			Namespace: ref.Namespace,
			Name:      ref.Name,
			UID:       ref.UID,
		}
		if phase != corev1.VolumeBound {
			claimRef.ResourceVersion = ref.ResourceVersion
		}
	}

	// Bound PVs never need UID or storage sizing/modes while Bound; keep
	// StorageClassName for accurate managed-volume metrics and wait for the full
	// object delivered when a PV transitions to Released.
	if phase == corev1.VolumeBound {
		pv.UID = ""
		pv.Spec = corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: policy,
			StorageClassName:              pv.Spec.StorageClassName,
			ClaimRef:                      claimRef,
		}
		return pv, nil
	}

	var capacity corev1.ResourceList
	if q, ok := pv.Spec.Capacity[corev1.ResourceStorage]; ok {
		capacity = corev1.ResourceList{corev1.ResourceStorage: q}
	}
	pv.Spec = corev1.PersistentVolumeSpec{
		Capacity:                      capacity,
		AccessModes:                   pv.Spec.AccessModes,
		PersistentVolumeReclaimPolicy: policy,
		StorageClassName:              pv.Spec.StorageClassName,
		VolumeMode:                    pv.Spec.VolumeMode,
		ClaimRef:                      claimRef,
	}
	return pv, nil
}

func transformSkipPVC(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	if m, ok := obj.(metav1.Object); ok {
		m.SetLabels(keepSkipLabel(m.GetLabels()))
		m.SetAnnotations(nil)
	}
	if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok {
		// Retain only Spec.VolumeName so ProtectReconciler resolves skip-PVCs to
		// their backing PV in O(1) without maintaining IndexPVByClaim across 100k PVs.
		pvc.Spec = corev1.PersistentVolumeClaimSpec{
			VolumeName: pvc.Spec.VolumeName,
		}
		pvc.Status = corev1.PersistentVolumeClaimStatus{}
	}
	return obj, nil
}

func keepNamespaceAnnotations(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	var out map[string]string
	for _, k := range [...]string{
		trash.AnnotationRetention,
		trash.AnnotationMaxTrashedVolumes,
		trash.AnnotationMaxTrashedBytes,
	} {
		if v := in[k]; v != "" {
			if out == nil {
				out = make(map[string]string, 4)
			}
			out[k] = v
		}
	}
	// Preserve allow-purge whenever the key is present (even if empty) so
	// invalid values always fail closed.
	if v, ok := in[trash.AnnotationAllowPurge]; ok {
		if out == nil {
			out = make(map[string]string, 1)
		}
		out[trash.AnnotationAllowPurge] = v
	}
	return out
}

func newNamespaceTransform(nsSelector labels.Selector) func(any) (any, error) {
	hasSelector := nsSelector != nil && !nsSelector.Empty()
	var selectorKeys []string
	selectable := true
	if hasSelector {
		var reqs labels.Requirements
		reqs, selectable = nsSelector.Requirements()
		if selectable {
			seen := make(map[string]struct{}, len(reqs))
			selectorKeys = make([]string, 0, len(reqs))
			for _, req := range reqs {
				k := req.Key()
				if _, ok := seen[k]; !ok {
					seen[k] = struct{}{}
					selectorKeys = append(selectorKeys, k)
				}
			}
		}
	}
	return func(obj any) (any, error) {
		obj, _ = stripCommonMetadata(obj)
		if m, ok := obj.(metav1.Object); ok {
			inLabels := m.GetLabels()
			switch {
			case !hasSelector:
				m.SetLabels(keepSkipLabel(inLabels))
			case !selectable:
				m.SetLabels(maps.Clone(inLabels))
			default:
				var keptLabels map[string]string
				if inLabels[trash.LabelTrash] == trash.ValueSkip {
					keptLabels = map[string]string{trash.LabelTrash: trash.ValueSkip}
				}
				for _, k := range selectorKeys {
					if v, exists := inLabels[k]; exists {
						if keptLabels == nil {
							keptLabels = make(map[string]string, len(selectorKeys)+1)
						}
						keptLabels[k] = v
					}
				}
				m.SetLabels(keptLabels)
			}
			m.SetAnnotations(keepNamespaceAnnotations(m.GetAnnotations()))
		}
		if ns, ok := obj.(*corev1.Namespace); ok {
			ns.Spec = corev1.NamespaceSpec{}
			ns.Status = corev1.NamespaceStatus{}
		}
		return obj, nil
	}
}

func transformStorageClass(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	if m, ok := obj.(metav1.Object); ok {
		m.SetLabels(keepSkipLabel(m.GetLabels()))
		var keptAnn map[string]string
		if v := m.GetAnnotations()[trash.AnnotationRetention]; v != "" {
			keptAnn = map[string]string{trash.AnnotationRetention: v}
		}
		m.SetAnnotations(keptAnn)
	}
	if sc, ok := obj.(*storagev1.StorageClass); ok {
		sc.Provisioner = ""
		sc.Parameters = nil
		sc.ReclaimPolicy = nil
		sc.MountOptions = nil
		sc.AllowVolumeExpansion = nil
		sc.VolumeBindingMode = nil
		sc.AllowedTopologies = nil
	}
	return obj, nil
}

// transformTrashedVolume strips user labels, annotations, and up to ~55 KB of
// spec.restoreLabels/restoreAnnotations (plus static display-only spec fields)
// to prevent tenant-triggered OOM DoS in large clusters. Live restore metadata is
// read via APIReader only when actively creating a restored PVC.
func transformTrashedVolume(obj any) (any, error) {
	var gen int64
	if tv, ok := obj.(*voltrashv1alpha1.TrashedVolume); ok {
		gen = tv.Generation
	}
	obj, _ = stripCommonMetadata(obj)
	if tv, ok := obj.(*voltrashv1alpha1.TrashedVolume); ok {
		tv.Generation = gen
		tv.Labels = nil
		tv.Annotations = nil
		tv.Spec = voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        tv.Spec.ClaimName,
			VolumeName:       tv.Spec.VolumeName,
			TrashedAt:        tv.Spec.TrashedAt,
			ExpireAt:         tv.Spec.ExpireAt,
			Restore:          tv.Spec.Restore,
			RestoreClaimName: tv.Spec.RestoreClaimName,
			Purge:            tv.Spec.Purge,
			ExtendUntil:      tv.Spec.ExtendUntil,
		}
	}
	return obj, nil
}

func isIndexableBoundPV(pv *corev1.PersistentVolume) bool {
	if pv.Status.Phase != corev1.VolumeBound || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" || pv.Spec.ClaimRef.Name == "" {
		return false
	}
	return trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete
}

// IndexPVByClaimNamespaceFunc indexes Bound managed/Delete PVs by claim namespace.
func IndexPVByClaimNamespaceFunc(o client.Object) []string {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !isIndexableBoundPV(pv) {
		return nil
	}
	return []string{pv.Spec.ClaimRef.Namespace}
}

// IndexPVByStorageClassFunc indexes Bound managed/Delete PVs by storageClassName.
func IndexPVByStorageClassFunc(o client.Object) []string {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !isIndexableBoundPV(pv) || pv.Spec.StorageClassName == "" {
		return nil
	}
	return []string{pv.Spec.StorageClassName}
}

// IndexPVByTrashedNamespaceFunc indexes managed non-Bound trashed PVs by claim namespace.
func IndexPVByTrashedNamespaceFunc(o client.Object) []string {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !pv.DeletionTimestamp.IsZero() || pv.Status.Phase == corev1.VolumeBound || !trash.IsManaged(pv.Labels) || !trash.IsTrashed(pv.Labels) {
		return nil
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return nil
	}
	return []string{pv.Spec.ClaimRef.Namespace}
}

func registerPVIndexes(
	ctx context.Context,
	k8sCache cache.Cache,
	fieldIndexer client.FieldIndexer,
	indexers map[string]client.IndexerFunc,
) (toolscache.Indexer, error) {
	if k8sCache != nil {
		inf, err := k8sCache.GetInformer(ctx, &corev1.PersistentVolume{})
		if err != nil {
			return nil, err
		}
		if si, ok := inf.(toolscache.SharedIndexInformer); ok {
			existing := si.GetIndexer().GetIndexers()
			missing := make(toolscache.Indexers, len(indexers))
			for name, fn := range indexers {
				if _, exists := existing[name]; exists {
					continue
				}
				indexFn := fn
				missing[name] = func(obj any) ([]string, error) {
					co, ok := obj.(client.Object)
					if !ok {
						return nil, nil
					}
					return indexFn(co), nil
				}
			}
			if len(missing) > 0 {
				if err := si.AddIndexers(missing); err != nil {
					return nil, err
				}
			}
			return si.GetIndexer(), nil
		}
	}
	for name, fn := range indexers {
		if err := fieldIndexer.IndexField(ctx, &corev1.PersistentVolume{}, name, fn); err != nil {
			return nil, err
		}
	}
	return nil, nil
}
