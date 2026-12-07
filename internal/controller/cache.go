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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	// IndexPVByClaim indexes Bound managed/Delete PersistentVolumes by
	// "<claimNamespace>/<claimName>" for O(1) lookup when a skip-labeled PVC
	// changes.
	IndexPVByClaim = "voltrash.pv.claim"

	// IndexPVByClaimNamespace indexes Bound managed/Delete PersistentVolumes by
	// claim namespace for O(1) lookup when a Namespace's trash=skip label changes.
	IndexPVByClaimNamespace = "voltrash.pv.claimNamespace"
)

var skipPVCSelector = labels.SelectorFromSet(labels.Set{
	trash.LabelTrash: trash.ValueSkip,
})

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

// CacheOptions returns controller-runtime cache options tuned for very large
// clusters (10k-100k+ PVs/PVCs):
//   - PersistentVolumeClaim informer uses a server-side trash=skip label
//     selector and metadata-only projection, avoiding caching 99.9%+ of PVCs.
//   - Namespace informer uses metadata-only projection, stripping Spec/Status
//     on the API server before transfer.
//   - PersistentVolume and TrashedVolume transforms strip all unused metadata,
//     labels, annotations, and spec/status fields (and drop storage spec fields
//     on Bound/static PVs).
//   - DefaultUnsafeDisableDeepCopy eliminates per-Get/List DeepCopy overhead
//     because controllers never mutate cached objects (all PV writes use raw
//     merge patches to fresh targets).
//   - ReaderFailOnMissingInformer guarantees no accidental full typed PVC or
//     Namespace informer can start silently.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform:             stripCommonMetadata,
		DefaultUnsafeDisableDeepCopy: new(true),
		ReaderFailOnMissingInformer:  true,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.PersistentVolume{}: {
				Transform: transformPV,
			},
			&corev1.PersistentVolumeClaim{}: {
				Label:     skipPVCSelector,
				Transform: transformSkipPVC,
			},
			&corev1.Namespace{}: {
				Transform: transformNamespace,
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
	out := make(map[string]string, 2)
	if managed != "" {
		out[trash.LabelManaged] = managed
	}
	if trashed != "" {
		out[trash.LabelTrash] = trashed
	}
	return out
}

func keepPVAnnotations(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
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
	if v := in[trash.LabelTrash]; v == trash.ValueSkip {
		return map[string]string{trash.LabelTrash: v}
	}
	return nil
}

func transformPV(obj any) (any, error) {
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

	// Unmanaged static/non-Delete PVs are never acted on; retain only the bare
	// minimum needed by predicates and identity checks.
	if !managed && (phase != corev1.VolumeBound || policy != corev1.PersistentVolumeReclaimDelete) {
		pv.UID = ""
		pv.Labels = nil
		pv.Annotations = nil
		pv.Spec = corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: policy,
		}
		return pv, nil
	}

	pv.Labels = keptLabels
	pv.Annotations = keepPVAnnotations(pv.Annotations)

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
		pvc.Spec = corev1.PersistentVolumeClaimSpec{}
		pvc.Status = corev1.PersistentVolumeClaimStatus{}
	}
	return obj, nil
}

func transformNamespace(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	if m, ok := obj.(metav1.Object); ok {
		m.SetLabels(keepSkipLabel(m.GetLabels()))
		var keptAnn map[string]string
		if v := m.GetAnnotations()[trash.AnnotationRetention]; v != "" {
			keptAnn = map[string]string{trash.AnnotationRetention: v}
		}
		m.SetAnnotations(keptAnn)
	}
	if ns, ok := obj.(*corev1.Namespace); ok {
		ns.Spec = corev1.NamespaceSpec{}
		ns.Status = corev1.NamespaceStatus{}
	}
	return obj, nil
}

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
	}
	return obj, nil
}

func isIndexableBoundPV(pv *corev1.PersistentVolume) bool {
	if pv.Status.Phase != corev1.VolumeBound || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" || pv.Spec.ClaimRef.Name == "" {
		return false
	}
	return trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete
}

// IndexPVByClaimFunc indexes Bound managed/Delete PVs by "<claimNamespace>/<claimName>".
func IndexPVByClaimFunc(o client.Object) []string {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !isIndexableBoundPV(pv) {
		return nil
	}
	return []string{pv.Spec.ClaimRef.Namespace + "/" + pv.Spec.ClaimRef.Name}
}

// IndexPVByClaimNamespaceFunc indexes Bound managed/Delete PVs by claim namespace.
func IndexPVByClaimNamespaceFunc(o client.Object) []string {
	pv, ok := o.(*corev1.PersistentVolume)
	if !ok || !isIndexableBoundPV(pv) {
		return nil
	}
	return []string{pv.Spec.ClaimRef.Namespace}
}

// SetupFieldIndexes registers all O(1) field indexes used by voltrash controllers.
func SetupFieldIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &corev1.PersistentVolume{}, IndexPVByClaim, IndexPVByClaimFunc); err != nil {
		return err
	}
	return indexer.IndexField(ctx, &corev1.PersistentVolume{}, IndexPVByClaimNamespace, IndexPVByClaimNamespaceFunc)
}
