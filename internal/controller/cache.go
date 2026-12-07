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
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	// IndexTrashedVolumeRestoreTarget indexes restoring TrashedVolumes by
	// target claim name (scoped by namespace in controller-runtime cache) for
	// O(1) lookup on PVC deletion.
	IndexTrashedVolumeRestoreTarget = "voltrash.restoreTarget"

	// IndexPVCRestoredFrom indexes restored PVCs by TrashedVolume name
	// (scoped by namespace in controller-runtime cache) for O(1) stale-claim cleanup.
	IndexPVCRestoredFrom = "voltrash.restoredFrom"

	annotationPrefix = "voltrash.scclabs.dev/"
)

// CacheOptions returns controller-runtime cache options tuned for large
// clusters (10k-100k PVs/PVCs) by stripping ManagedFields, last-applied
// annotations, and heavy unused PV/PVC/Namespace fields from informer memory.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: stripCommonMetadata,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.PersistentVolume{}: {
				Transform: transformPV,
			},
			&corev1.PersistentVolumeClaim{}: {
				Transform: transformPVC,
			},
			&corev1.Namespace{}: {
				Transform: transformNamespace,
			},
			&voltrashv1alpha1.TrashedVolume{}: {
				Transform: stripCommonMetadata,
			},
		},
	}
}

func stripCommonMetadata(obj any) (any, error) {
	if m, ok := obj.(metav1.Object); ok {
		m.SetManagedFields(nil)
		if ann := m.GetAnnotations(); ann != nil {
			delete(ann, corev1.LastAppliedConfigAnnotation)
		}
	}
	return obj, nil
}

func transformPV(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok {
		return obj, nil
	}
	pv.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{}
	pv.Spec.NodeAffinity = nil
	pv.Spec.MountOptions = nil
	pv.Status = corev1.PersistentVolumeStatus{
		Phase: pv.Status.Phase,
	}
	return pv, nil
}

func keepVoltrashAnnotations(annotations map[string]string) map[string]string {
	if len(annotations) == 0 {
		return nil
	}
	var kept map[string]string
	for k, v := range annotations {
		if strings.HasPrefix(k, annotationPrefix) {
			if kept == nil {
				kept = make(map[string]string, 2)
			}
			kept[k] = v
		}
	}
	return kept
}

func transformPVC(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return obj, nil
	}
	pvc.Annotations = keepVoltrashAnnotations(pvc.Annotations)
	pvc.Spec = corev1.PersistentVolumeClaimSpec{
		VolumeName: pvc.Spec.VolumeName,
	}
	pvc.Status = corev1.PersistentVolumeClaimStatus{
		Phase: pvc.Status.Phase,
	}
	return pvc, nil
}

func transformNamespace(obj any) (any, error) {
	obj, _ = stripCommonMetadata(obj)
	ns, ok := obj.(*corev1.Namespace)
	if !ok {
		return obj, nil
	}
	ns.Annotations = keepVoltrashAnnotations(ns.Annotations)
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{}
	return ns, nil
}

// IndexTVRestoreTargetFunc extracts the field index key for restoring TrashedVolumes.
func IndexTVRestoreTargetFunc(o client.Object) []string {
	tv, ok := o.(*voltrashv1alpha1.TrashedVolume)
	if !ok || !tv.Spec.Restore || tv.Spec.VolumeName == "" || !tv.DeletionTimestamp.IsZero() {
		return nil
	}
	target := trash.RestoreTarget(tv.Spec.ClaimName, tv.Spec.RestoreClaimName)
	if target == "" {
		return nil
	}
	return []string{target}
}

// IndexPVCRestoredFromFunc extracts the field index key for restored PVCs.
func IndexPVCRestoredFromFunc(o client.Object) []string {
	pvc, ok := o.(*corev1.PersistentVolumeClaim)
	if !ok {
		return nil
	}
	from := pvc.Annotations[trash.AnnotationRestoredFrom]
	if from == "" {
		return nil
	}
	return []string{from}
}

// SetupFieldIndexes registers all O(1) field indexes used by voltrash controllers.
func SetupFieldIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &voltrashv1alpha1.TrashedVolume{}, IndexTrashedVolumeRestoreTarget, IndexTVRestoreTargetFunc); err != nil {
		return err
	}
	return indexer.IndexField(ctx, &corev1.PersistentVolumeClaim{}, IndexPVCRestoredFrom, IndexPVCRestoredFromFunc)
}
