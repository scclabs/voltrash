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

package cli

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

// OrphanVolume describes a trashed PersistentVolume without an active authentic TrashedVolume.
type OrphanVolume struct {
	PV            string `json:"pv"`
	OrigNamespace string `json:"origNamespace"`
	OrigClaim     string `json:"origClaim"`
	Capacity      string `json:"capacity"`
	StorageClass  string `json:"storageClass"`
	Phase         string `json:"phase"`
	Remaining     string `json:"remaining"`
	Expires       string `json:"expires"`
	Reason        string `json:"reason"`
	TrashedAt     string `json:"trashedAt,omitempty"`
	TrashedVolume string `json:"trashedVolume,omitempty"`
	NamespaceUID  string `json:"namespaceUID,omitempty"`
}

// OrphanVolumeList is the machine-readable wrapper for `list --orphans -o json|yaml`.
type OrphanVolumeList struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Items      []OrphanVolume `json:"items"`
}

type slimTV struct {
	uid        types.UID
	volumeName string
	deleting   bool
}

// classifyOrphanPV delegates to the shared trash.ClassifyOrphan contract so CLI,
// metrics, and TrashReconciler agree on every orphan edge case.
func classifyOrphanPV(pv *corev1.PersistentVolume, liveNSUID types.UID, nsExists, nsDeleting bool, tv *slimTV) (string, bool) {
	if !pv.DeletionTimestamp.IsZero() {
		return "", false
	}
	in := trash.OrphanCheckInput{
		PVName:            pv.Name,
		PVPhase:           pv.Status.Phase,
		PVLabels:          pv.Labels,
		PVAnnotations:     pv.Annotations,
		LiveNamespaceUID:  liveNSUID,
		NamespaceExists:   nsExists,
		NamespaceDeleting: nsDeleting,
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		in.NamespaceExists = false
	}
	if tv != nil {
		in.TVExists = true
		in.LiveTVUID = tv.uid
		in.TVDeleting = tv.deleting
		in.TVVolumeName = tv.volumeName
	}
	reason, isOrphan := trash.ClassifyOrphan(in)
	return string(reason), isOrphan
}

// inspectPVOrphan performs minimal O(1) lookups to determine whether a single
// trashed PV is orphaned, reusing knownNS when origNS matches targetNS and
// skipping TrashedVolume GETs when namespace or PV annotations already decide it.
func inspectPVOrphan(
	ctx context.Context,
	c Client,
	pv *corev1.PersistentVolume,
	knownNS *corev1.Namespace,
) (bool, *voltrashv1alpha1.TrashedVolume, error) {
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		_, isOrphan := classifyOrphanPV(pv, "", false, false, nil)
		return isOrphan, nil, nil
	}

	origNSName := pv.Spec.ClaimRef.Namespace
	var ns *corev1.Namespace
	if knownNS != nil && knownNS.Name == origNSName {
		ns = knownNS
	} else {
		nsObj, err := c.GetNamespace(ctx, origNSName)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, nil, err
		}
		if err == nil {
			ns = nsObj
		}
	}

	nsExists := ns != nil
	var liveNSUID types.UID
	var nsDeleting bool
	if ns != nil {
		liveNSUID = ns.UID
		nsDeleting = !ns.DeletionTimestamp.IsZero()
	}

	// Fast path: if namespace is missing/terminating/recreated (or PV lacks
	// namespace-uid) or PV tvUID is empty/AbandonedUID, no TrashedVolume GET is needed.
	origNSUID := types.UID(pv.Annotations[trash.AnnotationNamespaceUID])
	tvUID := types.UID(pv.Annotations[trash.AnnotationTrashedVolumeUID])
	if !nsExists || nsDeleting || origNSUID == "" || liveNSUID != origNSUID || tvUID == "" || tvUID == trash.AbandonedUID {
		_, isOrphan := classifyOrphanPV(pv, liveNSUID, nsExists, nsDeleting, nil)
		return isOrphan, nil, nil
	}

	var tv *voltrashv1alpha1.TrashedVolume
	var stv *slimTV
	if tvName := pv.Annotations[trash.AnnotationTrashedVolume]; tvName != "" {
		tvObj, err := c.GetTrashedVolume(ctx, origNSName, tvName)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, nil, err
		}
		if err == nil {
			tv = tvObj
			stv = &slimTV{
				uid:        tv.UID,
				volumeName: tv.Spec.VolumeName,
				deleting:   !tv.DeletionTimestamp.IsZero(),
			}
		}
	}
	_, isOrphan := classifyOrphanPV(pv, liveNSUID, nsExists, nsDeleting, stv)
	return isOrphan, tv, nil
}

func buildOrphanVolume(pv *corev1.PersistentVolume, reason string, now time.Time) OrphanVolume {
	var origNS, origClaim string
	if pv.Spec.ClaimRef != nil {
		origNS = pv.Spec.ClaimRef.Namespace
		origClaim = pv.Spec.ClaimRef.Name
	}
	var capStr string
	if q, ok := pv.Spec.Capacity[corev1.ResourceStorage]; ok {
		capStr = q.String()
	}
	expireAt, _ := trash.ExpireAtFrom(pv.Annotations)
	trashedAt, _ := trash.TrashedAtFrom(pv.Annotations)

	return OrphanVolume{
		PV:            pv.Name,
		OrigNamespace: origNS,
		OrigClaim:     origClaim,
		Capacity:      capStr,
		StorageClass:  pv.Spec.StorageClassName,
		Phase:         string(pv.Status.Phase),
		Remaining:     formatRemaining(expireAt, now),
		Expires:       formatRFC3339(expireAt),
		Reason:        reason,
		TrashedAt:     formatRFC3339(trashedAt),
		TrashedVolume: pv.Annotations[trash.AnnotationTrashedVolume],
		NamespaceUID:  pv.Annotations[trash.AnnotationNamespaceUID],
	}
}
