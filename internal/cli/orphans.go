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
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	// OrphanReasonNamespaceDeleted indicates the original namespace no longer exists or is terminating.
	OrphanReasonNamespaceDeleted = "NamespaceDeleted"
	// OrphanReasonNamespaceRecreated indicates the original namespace was recreated with a different UID.
	OrphanReasonNamespaceRecreated = "NamespaceRecreated"
	// OrphanReasonViewMissing indicates no authentic active TrashedVolume exists for the PV.
	OrphanReasonViewMissing = "ViewMissing"
	// OrphanReasonAbandoned indicates TrashedVolume creation was permanently abandoned or namespace UID was lost.
	OrphanReasonAbandoned = "Abandoned"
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

// classifyOrphanPV determines whether a trashed PV has no active authentic
// TrashedVolume, matching TrashReconciler.validateRestoreTarget semantics.
func classifyOrphanPV(pv *corev1.PersistentVolume, ns *corev1.Namespace, tv *voltrashv1alpha1.TrashedVolume) (string, bool) {
	if !trash.IsTrashed(pv.Labels) || !pv.DeletionTimestamp.IsZero() || pv.Status.Phase == corev1.VolumeBound {
		return "", false
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace == "" {
		return OrphanReasonAbandoned, true
	}
	if ns == nil || !ns.DeletionTimestamp.IsZero() {
		return OrphanReasonNamespaceDeleted, true
	}
	nsUIDAnn := pv.Annotations[trash.AnnotationNamespaceUID]
	if nsUIDAnn == "" {
		return OrphanReasonAbandoned, true
	}
	if ns.UID == "" || string(ns.UID) != nsUIDAnn {
		return OrphanReasonNamespaceRecreated, true
	}
	tvUID := pv.Annotations[trash.AnnotationTrashedVolumeUID]
	if tvUID == string(trash.AbandonedUID) {
		return OrphanReasonAbandoned, true
	}
	tvName := pv.Annotations[trash.AnnotationTrashedVolume]
	if tvName == "" || tvUID == "" {
		return OrphanReasonViewMissing, true
	}
	if tv == nil || !tv.DeletionTimestamp.IsZero() ||
		tv.Namespace != pv.Spec.ClaimRef.Namespace ||
		tv.Name != tvName ||
		string(tv.UID) != tvUID ||
		tv.Spec.VolumeName != pv.Name {
		return OrphanReasonViewMissing, true
	}
	return "", false
}

// inspectPVOrphan performs O(1) lookups to determine whether a single trashed PV is orphaned.
func inspectPVOrphan(
	ctx context.Context,
	c client.Client,
	pv *corev1.PersistentVolume,
) (bool, *voltrashv1alpha1.TrashedVolume, error) {
	var (
		ns *corev1.Namespace
		tv *voltrashv1alpha1.TrashedVolume
	)
	if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Namespace != "" {
		nsObj := &corev1.Namespace{}
		err := c.Get(ctx, types.NamespacedName{Name: pv.Spec.ClaimRef.Namespace}, nsObj)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, nil, err
		}
		if err == nil {
			ns = nsObj
		}

		if tvName := pv.Annotations[trash.AnnotationTrashedVolume]; tvName != "" && ns != nil {
			tvObj := &voltrashv1alpha1.TrashedVolume{}
			err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: tvName}, tvObj)
			if err != nil && !apierrors.IsNotFound(err) {
				return false, nil, err
			}
			if err == nil {
				tv = tvObj
			}
		}
	}
	_, isOrphan := classifyOrphanPV(pv, ns, tv)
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
