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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/voltrash/internal/trash"
)

const (
	orphanRecoveryMinExpiryBuffer = 15 * time.Minute
	orphanRecoveryFallbackView    = "orphan-recovery"
)

type pvRecoveryPatch struct {
	Metadata pvRecoveryMetadata `json:"metadata"`
	Spec     pvRecoverySpec     `json:"spec"`
}

type pvRecoveryMetadata struct {
	ResourceVersion string             `json:"resourceVersion,omitempty"`
	Annotations     map[string]*string `json:"annotations"`
}

type pvRecoverySpec struct {
	ClaimRef pvRecoveryClaimRef `json:"claimRef"`
}

type pvRecoveryClaimRef struct {
	APIVersion      string     `json:"apiVersion"`
	Kind            string     `json:"kind"`
	Namespace       string     `json:"namespace"`
	Name            string     `json:"name"`
	UID             *types.UID `json:"uid"`
	ResourceVersion *string    `json:"resourceVersion"`
}

func (a *App) runRecoverOrphan(ctx context.Context, opts GlobalOptions, args []string) error {
	var toNamespace string
	var claimName string
	var rawLabels stringSliceFlag
	var rawAnnotations stringSliceFlag
	var force bool
	var wait bool
	var timeout time.Duration

	fs := flag.NewFlagSet(cmdRecoverOrphan, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindGlobalFlags(fs, &opts)
	fs.StringVar(&toNamespace, "to-namespace", "", "Target namespace to recover the PV into (required)")
	fs.StringVar(&claimName, "claim-name", "", "Target PVC name (defaults to pv.spec.claimRef.name)")
	fs.Var(&rawLabels, flagLabel, "Label k=v to apply to the recovered PVC (repeatable)")
	fs.Var(&rawAnnotations, flagAnnotation, "Annotation k=v to apply to the recovered PVC (repeatable)")
	fs.BoolVar(&force, "force", false, "Bypass orphan verification check (dangerous: may take over an active trashed volume)")
	fs.BoolVar(&wait, flagWait, false, "Wait until the PVC and PV become Bound")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for PV/PVC binding")

	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printRecoverOrphanUsage()
		}
		return err
	}
	if len(pos) != 1 {
		return errors.New("recover-orphan requires exactly one <pv-name> argument")
	}
	if toNamespace == "" {
		return errors.New("--to-namespace is required")
	}
	if err := validatePositiveTimeout(timeout); err != nil {
		return err
	}
	if claimName != "" {
		if err := validateClaimName(claimName); err != nil {
			return err
		}
	}
	pvcLabels, err := parseMetadataEntries(rawLabels, true)
	if err != nil {
		return err
	}
	pvcAnnotations, err := parseMetadataEntries(rawAnnotations, false)
	if err != nil {
		return err
	}

	c, _, err := a.getClient(opts)
	if err != nil {
		return err
	}
	pvName := pos[0]

	pv, targetNS, resolvedClaim, err := validateOrphanRecovery(ctx, c, pvName, toNamespace, claimName, force)
	if err != nil {
		return err
	}

	pvc := buildRecoveredPVC(pv, targetNS.Name, resolvedClaim, pvcLabels, pvcAnnotations)
	if err := c.Create(ctx, pvc); err != nil {
		return fmt.Errorf("create persistentvolumeclaim %s/%s: %w", targetNS.Name, resolvedClaim, err)
	}

	if err := a.patchPVForOrphanRecovery(ctx, c, pv, targetNS, pvc); err != nil {
		a.rollbackUnboundPVC(ctx, c, pvc)
		return fmt.Errorf("patch persistentvolume %s: %w", pv.Name, err)
	}

	if !wait {
		_, err := fmt.Fprintf(a.Out, "Initiated orphan recovery of pv/%s to %s/%s\n", pv.Name, targetNS.Name, resolvedClaim)
		return err
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForOrphanBind(waitCtx, c, pv.Name, targetNS.Name, resolvedClaim); err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Recovered orphan pv/%s to bound pvc %s/%s\n", pv.Name, targetNS.Name, resolvedClaim)
	return err
}

func validateOrphanRecovery(
	ctx context.Context,
	c client.Client,
	pvName, toNamespace, claimName string,
	force bool,
) (*corev1.PersistentVolume, *corev1.Namespace, string, error) {
	pv := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: pvName}, pv); err != nil {
		return nil, nil, "", fmt.Errorf("get persistentvolume %s: %w", pvName, err)
	}
	if !pv.DeletionTimestamp.IsZero() {
		return nil, nil, "", fmt.Errorf("pv/%s is being deleted", pv.Name)
	}
	if pv.Status.Phase != corev1.VolumeReleased {
		return nil, nil, "", fmt.Errorf("pv/%s must be in Released phase (current phase: %s)", pv.Name, pv.Status.Phase)
	}
	if !trash.IsManaged(pv.Labels) {
		return nil, nil, "", fmt.Errorf("pv/%s is not managed by voltrash (missing %s=%s)", pv.Name, trash.LabelManaged, trash.ValueTrue)
	}
	if !trash.IsTrashed(pv.Labels) {
		return nil, nil, "", fmt.Errorf("pv/%s is not marked as trashed (missing %s=%s)", pv.Name, trash.LabelTrash, trash.ValueTrue)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		return nil, nil, "", fmt.Errorf("pv/%s reclaim policy must be Retain (current: %s)", pv.Name, pv.Spec.PersistentVolumeReclaimPolicy)
	}
	if _, ok := pv.Spec.Capacity[corev1.ResourceStorage]; !ok {
		return nil, nil, "", fmt.Errorf("pv/%s has no storage capacity", pv.Name)
	}

	if claimName == "" {
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Name == "" {
			return nil, nil, "", fmt.Errorf("--claim-name is required because pv/%s has no spec.claimRef.name", pv.Name)
		}
		claimName = pv.Spec.ClaimRef.Name
	}
	if err := validateClaimName(claimName); err != nil {
		return nil, nil, "", err
	}

	targetNS := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: toNamespace}, targetNS); err != nil {
		return nil, nil, "", fmt.Errorf("get target namespace %s: %w", toNamespace, err)
	}
	if !targetNS.DeletionTimestamp.IsZero() {
		return nil, nil, "", fmt.Errorf("target namespace %s is terminating", toNamespace)
	}
	if targetNS.UID == "" {
		return nil, nil, "", fmt.Errorf("target namespace %s has no UID", toNamespace)
	}

	existingPVC := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: toNamespace, Name: claimName}, existingPVC); err == nil {
		return nil, nil, "", fmt.Errorf("target persistentvolumeclaim %s/%s already exists", toNamespace, claimName)
	} else if !apierrors.IsNotFound(err) {
		return nil, nil, "", fmt.Errorf("check target persistentvolumeclaim %s/%s: %w", toNamespace, claimName, err)
	}

	if !force {
		isOrphan, activeTV, err := inspectPVOrphan(ctx, c, pv)
		if err != nil {
			return nil, nil, "", fmt.Errorf("verify orphan status of pv/%s: %w", pv.Name, err)
		}
		if !isOrphan {
			if activeTV != nil {
				return nil, nil, "", fmt.Errorf(
					"pv/%s is not orphaned (active trashedvolume %s/%s exists); use 'kubectl voltrash restore' or pass --force to override",
					pv.Name, activeTV.Namespace, activeTV.Name)
			}
			return nil, nil, "", fmt.Errorf("pv/%s is not orphaned; pass --force to override", pv.Name)
		}
	}

	return pv, targetNS, claimName, nil
}

func buildRecoveredPVC(
	pv *corev1.PersistentVolume,
	targetNS, claimName string,
	userLabels, userAnnotations map[string]string,
) *corev1.PersistentVolumeClaim {
	capacity := pv.Spec.Capacity[corev1.ResourceStorage]

	ann := make(map[string]string, len(userAnnotations)+1)
	maps.Copy(ann, userAnnotations)
	ann[trash.AnnotationRestoredFrom] = pv.Name

	var lbl map[string]string
	if len(userLabels) > 0 {
		lbl = maps.Clone(userLabels)
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        claimName,
			Namespace:   targetNS,
			Labels:      lbl,
			Annotations: ann,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      slices.Clone(pv.Spec.AccessModes),
			StorageClassName: new(pv.Spec.StorageClassName),
			VolumeName:       pv.Name,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: capacity.DeepCopy(),
				},
			},
		},
	}
	if pv.Spec.VolumeMode != nil {
		pvc.Spec.VolumeMode = new(*pv.Spec.VolumeMode)
	}
	return pvc
}

// patchPVForOrphanRecovery atomically re-points a Released trashed PV to the
// newly created target PVC using an optimistic ResourceVersion merge patch.
//
// Crucially, it keeps managed=true, Retain, trash=true, a non-empty
// trashed-volume marker, trashed-volume-uid=AbandonedUID, a future expire-at,
// and pins claimRef.uid to the newly created PVC UID. Keeping trash=true and
// trashed-volume non-empty prevents TrashReconciler from treating the still-
// Released PV as a fresh trash intake (which would create a bogus TrashedVolume
// or trigger quota eviction/reclamation) before kube-controller-manager
// transitions the PV to Bound. Once Bound, TrashReconciler.finishRestore clears
// the trash markers automatically while keeping Retain protection intact.
func (a *App) patchPVForOrphanRecovery(
	ctx context.Context,
	c client.Client,
	pv *corev1.PersistentVolume,
	targetNS *corev1.Namespace,
	pvc *corev1.PersistentVolumeClaim,
) error {
	ann := map[string]*string{
		trash.AnnotationNamespaceUID:     new(string(targetNS.UID)),
		trash.AnnotationTrashedVolumeUID: new(string(trash.AbandonedUID)),
	}
	if pv.Annotations[trash.AnnotationTrashedVolume] == "" {
		ann[trash.AnnotationTrashedVolume] = new(orphanRecoveryFallbackView)
	}
	if pvc.UID != "" {
		ann[trash.AnnotationClaimUID] = new(string(pvc.UID))
	}

	minExpire := a.now().UTC().Add(orphanRecoveryMinExpiryBuffer).Truncate(time.Second)
	if curExpire, ok := trash.ExpireAtFrom(pv.Annotations); !ok || curExpire.Before(minExpire) {
		ann[trash.AnnotationExpireAt] = new(minExpire.Format(time.RFC3339))
	}

	var claimUID *types.UID
	if pvc.UID != "" {
		claimUID = new(pvc.UID)
	}

	patch := pvRecoveryPatch{
		Metadata: pvRecoveryMetadata{
			ResourceVersion: pv.ResourceVersion,
			Annotations:     ann,
		},
		Spec: pvRecoverySpec{
			ClaimRef: pvRecoveryClaimRef{
				APIVersion:      "v1",
				Kind:            "PersistentVolumeClaim",
				Namespace:       pvc.Namespace,
				Name:            pvc.Name,
				UID:             claimUID,
				ResourceVersion: nil,
			},
		},
	}
	patchBytes, err := json.Marshal(&patch)
	if err != nil {
		return err
	}
	target := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pv.Name},
	}
	return c.Patch(ctx, target, client.RawPatch(types.MergePatchType, patchBytes))
}

func (a *App) rollbackUnboundPVC(ctx context.Context, c client.Client, pvc *corev1.PersistentVolumeClaim) {
	var deleteOpts []client.DeleteOption
	if pvc.UID != "" {
		deleteOpts = append(deleteOpts, client.Preconditions{UID: new(pvc.UID)})
	}
	if err := c.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: pvc.Namespace, Name: pvc.Name},
	}, deleteOpts...); err != nil && !apierrors.IsNotFound(err) {
		_, _ = fmt.Fprintf(a.Err, "Warning: failed to roll back unbound pvc %s/%s: %v\n", pvc.Namespace, pvc.Name, err)
	}
}

func (a *App) waitForOrphanBind(ctx context.Context, c client.Client, pvName, targetNS, claimName string) error {
	pvcKey := types.NamespacedName{Namespace: targetNS, Name: claimName}
	pvKey := types.NamespacedName{Name: pvName}

	err := pollUntil(ctx, a.pollInterval(), func(pollCtx context.Context) (bool, error) {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := c.Get(pollCtx, pvcKey, pvc); err != nil {
			if apierrors.IsNotFound(err) {
				return false, fmt.Errorf("target persistentvolumeclaim %s/%s was deleted while waiting to bind", targetNS, claimName)
			}
			return false, err
		}
		pv := &corev1.PersistentVolume{}
		if err := c.Get(pollCtx, pvKey, pv); err != nil {
			return false, err
		}
		if pvc.Status.Phase != corev1.ClaimBound || pv.Status.Phase != corev1.VolumeBound {
			return false, nil
		}
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != targetNS || pv.Spec.ClaimRef.Name != claimName {
			return false, fmt.Errorf("pv/%s bound to unexpected claim %v", pvName, pv.Spec.ClaimRef)
		}
		return true, nil
	})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timed out waiting for pv/%s and pvc %s/%s to become Bound", pvName, targetNS, claimName)
	}
	return err
}

func (a *App) printRecoverOrphanUsage() error {
	const usage = `Safely recover an orphaned Released trashed PersistentVolume into a target namespace (cluster-admin).

Usage:
  kubectl voltrash recover-orphan <pv-name> --to-namespace <ns> [flags]

Flags:
      --to-namespace string  Target namespace to create the recovered PVC in (required)
      --claim-name string    Target PVC name (defaults to pv.spec.claimRef.name)
      --label k=v            Label to apply to the recovered PVC (repeatable)
      --annotation k=v       Annotation to apply to the recovered PVC (repeatable)
      --force                Bypass orphan check (use only when intentionally taking over a trashed PV)
      --wait                 Wait until both PVC and PV become Bound
      --timeout duration     Wait timeout (default 60s)
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
