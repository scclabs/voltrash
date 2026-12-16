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
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	orphanRecoveryMinExpiryBuffer = 15 * time.Minute
	orphanRecoveryFallbackView    = "orphan-recovery"
	rollbackCleanupTimeout        = 10 * time.Second
)

var recoverOrphanScope = flagScope{kube: true}

type pvRecoveryPatch struct {
	Metadata pvRecoveryMetadata `json:"metadata"`
	Spec     pvRecoverySpec     `json:"spec"`
}

type pvRecoveryMetadata struct {
	ResourceVersion string             `json:"resourceVersion,omitempty"`
	UID             types.UID          `json:"uid,omitempty"`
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
	var rawLabels []string
	var rawAnnotations []string
	var force bool
	var yes bool
	var wait bool
	var timeout time.Duration

	fs := newSubcommandFlagSet(cmdRecoverOrphan, &opts, recoverOrphanScope)
	fs.StringVar(&toNamespace, "to-namespace", "", "Target namespace to recover the PV into (required)")
	fs.StringVar(&claimName, "claim-name", "", "Target PVC name (defaults to pv.spec.claimRef.name)")
	fs.StringArrayVar(&rawLabels, flagLabel, nil, "Label k=v to apply to the recovered PVC (repeatable)")
	fs.StringArrayVar(&rawAnnotations, flagAnnotation, nil, "Annotation k=v to apply to the recovered PVC (repeatable)")
	fs.BoolVar(&force, "force", false, "Bypass orphan verification check (dangerous: may take over an active trashed volume)")
	fs.BoolVarP(&yes, flagYes, "y", false, "Skip interactive confirmation prompt for cross-namespace or --force recovery")
	fs.BoolVar(&wait, flagWait, false, "Wait until the PVC and PV become Bound")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for PV/PVC binding")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printRecoverOrphanUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdRecoverOrphan, opts, recoverOrphanScope); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) != 1 {
		return errors.New("recover-orphan requires exactly one <pv-name> argument")
	}
	if toNamespace == "" {
		return errors.New("--to-namespace is required")
	}
	if err := validateNamespaceName(toNamespace); err != nil {
		return err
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

	pv, targetNS, resolvedClaim, supersededTV, err := validateOrphanRecovery(ctx, c, pvName, toNamespace, claimName, force)
	if err != nil {
		return err
	}

	origNS := ""
	if pv.Spec.ClaimRef != nil {
		origNS = pv.Spec.ClaimRef.Namespace
	}
	crossNS := origNS != targetNS.Name
	if !yes && (force || crossNS) {
		lines := []string{
			"WARNING: Cluster-admin orphan recovery will rebind persistent storage:",
			fmt.Sprintf("  pv/%s  original=%s/%s  ->  target=%s/%s",
				pv.Name, valueOrDash(origNS), valueOrDash(claimRefName(pv)), targetNS.Name, resolvedClaim),
		}
		if crossNS {
			lines = append(lines, "  CAUTION: Cross-namespace recovery exposes original tenant data to target namespace "+targetNS.Name+".")
		}
		if force {
			lines = append(lines, "  CAUTION: --force bypasses orphan verification and may take over an active trashed volume.")
		}
		if err := confirmPrompt(a.In, a.Err, lines, "Proceed with orphan recovery?"); err != nil {
			return err
		}
	}

	pvcSpec := buildRecoveredPVC(pv, targetNS.Name, resolvedClaim, pvcLabels, pvcAnnotations)
	createdPVC, err := c.CreatePVC(ctx, targetNS.Name, pvcSpec)
	if err != nil {
		return fmt.Errorf("create persistentvolumeclaim %s/%s: %w", targetNS.Name, resolvedClaim, err)
	}

	if err := a.patchPVForOrphanRecovery(ctx, c, pv, targetNS, createdPVC); err != nil {
		a.rollbackUnboundPVC(ctx, c, createdPVC)
		return fmt.Errorf("patch persistentvolume %s: %w", pv.Name, err)
	}
	if supersededTV != nil {
		a.cleanupSupersededTrashedVolume(ctx, c, supersededTV)
	}

	if !wait {
		_, err := fmt.Fprintf(a.Out, "Initiated orphan recovery of pv/%s to %s/%s\n", pv.Name, targetNS.Name, resolvedClaim)
		return err
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForOrphanBind(waitCtx, c, pv.Name, targetNS.Name, resolvedClaim, createdPVC.UID); err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Recovered orphan pv/%s to bound pvc %s/%s\n", pv.Name, targetNS.Name, resolvedClaim)
	return err
}

func claimRefName(pv *corev1.PersistentVolume) string {
	if pv.Spec.ClaimRef == nil {
		return ""
	}
	return pv.Spec.ClaimRef.Name
}

func validateOrphanRecovery(
	ctx context.Context,
	c Client,
	pvName, toNamespace, claimName string,
	force bool,
) (*corev1.PersistentVolume, *corev1.Namespace, string, *voltrashv1alpha1.TrashedVolume, error) {
	pv, err := c.GetPV(ctx, pvName)
	if err != nil {
		return nil, nil, "", nil, fmt.Errorf("get persistentvolume %s: %w", pvName, err)
	}
	if !pv.DeletionTimestamp.IsZero() {
		return nil, nil, "", nil, fmt.Errorf("pv/%s is being deleted", pv.Name)
	}
	if pv.Status.Phase != corev1.VolumeReleased {
		return nil, nil, "", nil, fmt.Errorf("pv/%s must be in Released phase (current phase: %s)", pv.Name, pv.Status.Phase)
	}
	if !trash.IsManaged(pv.Labels) {
		return nil, nil, "", nil, fmt.Errorf("pv/%s is not managed by voltrash (missing %s=%s)", pv.Name, trash.LabelManaged, trash.ValueTrue)
	}
	if !trash.IsTrashed(pv.Labels) {
		return nil, nil, "", nil, fmt.Errorf("pv/%s is not marked as trashed (missing %s=%s)", pv.Name, trash.LabelTrash, trash.ValueTrue)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		return nil, nil, "", nil, fmt.Errorf("pv/%s reclaim policy must be Retain (current: %s)", pv.Name, pv.Spec.PersistentVolumeReclaimPolicy)
	}
	capQty, ok := pv.Spec.Capacity[corev1.ResourceStorage]
	if !ok || capQty.Sign() <= 0 {
		return nil, nil, "", nil, fmt.Errorf("pv/%s has no positive storage capacity", pv.Name)
	}
	if len(pv.Spec.AccessModes) == 0 {
		return nil, nil, "", nil, fmt.Errorf("pv/%s has no accessModes", pv.Name)
	}

	if claimName == "" {
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Name == "" {
			return nil, nil, "", nil, fmt.Errorf("--claim-name is required because pv/%s has no spec.claimRef.name", pv.Name)
		}
		claimName = pv.Spec.ClaimRef.Name
	}
	if err := validateClaimName(claimName); err != nil {
		return nil, nil, "", nil, err
	}

	targetNS, err := c.GetNamespace(ctx, toNamespace)
	if err != nil {
		return nil, nil, "", nil, fmt.Errorf("get target namespace %s: %w", toNamespace, err)
	}
	if !targetNS.DeletionTimestamp.IsZero() {
		return nil, nil, "", nil, fmt.Errorf("target namespace %s is terminating", toNamespace)
	}
	if targetNS.UID == "" {
		return nil, nil, "", nil, fmt.Errorf("target namespace %s has no UID", toNamespace)
	}

	if _, err := c.GetPVC(ctx, toNamespace, claimName); err == nil {
		return nil, nil, "", nil, fmt.Errorf("target persistentvolumeclaim %s/%s already exists", toNamespace, claimName)
	} else if !apierrors.IsNotFound(err) {
		return nil, nil, "", nil, fmt.Errorf("check target persistentvolumeclaim %s/%s: %w", toNamespace, claimName, err)
	}

	isOrphan, activeTV, orphanErr := inspectPVOrphan(ctx, c, pv, targetNS)
	if !force {
		if orphanErr != nil {
			return nil, nil, "", nil, fmt.Errorf("verify orphan status of pv/%s: %w", pv.Name, orphanErr)
		}
		if !isOrphan {
			if activeTV != nil {
				return nil, nil, "", nil, fmt.Errorf(
					"pv/%s is not orphaned (active trashedvolume %s/%s exists); use 'kubectl voltrash restore' or pass --force to override",
					pv.Name, activeTV.Namespace, activeTV.Name)
			}
			return nil, nil, "", nil, fmt.Errorf("pv/%s is not orphaned; pass --force to override", pv.Name)
		}
	}
	var supersededTV *voltrashv1alpha1.TrashedVolume
	if force && orphanErr == nil && !isOrphan && activeTV != nil {
		supersededTV = activeTV
	}

	return pv, targetNS, claimName, supersededTV, nil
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
func (a *App) patchPVForOrphanRecovery(
	ctx context.Context,
	c Client,
	pv *corev1.PersistentVolume,
	targetNS *corev1.Namespace,
	pvc *corev1.PersistentVolumeClaim,
) error {
	ann := map[string]*string{
		trash.AnnotationNamespaceUID:     new(string(targetNS.UID)),
		trash.AnnotationTrashedVolume:    new(orphanRecoveryFallbackView),
		trash.AnnotationTrashedVolumeUID: new(string(trash.AbandonedUID)),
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
			UID:             pv.UID,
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
	_, err = c.PatchPV(ctx, pv.Name, patchBytes)
	return err
}

func (a *App) rollbackUnboundPVC(ctx context.Context, c Client, pvc *corev1.PersistentVolumeClaim) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackCleanupTimeout)
	defer cancel()

	var deleteOpts metav1.DeleteOptions
	if pvc.UID != "" || pvc.ResourceVersion != "" {
		pre := &metav1.Preconditions{}
		if pvc.UID != "" {
			uid := pvc.UID
			pre.UID = &uid
		}
		if pvc.ResourceVersion != "" {
			rv := pvc.ResourceVersion
			pre.ResourceVersion = &rv
		}
		deleteOpts.Preconditions = pre
	}
	if err := c.DeletePVC(cleanupCtx, pvc.Namespace, pvc.Name, deleteOpts); err != nil && !apierrors.IsNotFound(err) {
		_, _ = fmt.Fprintf(a.Err, "Warning: failed to roll back unbound pvc %s/%s: %v\n", pvc.Namespace, pvc.Name, err)
	}
}

func (a *App) cleanupSupersededTrashedVolume(ctx context.Context, c Client, tv *voltrashv1alpha1.TrashedVolume) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackCleanupTimeout)
	defer cancel()

	var deleteOpts metav1.DeleteOptions
	if tv.UID != "" {
		uid := tv.UID
		deleteOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	if err := c.DeleteTrashedVolume(cleanupCtx, tv.Namespace, tv.Name, deleteOpts); err != nil && !apierrors.IsNotFound(err) {
		_, _ = fmt.Fprintf(a.Err, "Warning: failed to delete superseded trashedvolume %s/%s: %v\n", tv.Namespace, tv.Name, err)
	}
}

func (a *App) waitForOrphanBind(
	ctx context.Context,
	c Client,
	pvName, targetNS, claimName string,
	pvcUID types.UID,
) error {
	pvcFieldSel := fields.OneTermEqualSelector("metadata.name", claimName).String()
	evalPVC := func(pvc *corev1.PersistentVolumeClaim) (bool, error) {
		if pvcUID != "" && pvc.UID != pvcUID {
			return false, fmt.Errorf("target persistentvolumeclaim %s/%s was recreated with different UID %q (expected %s)",
				targetNS, claimName, pvc.UID, pvcUID)
		}
		if pvc.Status.Phase != corev1.ClaimBound {
			return false, nil
		}
		if pvc.Spec.VolumeName != pvName {
			return false, fmt.Errorf("target persistentvolumeclaim %s/%s bound to unexpected volume %q (expected %s)",
				targetNS, claimName, pvc.Spec.VolumeName, pvName)
		}
		return true, nil
	}

	// Phase 1: watch PVC until ClaimBound (avoids hanging when PV becomes Bound before PVC).
	err := watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			pvc, getErr := c.GetPVC(checkCtx, targetNS, claimName)
			if getErr != nil {
				if apierrors.IsNotFound(getErr) {
					return false, "", fmt.Errorf("target persistentvolumeclaim %s/%s was deleted while waiting to bind", targetNS, claimName)
				}
				return false, "", getErr
			}
			done, evalErr := evalPVC(pvc)
			return done, pvc.ResourceVersion, evalErr
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchPVC(watchCtx, targetNS, metav1.ListOptions{
				FieldSelector:   pvcFieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return false, fmt.Errorf("target persistentvolumeclaim %s/%s was deleted while waiting to bind", targetNS, claimName)
			}
			pvc, ok := ev.Object.(*corev1.PersistentVolumeClaim)
			if !ok {
				return false, nil
			}
			return evalPVC(pvc)
		},
	)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("timed out waiting for pv/%s and pvc %s/%s to become Bound", pvName, targetNS, claimName)
		}
		return err
	}

	// Phase 2: watch PV until VolumeBound with strictly matching ClaimRef.
	pvFieldSel := fields.OneTermEqualSelector("metadata.name", pvName).String()
	evalPV := func(curPV *corev1.PersistentVolume) (bool, error) {
		if curPV.Status.Phase != corev1.VolumeBound {
			return false, nil
		}
		if curPV.Spec.ClaimRef == nil ||
			curPV.Spec.ClaimRef.Namespace != targetNS ||
			curPV.Spec.ClaimRef.Name != claimName ||
			(pvcUID != "" && curPV.Spec.ClaimRef.UID != pvcUID) {
			return false, fmt.Errorf("pv/%s bound to unexpected claim %v", pvName, curPV.Spec.ClaimRef)
		}
		return true, nil
	}

	err = watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			curPV, getErr := c.GetPV(checkCtx, pvName)
			if getErr != nil {
				return false, "", getErr
			}
			done, evalErr := evalPV(curPV)
			return done, curPV.ResourceVersion, evalErr
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchPV(watchCtx, metav1.ListOptions{
				FieldSelector:   pvFieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return false, fmt.Errorf("pv/%s was deleted while waiting to bind", pvName)
			}
			curPV, ok := ev.Object.(*corev1.PersistentVolume)
			if !ok {
				return false, nil
			}
			return evalPV(curPV)
		},
	)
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
  -y, --yes                  Skip interactive confirmation prompt for cross-namespace or --force recovery
      --wait                 Wait until both PVC and PV become Bound
      --timeout duration     Wait timeout (default 60s)
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
