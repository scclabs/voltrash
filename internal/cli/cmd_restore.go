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
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

var restoreScope = flagScope{kube: true, namespace: true}

func (a *App) runRestore(ctx context.Context, opts GlobalOptions, args []string) error {
	var asName string
	var rawLabels []string
	var rawAnnotations []string
	var wait bool
	var timeout time.Duration

	fs := newSubcommandFlagSet(cmdRestore, &opts, restoreScope)
	fs.StringVar(&asName, "as", "", "Restore to a new PersistentVolumeClaim name")
	fs.StringArrayVar(&rawLabels, flagLabel, nil, "Label k=v to apply to the restored PVC (repeatable)")
	fs.StringArrayVar(&rawAnnotations, flagAnnotation, nil, "Annotation k=v to apply to the restored PVC (repeatable)")
	fs.BoolVar(&wait, flagWait, false, "Wait until the TrashedVolume is cleaned up and the target PVC is Bound")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for restoration")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printRestoreUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdRestore, opts, restoreScope); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) != 1 {
		return errors.New("restore requires exactly one <trashed-volume-name> argument")
	}
	if err := validatePositiveTimeout(timeout); err != nil {
		return err
	}
	if asName != "" {
		if err := validateClaimName(asName); err != nil {
			return err
		}
	}
	restoreLabels, err := parseMetadataEntries(rawLabels, true)
	if err != nil {
		return err
	}
	restoreAnnotations, err := parseMetadataEntries(rawAnnotations, false)
	if err != nil {
		return err
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}
	ns := resolveNamespace(opts, defaultNS)
	tvName := pos[0]

	tv, err := c.GetTrashedVolume(ctx, ns, tvName)
	if err != nil {
		return fmt.Errorf(errFmtGetTrashedVolume, ns, tvName, err)
	}
	if tv.Spec.Purge {
		return fmt.Errorf("cannot restore trashedvolume %s/%s: purge is already requested", ns, tvName)
	}

	targetClaim, patchBytes, err := buildRestorePatchBytes(tv, asName, restoreLabels, restoreAnnotations)
	if err != nil {
		return err
	}

	patched, err := c.PatchTrashedVolume(ctx, ns, tvName, patchBytes)
	if err != nil {
		return fmt.Errorf(errFmtPatchTrashedVolume, ns, tvName, err)
	}

	if !wait {
		_, err := fmt.Fprintf(a.Out, "Requested restore of trashedvolume %s/%s to pvc/%s\n", ns, tvName, targetClaim)
		return err
	}

	specEdited := patched.Generation > tv.Generation || asName != "" || len(restoreLabels) > 0 || len(restoreAnnotations) > 0
	skipStaleConflictRV := ""
	if tv.Spec.Restore && asName == "" && patched.Generation == tv.Generation &&
		tv.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreConflict {
		skipStaleConflictRV = patched.ResourceVersion
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForRestore(waitCtx, c, ns, tvName, targetClaim, asName, tv.Spec.VolumeName,
		patched.Generation, specEdited, skipStaleConflictRV); err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Restored trashedvolume %s/%s to pvc/%s (volume %s)\n", ns, tvName, targetClaim, tv.Spec.VolumeName)
	return err
}

func buildRestorePatchBytes(
	tv *voltrashv1alpha1.TrashedVolume,
	asName string,
	restoreLabels, restoreAnnotations map[string]string,
) (string, []byte, error) {
	// Validate combined metadata maps after merge-patch semantics so adding keys
	// onto an existing TrashedVolume cannot exceed CRD property limits.
	if len(restoreLabels) > 0 && len(tv.Spec.RestoreLabels) > 0 {
		merged := maps.Clone(tv.Spec.RestoreLabels)
		maps.Copy(merged, restoreLabels)
		if err := trash.ValidateRestoreLabels(merged); err != nil {
			return "", nil, err
		}
	}
	if len(restoreAnnotations) > 0 && len(tv.Spec.RestoreAnnotations) > 0 {
		merged := maps.Clone(tv.Spec.RestoreAnnotations)
		maps.Copy(merged, restoreAnnotations)
		if err := trash.ValidateRestoreAnnotations(merged); err != nil {
			return "", nil, err
		}
	}

	effectiveRestoreName := tv.Spec.RestoreClaimName
	if asName != "" {
		effectiveRestoreName = asName
	}
	targetClaim := trash.RestoreTarget(tv.Spec.ClaimName, effectiveRestoreName)

	specPatch := map[string]any{
		jsonFieldRestore: true,
	}
	if asName != "" {
		specPatch["restoreClaimName"] = asName
	}
	if len(restoreLabels) > 0 {
		specPatch["restoreLabels"] = restoreLabels
	}
	if len(restoreAnnotations) > 0 {
		specPatch["restoreAnnotations"] = restoreAnnotations
	}
	payload := map[string]any{jsonFieldSpec: specPatch}
	if metaPatch := buildPreconditionMeta(tv.ResourceVersion, tv.UID); metaPatch != nil {
		payload[jsonFieldMetadata] = metaPatch
	}
	patchBytes, err := json.Marshal(payload)
	if err != nil {
		return "", nil, err
	}
	return targetClaim, patchBytes, nil
}

func (a *App) waitForRestore(
	ctx context.Context,
	c Client,
	ns, tvName, targetClaim, explicitAs, expectedPV string,
	patchedGen int64,
	specEdited bool,
	skipStaleConflictRV string,
) error {
	tvFieldSel := fields.OneTermEqualSelector("metadata.name", tvName).String()
	evalTV := func(curTV *voltrashv1alpha1.TrashedVolume) error {
		// Unowned/forged TrashedVolumes freeze ObservedGeneration in RestoreInvalid
		// (with empty Status.RestoreClaimName, anti-amplification); fail fast unless
		// the user edited spec on an owned TrashedVolume whose ObservedGeneration will advance.
		if (!specEdited || curTV.Status.RestoreClaimName == "") &&
			curTV.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
			return fmt.Errorf("restore invalid for trashedvolume %s/%s: %s", ns, tvName, sanitizeTerminal(curTV.Status.Message))
		}
		if patchedGen > 0 && curTV.Status.ObservedGeneration < patchedGen {
			return nil
		}
		switch curTV.Status.Phase {
		case voltrashv1alpha1.TrashedVolumePhaseRestoreConflict:
			if skipStaleConflictRV != "" && curTV.ResourceVersion == skipStaleConflictRV {
				return nil
			}
			if explicitAs != "" && curTV.Status.RestoreClaimName != "" && curTV.Status.RestoreClaimName != explicitAs {
				return nil
			}
			return fmt.Errorf("restore conflict for trashedvolume %s/%s: %s", ns, tvName, sanitizeTerminal(curTV.Status.Message))
		case voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid:
			return fmt.Errorf("restore invalid for trashedvolume %s/%s: %s", ns, tvName, sanitizeTerminal(curTV.Status.Message))
		default:
			return nil
		}
	}

	// Phase 1: wait for TrashedVolume to be deleted after successful restore
	// (or fail fast on RestoreConflict / RestoreInvalid).
	err := watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			curTV, getErr := c.GetTrashedVolume(checkCtx, ns, tvName)
			if apierrors.IsNotFound(getErr) {
				return true, "", nil
			}
			if getErr != nil {
				return false, "", getErr
			}
			if evalErr := evalTV(curTV); evalErr != nil {
				return false, "", evalErr
			}
			return false, curTV.ResourceVersion, nil
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchTrashedVolumes(watchCtx, ns, metav1.ListOptions{
				FieldSelector:   tvFieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return true, nil
			}
			curTV, ok := ev.Object.(*voltrashv1alpha1.TrashedVolume)
			if !ok {
				return false, nil
			}
			if evalErr := evalTV(curTV); evalErr != nil {
				return false, evalErr
			}
			return false, nil
		},
	)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("timed out waiting for trashedvolume %s/%s to restore to pvc/%s", ns, tvName, targetClaim)
		}
		return err
	}

	// Phase 2: verify the target PVC exists and is Bound to the expected PV.
	// TrashReconciler only deletes the TrashedVolume in finishRestore after the
	// restored PVC is created and Bound, so NotFound here means the TrashedVolume
	// was removed without restoring (e.g. purged, expired, or deleted).
	pvcFieldSel := fields.OneTermEqualSelector("metadata.name", targetClaim).String()
	evalPVC := func(pvc *corev1.PersistentVolumeClaim) (bool, error) {
		if pvc.Status.Phase != corev1.ClaimBound {
			return false, nil
		}
		if expectedPV != "" && pvc.Spec.VolumeName != expectedPV {
			return false, fmt.Errorf("pvc %s/%s bound to unexpected volume %q (expected %s)",
				ns, targetClaim, pvc.Spec.VolumeName, expectedPV)
		}
		return true, nil
	}

	err = watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			pvc, pvcErr := c.GetPVC(checkCtx, ns, targetClaim)
			if apierrors.IsNotFound(pvcErr) {
				return false, "", fmt.Errorf("trashedvolume %s/%s was deleted without restoring pvc/%s", ns, tvName, targetClaim)
			}
			if pvcErr != nil {
				return false, "", pvcErr
			}
			done, evalErr := evalPVC(pvc)
			return done, pvc.ResourceVersion, evalErr
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchPVC(watchCtx, ns, metav1.ListOptions{
				FieldSelector:   pvcFieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return false, fmt.Errorf("target pvc %s/%s was deleted while waiting for restore", ns, targetClaim)
			}
			pvc, ok := ev.Object.(*corev1.PersistentVolumeClaim)
			if !ok {
				return false, nil
			}
			return evalPVC(pvc)
		},
	)
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timed out waiting for trashedvolume %s/%s to restore to pvc/%s", ns, tvName, targetClaim)
	}
	return err
}

func (a *App) printRestoreUsage() error {
	const usage = `Restore a TrashedVolume to a PersistentVolumeClaim in the same namespace.

Usage:
  kubectl voltrash restore <trashed-volume-name> [flags]

Flags:
      --as string            Target PVC name (defaults to original spec.claimName)
      --label k=v            Label to apply to the restored PVC (repeatable)
      --annotation k=v       Annotation to apply to the restored PVC (repeatable)
      --wait                 Wait for TrashedVolume cleanup and target PVC to become Bound
      --timeout duration     Wait timeout (default 60s)
  -n, --namespace string     Kubernetes namespace
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
