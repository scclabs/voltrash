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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func (a *App) runRestore(ctx context.Context, opts GlobalOptions, args []string) error {
	var asName string
	var rawLabels stringSliceFlag
	var rawAnnotations stringSliceFlag
	var wait bool
	var timeout time.Duration

	fs := flag.NewFlagSet(cmdRestore, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindGlobalFlags(fs, &opts)
	fs.StringVar(&asName, "as", "", "Restore to a new PersistentVolumeClaim name")
	fs.Var(&rawLabels, flagLabel, "Label k=v to apply to the restored PVC (repeatable)")
	fs.Var(&rawAnnotations, flagAnnotation, "Annotation k=v to apply to the restored PVC (repeatable)")
	fs.BoolVar(&wait, flagWait, false, "Wait until the TrashedVolume is cleaned up and the target PVC is Bound")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for restoration")

	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printRestoreUsage()
		}
		return err
	}
	if opts.AllNamespaces {
		return errors.New("--all-namespaces is not supported for restore")
	}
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

	tv := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tvName}, tv); err != nil {
		return fmt.Errorf(errFmtGetTrashedVolume, ns, tvName, err)
	}
	if tv.Spec.Purge {
		return fmt.Errorf("cannot restore trashedvolume %s/%s: purge is already requested", ns, tvName)
	}

	effectiveRestoreName := tv.Spec.RestoreClaimName
	if asName != "" {
		effectiveRestoreName = asName
	}
	targetClaim := trash.RestoreTarget(tv.Spec.ClaimName, effectiveRestoreName)

	specPatch := map[string]any{
		cmdRestore: true,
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
	patchBytes, err := json.Marshal(map[string]any{jsonFieldSpec: specPatch})
	if err != nil {
		return err
	}

	patched := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: tvName},
	}
	if err := c.Patch(ctx, patched, client.RawPatch(types.MergePatchType, patchBytes)); err != nil {
		return fmt.Errorf(errFmtPatchTrashedVolume, ns, tvName, err)
	}

	if !wait {
		_, err := fmt.Fprintf(a.Out, "Requested restore of trashedvolume %s/%s to pvc/%s\n", ns, tvName, targetClaim)
		return err
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForRestore(waitCtx, c, ns, tvName, targetClaim, asName, tv.Spec.VolumeName, patched.Generation); err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Restored trashedvolume %s/%s to pvc/%s (volume %s)\n", ns, tvName, targetClaim, tv.Spec.VolumeName)
	return err
}

func (a *App) waitForRestore(
	ctx context.Context,
	c client.Client,
	ns, tvName, targetClaim, explicitAs, expectedPV string,
	patchedGen int64,
) error {
	tvKey := types.NamespacedName{Namespace: ns, Name: tvName}
	pvcKey := types.NamespacedName{Namespace: ns, Name: targetClaim}

	err := pollUntil(ctx, a.pollInterval(), func(pollCtx context.Context) (bool, error) {
		curTV := &voltrashv1alpha1.TrashedVolume{}
		getErr := c.Get(pollCtx, tvKey, curTV)
		if getErr == nil {
			if patchedGen > 0 && curTV.Status.ObservedGeneration > 0 && curTV.Status.ObservedGeneration < patchedGen {
				return false, nil
			}
			switch curTV.Status.Phase {
			case voltrashv1alpha1.TrashedVolumePhaseRestoreConflict:
				if explicitAs != "" && curTV.Status.RestoreClaimName != "" && curTV.Status.RestoreClaimName != explicitAs {
					return false, nil
				}
				return false, fmt.Errorf("restore conflict for trashedvolume %s/%s: %s", ns, tvName, curTV.Status.Message)
			case voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid:
				return false, fmt.Errorf("restore invalid for trashedvolume %s/%s: %s", ns, tvName, curTV.Status.Message)
			default:
				return false, nil
			}
		}
		if !apierrors.IsNotFound(getErr) {
			return false, getErr
		}

		pvc := &corev1.PersistentVolumeClaim{}
		if pvcErr := c.Get(pollCtx, pvcKey, pvc); pvcErr != nil {
			if apierrors.IsNotFound(pvcErr) {
				return false, nil
			}
			return false, pvcErr
		}
		if pvc.Status.Phase != corev1.ClaimBound {
			return false, nil
		}
		if expectedPV != "" && pvc.Spec.VolumeName != "" && pvc.Spec.VolumeName != expectedPV {
			return false, fmt.Errorf("pvc %s/%s bound to unexpected volume %s (expected %s)",
				ns, targetClaim, pvc.Spec.VolumeName, expectedPV)
		}
		return true, nil
	})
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
