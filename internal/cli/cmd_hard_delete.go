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

	"github.com/scclabs/voltrash/internal/trash"
)

func (a *App) runHardDelete(ctx context.Context, opts GlobalOptions, args []string) error {
	var timeout time.Duration
	var yes bool

	fs := flag.NewFlagSet(cmdHardDelete, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindGlobalFlags(fs, &opts)
	fs.DurationVar(&timeout, flagTimeout, 30*time.Second, "Timeout waiting for voltrash to unmanage the backing PV")
	fs.BoolVar(&yes, flagYes, false, "Skip interactive confirmation prompt")
	fs.BoolVar(&yes, "y", false, "Skip interactive confirmation prompt (shorthand)")

	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printHardDeleteUsage()
		}
		return err
	}
	if opts.AllNamespaces {
		return errors.New("--all-namespaces is not supported for hard-delete")
	}
	if len(pos) != 1 {
		return errors.New("hard-delete requires exactly one <pvc-name> argument")
	}
	if err := validatePositiveTimeout(timeout); err != nil {
		return err
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}
	ns := resolveNamespace(opts, defaultNS)
	pvcName := pos[0]

	pvc := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pvcName}, pvc); err != nil {
		return fmt.Errorf("get persistentvolumeclaim %s/%s: %w", ns, pvcName, err)
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return fmt.Errorf("persistentvolumeclaim %s/%s is already terminating", ns, pvcName)
	}

	if !yes {
		capStr := dashPlaceholder
		if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok {
			capStr = q.String()
		}
		lines := []string{
			"WARNING: Hard-deleting this PersistentVolumeClaim bypasses the voltrash recycle bin:",
			fmt.Sprintf("  %s/%s  phase=%s  volume=%s  capacity=%s",
				ns, pvcName, valueOrDash(string(pvc.Status.Phase)), valueOrDash(pvc.Spec.VolumeName), capStr),
		}
		if err := confirmPrompt(a.In, a.Err, lines, "Proceed with permanent hard-delete?"); err != nil {
			return err
		}
	}

	pvName := pvc.Spec.VolumeName
	if pvc.Status.Phase == corev1.ClaimBound && pvName != "" {
		if err := a.unprotectBackingPV(ctx, c, pvc, pvName, timeout); err != nil {
			return err
		}
	}

	var deleteOpts []client.DeleteOption
	if pvc.UID != "" {
		deleteOpts = append(deleteOpts, client.Preconditions{UID: new(pvc.UID)})
	}
	target := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: pvcName},
	}
	if err := c.Delete(ctx, target, deleteOpts...); err != nil {
		return fmt.Errorf("delete persistentvolumeclaim %s/%s: %w", ns, pvcName, err)
	}

	if pvName != "" {
		_, err = fmt.Fprintf(a.Out, "Hard-deleted persistentvolumeclaim %s/%s (volume %s)\n", ns, pvcName, pvName)
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Hard-deleted persistentvolumeclaim %s/%s\n", ns, pvcName)
	return err
}

func (a *App) unprotectBackingPV(
	ctx context.Context,
	c client.Client,
	pvc *corev1.PersistentVolumeClaim,
	pvName string,
	timeout time.Duration,
) error {
	pv := &corev1.PersistentVolume{}
	pvErr := c.Get(ctx, types.NamespacedName{Name: pvName}, pv)
	if pvErr != nil && !apierrors.IsNotFound(pvErr) {
		return fmt.Errorf("get persistentvolume %s: %w", pvName, pvErr)
	}
	pvExists := pvErr == nil
	nativeUnmanagedRetain := pvExists &&
		!trash.IsManaged(pv.Labels) &&
		pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain

	if !trash.IsSkipped(pvc.Labels) {
		patchBytes, err := json.Marshal(map[string]any{
			"metadata": map[string]any{
				"labels": map[string]string{
					trash.LabelTrash: trash.ValueSkip,
				},
			},
		})
		if err != nil {
			return err
		}
		target := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: pvc.Namespace, Name: pvc.Name},
		}
		if err := c.Patch(ctx, target, client.RawPatch(types.MergePatchType, patchBytes)); err != nil {
			return fmt.Errorf("label persistentvolumeclaim %s/%s with %s=%s: %w",
				pvc.Namespace, pvc.Name, trash.LabelTrash, trash.ValueSkip, err)
		}
	}

	if !pvExists || nativeUnmanagedRetain {
		return nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := pollUntil(waitCtx, a.pollInterval(), func(pollCtx context.Context) (bool, error) {
		curPV := &corev1.PersistentVolume{}
		if err := c.Get(pollCtx, types.NamespacedName{Name: pvName}, curPV); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		return !trash.IsManaged(curPV.Labels) &&
			curPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain, nil
	})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timed out waiting for voltrash to unmanage pv/%s; pvc/%s was not deleted", pvName, pvc.Name)
	}
	return err
}

func (a *App) printHardDeleteUsage() error {
	const usage = `Safely opt a PersistentVolumeClaim out of voltrash and hard-delete it.

Labels the PVC with voltrash.scclabs.dev/trash=skip, waits until the backing PV
is unmanaged and no longer Retain (if managed), then deletes the PVC with a UID
precondition.

Usage:
  kubectl voltrash hard-delete <pvc-name> [flags]

Flags:
  -y, --yes                  Skip interactive confirmation prompt
      --timeout duration     Timeout waiting for PV unprotection (default 30s)
  -n, --namespace string     Kubernetes namespace
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
