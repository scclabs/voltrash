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
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/scclabs/voltrash/internal/trash"
)

var hardDeleteScope = flagScope{kube: true, namespace: true}

func (a *App) runHardDelete(ctx context.Context, opts GlobalOptions, args []string) error {
	var timeout time.Duration
	var yes bool

	fs := newSubcommandFlagSet(cmdHardDelete, &opts, hardDeleteScope)
	fs.DurationVar(&timeout, flagTimeout, 30*time.Second, "Timeout waiting for voltrash to unmanage the backing PV")
	fs.BoolVarP(&yes, flagYes, "y", false, "Skip interactive confirmation prompt")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printHardDeleteUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdHardDelete, opts, hardDeleteScope); err != nil {
		return err
	}
	pos := fs.Args()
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

	pvc, err := c.GetPVC(ctx, ns, pvcName)
	if err != nil {
		return fmt.Errorf("get persistentvolumeclaim %s/%s: %w", ns, pvcName, err)
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return fmt.Errorf("persistentvolumeclaim %s/%s is already terminating", ns, pvcName)
	}

	// Inspect the backing PV BEFORE prompting so permission errors fail early
	// and Retain volumes are explicitly disclosed in the confirmation prompt.
	pvName := pvc.Spec.VolumeName
	pv, nativeUnmanagedRetain, expectedOrigPolicy, origPolicyKnown, err := inspectBackingPVForHardDelete(ctx, c, ns, pvcName, pvName, pvc.UID)
	if err != nil {
		return err
	}
	boundPVName := ""
	if pv != nil {
		boundPVName = pvName
	}

	if !yes {
		if err := a.confirmHardDelete(pvc, pv, boundPVName, nativeUnmanagedRetain, expectedOrigPolicy, origPolicyKnown); err != nil {
			return err
		}
	} else {
		if nativeUnmanagedRetain || (pv != nil && origPolicyKnown && expectedOrigPolicy == corev1.PersistentVolumeReclaimRetain) {
			_, _ = fmt.Fprintf(a.Err, "NOTE: pv/%s has original reclaim policy Retain; underlying storage will be retained, not deleted.\n", boundPVName)
		}
		if pv != nil && !nativeUnmanagedRetain && !origPolicyKnown {
			_, _ = fmt.Fprintf(a.Err, "WARNING: pv/%s original reclaim policy annotation %s is missing or unrecognized; assuming Retain, so underlying storage will be retained, not deleted.\n",
				boundPVName, trash.AnnotationOriginalReclaimPolicy)
		}
	}

	// Label the PVC with trash=skip (guarded by RV+UID so a Pending->Bound or
	// delete+recreate race fails with 409 Conflict instead of bypassing safety).
	if boundPVName != "" {
		pvc, err = a.unprotectBackingPV(ctx, c, pvc, pv, boundPVName, nativeUnmanagedRetain, expectedOrigPolicy, timeout)
		if err != nil {
			return err
		}
	}

	if err := c.DeletePVC(ctx, ns, pvcName, buildHardDeleteOptions(pvc, boundPVName)); err != nil {
		return fmt.Errorf("delete persistentvolumeclaim %s/%s: %w", ns, pvcName, err)
	}

	if boundPVName != "" {
		_, err = fmt.Fprintf(a.Out, "Hard-deleted persistentvolumeclaim %s/%s (volume %s)\n", ns, pvcName, boundPVName)
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Hard-deleted persistentvolumeclaim %s/%s\n", ns, pvcName)
	return err
}

func inspectBackingPVForHardDelete(
	ctx context.Context,
	c Client,
	ns, pvcName, pvName string,
	pvcUID types.UID,
) (*corev1.PersistentVolume, bool, corev1.PersistentVolumeReclaimPolicy, bool, error) {
	if pvName == "" {
		return nil, false, "", true, nil
	}
	pvObj, pvErr := c.GetPV(ctx, pvName)
	if pvErr != nil {
		if apierrors.IsNotFound(pvErr) {
			return nil, false, "", true, nil
		}
		if apierrors.IsForbidden(pvErr) {
			return nil, false, "", true, fmt.Errorf(
				"get persistentvolume %s: %w (hard-delete requires get/watch permission on PersistentVolume to verify safe unprotection; "+
					"namespace-only fallback: kubectl -n %s label pvc %s %s=%s, wait for unprotection, then delete the PVC)",
				pvName, pvErr, ns, pvcName, trash.LabelTrash, trash.ValueSkip)
		}
		return nil, false, "", true, fmt.Errorf("get persistentvolume %s: %w", pvName, pvErr)
	}
	// Verify ClaimRef identity so an unbound/Pending PVC referencing another
	// PVC's volumeName never waits on an unrelated PV and keeps RV preconditions.
	if pvObj.Spec.ClaimRef == nil ||
		pvObj.Spec.ClaimRef.Namespace != ns ||
		pvObj.Spec.ClaimRef.Name != pvcName ||
		(pvcUID != "" && pvObj.Spec.ClaimRef.UID != pvcUID) {
		return nil, false, "", true, nil
	}
	managed := trash.IsManaged(pvObj.Labels)
	nativeUnmanagedRetain := !managed &&
		pvObj.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain
	expectedPolicy := pvObj.Spec.PersistentVolumeReclaimPolicy
	// A managed PV's recorded original policy drives both the confirmation
	// disclosure and the unprotection wait. Fail safe: if the annotation is
	// missing or unrecognized we assume Retain (never Delete), so hard-delete is
	// never presented as destroying storage when that cannot be proven, and the
	// wait matches the controller's conservative Retain restore.
	origPolicyKnown := true
	if managed {
		expectedPolicy, origPolicyKnown = trash.KnownOriginalReclaimPolicy(pvObj.Annotations)
	}
	return pvObj, nativeUnmanagedRetain, expectedPolicy, origPolicyKnown, nil
}

func (a *App) confirmHardDelete(
	pvc *corev1.PersistentVolumeClaim,
	pv *corev1.PersistentVolume,
	pvName string,
	nativeUnmanagedRetain bool,
	expectedOrigPolicy corev1.PersistentVolumeReclaimPolicy,
	origPolicyKnown bool,
) error {
	capStr := dashPlaceholder
	if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok {
		capStr = q.String()
	}
	lines := []string{
		"WARNING: Hard-deleting this PersistentVolumeClaim bypasses the voltrash recycle bin:",
		fmt.Sprintf("  %s/%s  phase=%s  volume=%s  capacity=%s",
			pvc.Namespace, pvc.Name, valueOrDash(string(pvc.Status.Phase)), valueOrDash(pvName), capStr),
	}
	if nativeUnmanagedRetain || (pv != nil && origPolicyKnown && expectedOrigPolicy == corev1.PersistentVolumeReclaimRetain) {
		lines = append(lines, fmt.Sprintf("  NOTE: pv/%s has original reclaim policy Retain; underlying storage will be retained, not deleted.", pvName))
	}
	if pv != nil && !nativeUnmanagedRetain && !origPolicyKnown {
		lines = append(lines, fmt.Sprintf("  WARNING: pv/%s original reclaim policy annotation %s is missing or unrecognized; assuming Retain, so underlying storage will be retained, not deleted.",
			pvName, trash.AnnotationOriginalReclaimPolicy))
	}
	return confirmPrompt(a.In, a.Err, lines, "Proceed with permanent hard-delete?")
}

func buildHardDeleteOptions(pvc *corev1.PersistentVolumeClaim, pvName string) metav1.DeleteOptions {
	if pvc.UID == "" && (pvName != "" || pvc.ResourceVersion == "") {
		return metav1.DeleteOptions{}
	}
	pre := &metav1.Preconditions{}
	if pvc.UID != "" {
		uid := pvc.UID
		pre.UID = &uid
	}
	// When the PVC was unbound/Pending (no backing PV yet), lock RV as well
	// so a concurrent Pending->Bound transition cannot bypass unprotection.
	if pvName == "" && pvc.ResourceVersion != "" {
		rv := pvc.ResourceVersion
		pre.ResourceVersion = &rv
	}
	return metav1.DeleteOptions{Preconditions: pre}
}

func (a *App) unprotectBackingPV(
	ctx context.Context,
	c Client,
	pvc *corev1.PersistentVolumeClaim,
	pv *corev1.PersistentVolume,
	pvName string,
	nativeUnmanagedRetain bool,
	expectedOrigPolicy corev1.PersistentVolumeReclaimPolicy,
	timeout time.Duration,
) (*corev1.PersistentVolumeClaim, error) {
	if !trash.IsSkipped(pvc.Labels) {
		metaPatch := map[string]any{
			"labels": map[string]string{
				trash.LabelTrash: trash.ValueSkip,
			},
		}
		if pvc.ResourceVersion != "" {
			metaPatch["resourceVersion"] = pvc.ResourceVersion
		}
		if pvc.UID != "" {
			metaPatch["uid"] = string(pvc.UID)
		}
		patchBytes, err := json.Marshal(map[string]any{
			jsonFieldMetadata: metaPatch,
		})
		if err != nil {
			return pvc, err
		}
		patched, err := c.PatchPVC(ctx, pvc.Namespace, pvc.Name, patchBytes)
		if err != nil {
			return pvc, fmt.Errorf("label persistentvolumeclaim %s/%s with %s=%s: %w",
				pvc.Namespace, pvc.Name, trash.LabelTrash, trash.ValueSkip, err)
		}
		pvc = patched
	}

	if pv == nil || nativeUnmanagedRetain {
		return pvc, nil
	}

	fieldSel := fields.OneTermEqualSelector("metadata.name", pvName).String()
	isUnprotected := func(curPV *corev1.PersistentVolume) bool {
		if trash.IsManaged(curPV.Labels) {
			return false
		}
		return curPV.Spec.PersistentVolumeReclaimPolicy == expectedOrigPolicy
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := watchOrPoll(
		waitCtx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			curPV, getErr := c.GetPV(checkCtx, pvName)
			if apierrors.IsNotFound(getErr) {
				return true, "", nil
			}
			if getErr != nil {
				return false, "", getErr
			}
			return isUnprotected(curPV), curPV.ResourceVersion, nil
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchPV(watchCtx, metav1.ListOptions{
				FieldSelector:   fieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return true, nil
			}
			curPV, ok := ev.Object.(*corev1.PersistentVolume)
			if !ok {
				return false, nil
			}
			return isUnprotected(curPV), nil
		},
	)
	if errors.Is(err, context.DeadlineExceeded) {
		return pvc, fmt.Errorf("timed out waiting for voltrash to unmanage pv/%s; pvc/%s was not deleted", pvName, pvc.Name)
	}
	return pvc, err
}

func (a *App) printHardDeleteUsage() error {
	const usage = `Safely opt a PersistentVolumeClaim out of voltrash and hard-delete it.

Labels the PVC with voltrash.scclabs.dev/trash=skip, waits until the backing PV
is unmanaged and restored to its original reclaim policy (if managed), then
deletes the PVC with UID/ResourceVersion preconditions.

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
