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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

type purgeTarget struct {
	key        types.NamespacedName
	patchedGen int64
}

func (a *App) runPurge(ctx context.Context, opts GlobalOptions, args []string) error {
	var all bool
	var yes bool
	var wait bool
	var timeout time.Duration

	fs := flag.NewFlagSet(cmdPurge, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindGlobalFlags(fs, &opts)
	fs.BoolVar(&all, "all", false, "Purge all trashed volumes in the target scope")
	fs.BoolVar(&yes, flagYes, false, "Skip interactive confirmation prompt")
	fs.BoolVar(&yes, "y", false, "Skip interactive confirmation prompt (shorthand)")
	fs.BoolVar(&wait, flagWait, false, "Wait until trashed volume(s) are deleted")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for purge completion")

	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printPurgeUsage()
		}
		return err
	}
	if all && len(pos) > 0 {
		return errors.New("cannot specify a trashed-volume name together with --all")
	}
	if !all && len(pos) != 1 {
		return errors.New("purge requires a <trashed-volume-name> argument or --all")
	}
	if !all && opts.AllNamespaces {
		return errors.New("--all-namespaces can only be used together with --all")
	}
	if err := validatePositiveTimeout(timeout); err != nil {
		return err
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}

	targets, err := a.collectPurgeTargets(ctx, c, opts, defaultNS, all, pos)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		_, err := fmt.Fprintln(a.Out, "No purgeable trashed volumes found.")
		return err
	}

	if !yes {
		lines := make([]string, 0, len(targets)+1)
		lines = append(lines, "WARNING: Permanently purging the following trashed volume(s) cannot be undone:")
		for _, tv := range targets {
			lines = append(lines, fmt.Sprintf("  %s/%s  claim=%s  capacity=%s",
				tv.Namespace, tv.Name, valueOrDash(tv.Spec.ClaimName), tv.Spec.Capacity.String()))
		}
		if err := confirmPrompt(a.In, a.Err, lines, "Proceed with permanent purge?"); err != nil {
			return err
		}
	}

	patchBytes, err := json.Marshal(map[string]any{
		jsonFieldSpec: map[string]any{
			cmdPurge: true,
		},
	})
	if err != nil {
		return err
	}

	patched := make([]purgeTarget, 0, len(targets))
	for _, tv := range targets {
		obj := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Namespace: tv.Namespace, Name: tv.Name},
		}
		if err := c.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patchBytes)); err != nil {
			return fmt.Errorf(errFmtPatchTrashedVolume, tv.Namespace, tv.Name, err)
		}
		patched = append(patched, purgeTarget{
			key:        types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name},
			patchedGen: obj.Generation,
		})
		if !wait {
			if _, err := fmt.Fprintf(a.Out, "Requested purge of trashedvolume %s/%s\n", tv.Namespace, tv.Name); err != nil {
				return err
			}
		}
	}

	if !wait {
		return nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForPurge(waitCtx, c, patched); err != nil {
		return err
	}
	if len(patched) == 1 {
		_, err = fmt.Fprintf(a.Out, "Purged trashedvolume %s/%s\n", patched[0].key.Namespace, patched[0].key.Name)
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Purged %d trashed volumes\n", len(patched))
	return err
}

func (a *App) collectPurgeTargets(
	ctx context.Context,
	c client.Client,
	opts GlobalOptions,
	defaultNS string,
	all bool,
	pos []string,
) ([]*voltrashv1alpha1.TrashedVolume, error) {
	if !all {
		ns := resolveNamespace(opts, defaultNS)
		tv := &voltrashv1alpha1.TrashedVolume{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pos[0]}, tv); err != nil {
			return nil, fmt.Errorf(errFmtGetTrashedVolume, ns, pos[0], err)
		}
		if tv.Spec.Restore {
			return nil, fmt.Errorf("cannot purge trashedvolume %s/%s: restore is already in progress", ns, pos[0])
		}
		return []*voltrashv1alpha1.TrashedVolume{tv}, nil
	}

	var listOpts []client.ListOption
	if !opts.AllNamespaces {
		listOpts = append(listOpts, client.InNamespace(resolveNamespace(opts, defaultNS)))
	}
	var tvList voltrashv1alpha1.TrashedVolumeList
	if err := c.List(ctx, &tvList, listOpts...); err != nil {
		return nil, fmt.Errorf("list trashed volumes: %w", err)
	}
	slices.SortFunc(tvList.Items, func(x, y voltrashv1alpha1.TrashedVolume) int {
		if d := cmp.Compare(x.Namespace, y.Namespace); d != 0 {
			return d
		}
		return cmp.Compare(x.Name, y.Name)
	})

	targets := make([]*voltrashv1alpha1.TrashedVolume, 0, len(tvList.Items))
	for i := range tvList.Items {
		tv := &tvList.Items[i]
		if tv.Spec.Restore {
			_, _ = fmt.Fprintf(a.Err, "Skipping trashedvolume %s/%s: restore is already in progress\n", tv.Namespace, tv.Name)
			continue
		}
		targets = append(targets, tv)
	}
	return targets, nil
}

func (a *App) waitForPurge(ctx context.Context, c client.Client, targets []purgeTarget) error {
	pending := slices.Clone(targets)
	err := pollUntil(ctx, a.pollInterval(), func(pollCtx context.Context) (bool, error) {
		remaining := pending[:0]
		for _, target := range pending {
			curTV := &voltrashv1alpha1.TrashedVolume{}
			getErr := c.Get(pollCtx, target.key, curTV)
			if apierrors.IsNotFound(getErr) {
				continue
			}
			if getErr != nil {
				return false, getErr
			}
			if target.patchedGen > 0 && curTV.Status.ObservedGeneration > 0 && curTV.Status.ObservedGeneration < target.patchedGen {
				remaining = append(remaining, target)
				continue
			}
			switch curTV.Status.Phase {
			case voltrashv1alpha1.TrashedVolumePhasePurgeDisabled:
				return false, fmt.Errorf("purge disabled for trashedvolume %s/%s: %s",
					target.key.Namespace, target.key.Name, curTV.Status.Message)
			case voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid:
				return false, fmt.Errorf("purge rejected for trashedvolume %s/%s: %s",
					target.key.Namespace, target.key.Name, curTV.Status.Message)
			default:
				remaining = append(remaining, target)
			}
		}
		pending = remaining
		return len(pending) == 0, nil
	})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timed out waiting for %d trashed volume(s) to purge", len(pending))
	}
	return err
}

func (a *App) printPurgeUsage() error {
	const usage = `Permanently purge one or all TrashedVolumes before expiration.

Usage:
  kubectl voltrash purge <trashed-volume-name> [flags]
  kubectl voltrash purge --all [flags]

Flags:
      --all                  Purge all trashed volumes in the namespace (or all namespaces with -A)
  -y, --yes                  Skip interactive confirmation prompt
      --wait                 Wait for trashed volume(s) to be deleted
      --timeout duration     Wait timeout (default 60s)
  -n, --namespace string     Kubernetes namespace
  -A, --all-namespaces       With --all, purge across all namespaces
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
