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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

var extendScope = flagScope{kube: true, namespace: true}

func (a *App) runExtend(ctx context.Context, opts GlobalOptions, args []string) error {
	var byRaw string
	var untilRaw string
	var wait bool
	var timeout time.Duration

	fs := newSubcommandFlagSet(cmdExtend, &opts, extendScope)
	fs.StringVar(&byRaw, "by", "", "Extend current expiration by duration (e.g. 7d, 1d12h, 48h)")
	fs.StringVar(&untilRaw, "until", "", "Extend expiration to an RFC3339 timestamp")
	fs.BoolVar(&wait, flagWait, false, "Wait for the controller to accept or reject the extension")
	fs.DurationVar(&timeout, flagTimeout, 30*time.Second, "Timeout when waiting for extension status")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printExtendUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdExtend, opts, extendScope); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) != 1 {
		return errors.New("extend requires exactly one <trashed-volume-name> argument")
	}
	if err := validatePositiveTimeout(timeout); err != nil {
		return err
	}

	byDur, untilTime, err := parseExtendSpec(byRaw, untilRaw)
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
	if tv.Spec.Restore {
		return fmt.Errorf("cannot extend trashedvolume %s/%s: restore is already in progress", ns, tvName)
	}
	if tv.Spec.Purge && tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
		return fmt.Errorf("cannot extend trashedvolume %s/%s: purge is already requested", ns, tvName)
	}

	target, err := computeExtendTarget(tv, byRaw != "", byDur, untilTime)
	if err != nil {
		return err
	}

	targetStr := target.Format(time.RFC3339)
	payload := map[string]any{
		jsonFieldSpec: map[string]any{
			"extendUntil": targetStr,
		},
	}
	if metaPatch := buildPreconditionMeta(tv.ResourceVersion, tv.UID); metaPatch != nil {
		payload[jsonFieldMetadata] = metaPatch
	}
	patchBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	patched, err := c.PatchTrashedVolume(ctx, ns, tvName, patchBytes)
	if err != nil {
		return fmt.Errorf(errFmtPatchTrashedVolume, ns, tvName, err)
	}

	if !wait {
		if _, err := fmt.Fprintf(a.Out, "Requested extension of trashedvolume %s/%s until %s\n", ns, tvName, targetStr); err != nil {
			return err
		}
		_, err = fmt.Fprintln(a.Out, "Check status.expireAt and the RetentionExtended condition to confirm acceptance.")
		return err
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	effectiveExpire, msg, err := a.waitForExtend(waitCtx, c, ns, tvName, target, patched.Generation)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Extended trashedvolume %s/%s to %s (%s)\n", ns, tvName, formatRFC3339(effectiveExpire), sanitizeTerminal(msg))
	return err
}

func parseExtendSpec(byRaw, untilRaw string) (time.Duration, time.Time, error) {
	if byRaw == "" && untilRaw == "" {
		return 0, time.Time{}, errors.New("either --by or --until is required")
	}
	if byRaw != "" && untilRaw != "" {
		return 0, time.Time{}, errors.New("--by and --until are mutually exclusive")
	}
	if byRaw != "" {
		d, err := trash.ParseDuration(byRaw)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("invalid --by duration: %w", err)
		}
		if d < time.Second {
			return 0, time.Time{}, fmt.Errorf("invalid --by duration %q: must be at least 1s", byRaw)
		}
		return d, time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, untilRaw)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("invalid --until timestamp %q (expected RFC3339): %w", untilRaw, err)
	}
	return 0, t.UTC().Truncate(time.Second), nil
}

func computeExtendTarget(tv *voltrashv1alpha1.TrashedVolume, useBy bool, byDur time.Duration, untilTime time.Time) (time.Time, error) {
	curExpire := tv.Spec.ExpireAt.Time
	if tv.Status.ExpireAt != nil && tv.Status.ExpireAt.After(curExpire) {
		curExpire = tv.Status.ExpireAt.Time
	}

	target := untilTime
	if useBy {
		if curExpire.IsZero() {
			return time.Time{}, fmt.Errorf("trashedvolume %s/%s has no expireAt timestamp", tv.Namespace, tv.Name)
		}
		target = curExpire.Add(byDur).UTC().Truncate(time.Second)
	}
	if !curExpire.IsZero() && !target.After(curExpire) {
		return time.Time{}, fmt.Errorf("requested extendUntil %s must be after current expireAt %s",
			target.Format(time.RFC3339), formatRFC3339(curExpire))
	}
	return target, nil
}

func (a *App) waitForExtend(
	ctx context.Context,
	c Client,
	ns, tvName string,
	target time.Time,
	patchedGen int64,
) (time.Time, string, error) {
	var effectiveExpire time.Time
	var condMsg string
	fieldSel := fields.OneTermEqualSelector("metadata.name", tvName).String()

	evalTV := func(curTV *voltrashv1alpha1.TrashedVolume) (bool, error) {
		if curTV.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
			if curTV.Status.Message != "" {
				return false, fmt.Errorf("cannot extend trashedvolume %s/%s in phase %s: %s",
					ns, tvName, curTV.Status.Phase, sanitizeTerminal(curTV.Status.Message))
			}
			return false, fmt.Errorf("cannot extend trashedvolume %s/%s in phase %s",
				ns, tvName, curTV.Status.Phase)
		}
		if patchedGen > 0 && curTV.Status.ObservedGeneration < patchedGen {
			return false, nil
		}
		switch curTV.Status.Phase {
		case voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid,
			voltrashv1alpha1.TrashedVolumePhaseRestoring,
			voltrashv1alpha1.TrashedVolumePhaseRestoreConflict:
			if curTV.Status.Message != "" {
				return false, fmt.Errorf("cannot extend trashedvolume %s/%s in phase %s: %s",
					ns, tvName, curTV.Status.Phase, sanitizeTerminal(curTV.Status.Message))
			}
			return false, fmt.Errorf("cannot extend trashedvolume %s/%s in phase %s",
				ns, tvName, curTV.Status.Phase)
		}
		cond := apimeta.FindStatusCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
		if cond == nil {
			return false, nil
		}
		if patchedGen > 0 && cond.ObservedGeneration < patchedGen {
			return false, nil
		}
		if cond.Status == metav1.ConditionFalse {
			return false, fmt.Errorf("extension rejected for trashedvolume %s/%s: %s", ns, tvName, sanitizeTerminal(cond.Message))
		}
		if patchedGen == 0 && (curTV.Status.ExpireAt == nil || curTV.Status.ExpireAt.Time.Before(target)) {
			return false, nil
		}
		effectiveExpire = target
		if curTV.Status.ExpireAt != nil && !curTV.Status.ExpireAt.IsZero() {
			effectiveExpire = curTV.Status.ExpireAt.Time
		}
		condMsg = cond.Message
		return true, nil
	}

	err := watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			curTV, getErr := c.GetTrashedVolume(checkCtx, ns, tvName)
			if getErr != nil {
				if apierrors.IsNotFound(getErr) {
					return false, "", fmt.Errorf("trashedvolume %s/%s no longer exists", ns, tvName)
				}
				return false, "", getErr
			}
			done, evalErr := evalTV(curTV)
			return done, curTV.ResourceVersion, evalErr
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchTrashedVolumes(watchCtx, ns, metav1.ListOptions{
				FieldSelector:   fieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			if ev.Type == watch.Deleted {
				return false, fmt.Errorf("trashedvolume %s/%s no longer exists", ns, tvName)
			}
			curTV, ok := ev.Object.(*voltrashv1alpha1.TrashedVolume)
			if !ok {
				return false, nil
			}
			return evalTV(curTV)
		},
	)
	if errors.Is(err, context.DeadlineExceeded) {
		return time.Time{}, "", fmt.Errorf("timed out waiting for extension status on trashedvolume %s/%s", ns, tvName)
	}
	return effectiveExpire, condMsg, err
}

func (a *App) printExtendUsage() error {
	const usage = `Extend the retention expiration of a TrashedVolume.

Usage:
  kubectl voltrash extend <trashed-volume-name> (--by <duration> | --until <RFC3339>) [flags]

Flags:
      --by duration          Add duration to current expiration (supports e.g. 7d, 1d12h, 48h; min 1s)
      --until timestamp      Set target expiration timestamp in RFC3339 format
      --wait                 Wait for observedGeneration and RetentionExtended condition
      --timeout duration     Wait timeout (default 30s)
  -n, --namespace string     Kubernetes namespace
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
