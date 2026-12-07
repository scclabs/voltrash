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
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

const (
	defaultPurgeConcurrency = 16
	maxConfirmListItems     = 20
)

var purgeScope = flagScope{kube: true, namespace: true, allNS: true}

type purgeTarget struct {
	key        types.NamespacedName
	patchedGen int64
}

func (a *App) runPurge(ctx context.Context, opts GlobalOptions, args []string) error {
	var all bool
	var yes bool
	var wait bool
	var timeout time.Duration
	var chunkSize int64 = defaultChunkSize
	concurrency := defaultPurgeConcurrency

	fs := newSubcommandFlagSet(cmdPurge, &opts, purgeScope)
	fs.BoolVar(&all, "all", false, "Purge all trashed volumes in the target scope")
	fs.BoolVarP(&yes, flagYes, "y", false, "Skip interactive confirmation prompt")
	fs.BoolVar(&wait, flagWait, false, "Wait until trashed volume(s) are deleted")
	fs.DurationVar(&timeout, flagTimeout, 60*time.Second, "Timeout when waiting for purge completion")
	fs.Int64Var(&chunkSize, flagChunkSize, defaultChunkSize, "Pagination chunk size for API list calls")
	fs.IntVar(&concurrency, "concurrency", defaultPurgeConcurrency, "Maximum concurrent patch requests when purging with --all")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printPurgeUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdPurge, opts, purgeScope); err != nil {
		return err
	}
	pos := fs.Args()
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
	if err := validateChunkSize(chunkSize); err != nil {
		return err
	}
	if concurrency <= 0 {
		return fmt.Errorf("--concurrency must be positive, got %d", concurrency)
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}

	targets, err := a.collectPurgeTargets(ctx, c, opts, defaultNS, all, pos, chunkSize)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		_, err := fmt.Fprintln(a.Err, "No purgeable trashed volumes found.")
		return err
	}

	if !yes {
		var totalBytes int64
		for _, tv := range targets {
			if b := tv.Spec.Capacity.Value(); b > 0 {
				totalBytes += b
			}
		}
		shown := min(len(targets), maxConfirmListItems)
		lines := make([]string, 0, shown+3)
		lines = append(lines, "WARNING: Permanently purging the following trashed volume(s) cannot be undone:")
		for _, tv := range targets[:shown] {
			lines = append(lines, fmt.Sprintf("  %s/%s  claim=%s  capacity=%s",
				tv.Namespace, tv.Name, valueOrDash(tv.Spec.ClaimName), tv.Spec.Capacity.String()))
		}
		if len(targets) > shown {
			lines = append(lines, fmt.Sprintf("  ... and %d more trashed volume(s)", len(targets)-shown))
		}
		lines = append(lines, fmt.Sprintf("Total: %d trashed volume(s), %s",
			len(targets), resource.NewQuantity(totalBytes, resource.BinarySI).String()))
		if err := confirmPrompt(a.In, a.Err, lines, "Proceed with permanent purge?"); err != nil {
			return err
		}
	}

	patched, err := a.patchPurgeTargets(ctx, c, targets, concurrency, wait)
	if err != nil {
		return err
	}
	if !wait {
		return nil
	}

	watchNS := ""
	if !opts.AllNamespaces {
		watchNS = resolveNamespace(opts, defaultNS)
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := a.waitForPurge(waitCtx, c, watchNS, chunkSize, patched); err != nil {
		return err
	}
	if len(targets) == 1 {
		_, err = fmt.Fprintf(a.Out, "Purged trashedvolume %s/%s\n", targets[0].Namespace, targets[0].Name)
		return err
	}
	_, err = fmt.Fprintf(a.Out, "Purged %d trashed volumes\n", len(targets))
	return err
}

func (a *App) patchPurgeTargets(
	ctx context.Context,
	c Client,
	targets []*voltrashv1alpha1.TrashedVolume,
	concurrency int,
	wait bool,
) ([]purgeTarget, error) {
	if len(targets) == 1 {
		tv := targets[0]
		patchedObj, err := patchSinglePurgeTarget(ctx, c, tv)
		if err != nil {
			if apierrors.IsNotFound(err) {
				if !wait {
					_, _ = fmt.Fprintf(a.Out, "Trashedvolume %s/%s already deleted\n", tv.Namespace, tv.Name)
				}
				return nil, nil
			}
			return nil, fmt.Errorf(errFmtPatchTrashedVolume, tv.Namespace, tv.Name, err)
		}
		if !wait {
			if _, err := fmt.Fprintf(a.Out, "Requested purge of trashedvolume %s/%s\n", tv.Namespace, tv.Name); err != nil {
				return nil, err
			}
		}
		return []purgeTarget{{
			key:        types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name},
			patchedGen: patchedObj.Generation,
		}}, nil
	}

	workers := min(concurrency, len(targets))
	type patchOutcome struct {
		target   purgeTarget
		notFound bool
		err      error
	}
	outcomes := make([]patchOutcome, len(targets))
	jobs := make(chan int, len(targets))
	for i := range targets {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					outcomes[idx].err = ctx.Err()
					continue
				}
				tv := targets[idx]
				patchedObj, err := patchSinglePurgeTarget(ctx, c, tv)
				if err != nil {
					if apierrors.IsNotFound(err) {
						outcomes[idx].notFound = true
						continue
					}
					outcomes[idx].err = fmt.Errorf(errFmtPatchTrashedVolume, tv.Namespace, tv.Name, err)
					continue
				}
				outcomes[idx].target = purgeTarget{
					key:        types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name},
					patchedGen: patchedObj.Generation,
				}
			}
		}()
	}
	wg.Wait()

	var firstErr error
	patched := make([]purgeTarget, 0, len(targets))
	for i, res := range outcomes {
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		if res.notFound {
			continue
		}
		patched = append(patched, res.target)
		if !wait {
			tv := targets[i]
			if _, err := fmt.Fprintf(a.Out, "Requested purge of trashedvolume %s/%s\n", tv.Namespace, tv.Name); err != nil {
				return nil, err
			}
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return patched, nil
}

func patchSinglePurgeTarget(ctx context.Context, c Client, tv *voltrashv1alpha1.TrashedVolume) (*voltrashv1alpha1.TrashedVolume, error) {
	payload := map[string]any{
		jsonFieldSpec: map[string]any{
			jsonFieldPurge: true,
		},
	}
	if metaPatch := buildPreconditionMeta(tv.ResourceVersion, tv.UID); metaPatch != nil {
		payload[jsonFieldMetadata] = metaPatch
	}
	patchBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return c.PatchTrashedVolume(ctx, tv.Namespace, tv.Name, patchBytes)
}

func (a *App) collectPurgeTargets(
	ctx context.Context,
	c Client,
	opts GlobalOptions,
	defaultNS string,
	all bool,
	pos []string,
	chunkSize int64,
) ([]*voltrashv1alpha1.TrashedVolume, error) {
	if !all {
		ns := resolveNamespace(opts, defaultNS)
		tv, err := c.GetTrashedVolume(ctx, ns, pos[0])
		if err != nil {
			return nil, fmt.Errorf(errFmtGetTrashedVolume, ns, pos[0], err)
		}
		if tv.Spec.Restore {
			return nil, fmt.Errorf("cannot purge trashedvolume %s/%s: restore is already in progress", ns, pos[0])
		}
		return []*voltrashv1alpha1.TrashedVolume{tv}, nil
	}

	ns := ""
	if !opts.AllNamespaces {
		ns = resolveNamespace(opts, defaultNS)
	}
	var allItems []*voltrashv1alpha1.TrashedVolume
	var cont string
	for {
		page, err := c.ListTrashedVolumes(ctx, ns, metav1.ListOptions{
			Limit:    chunkSize,
			Continue: cont,
		})
		if err != nil {
			return nil, fmt.Errorf("list trashed volumes: %w", err)
		}
		for i := range page.Items {
			allItems = append(allItems, &page.Items[i])
		}
		if page.Continue == "" {
			break
		}
		cont = page.Continue
	}
	slices.SortFunc(allItems, func(x, y *voltrashv1alpha1.TrashedVolume) int {
		if d := cmp.Compare(x.Namespace, y.Namespace); d != 0 {
			return d
		}
		return cmp.Compare(x.Name, y.Name)
	})

	targets := make([]*voltrashv1alpha1.TrashedVolume, 0, len(allItems))
	for _, tv := range allItems {
		if tv.Spec.Restore {
			_, _ = fmt.Fprintf(a.Err, "Skipping trashedvolume %s/%s: restore is already in progress\n", tv.Namespace, tv.Name)
			continue
		}
		targets = append(targets, tv)
	}
	return targets, nil
}

func (a *App) waitForPurge(ctx context.Context, c Client, watchNS string, chunkSize int64, targets []purgeTarget) error {
	if len(targets) == 0 {
		return nil
	}
	pending := make(map[types.NamespacedName]int64, len(targets))
	for _, t := range targets {
		pending[t.key] = t.patchedGen
	}

	var singleTarget *purgeTarget
	var fieldSel string
	if len(targets) == 1 {
		singleTarget = &targets[0]
		fieldSel = fields.OneTermEqualSelector("metadata.name", singleTarget.key.Name).String()
	}

	evalTV := func(curTV *voltrashv1alpha1.TrashedVolume, patchedGen int64) error {
		if curTV.Status.Phase == voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
			return fmt.Errorf("purge rejected for trashedvolume %s/%s: %s",
				curTV.Namespace, curTV.Name, sanitizeTerminal(curTV.Status.Message))
		}
		if patchedGen > 0 && curTV.Status.ObservedGeneration < patchedGen {
			return nil
		}
		switch curTV.Status.Phase {
		case voltrashv1alpha1.TrashedVolumePhasePurgeDisabled:
			return fmt.Errorf("purge disabled for trashedvolume %s/%s: %s",
				curTV.Namespace, curTV.Name, sanitizeTerminal(curTV.Status.Message))
		case voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid:
			return fmt.Errorf("purge rejected for trashedvolume %s/%s: %s",
				curTV.Namespace, curTV.Name, sanitizeTerminal(curTV.Status.Message))
		default:
			return nil
		}
	}

	err := watchOrPoll(
		ctx,
		a.pollInterval(),
		func(checkCtx context.Context) (bool, string, error) {
			if singleTarget != nil {
				curTV, getErr := c.GetTrashedVolume(checkCtx, singleTarget.key.Namespace, singleTarget.key.Name)
				if apierrors.IsNotFound(getErr) {
					delete(pending, singleTarget.key)
					return true, "", nil
				}
				if getErr != nil {
					return false, "", getErr
				}
				if evalErr := evalTV(curTV, singleTarget.patchedGen); evalErr != nil {
					return false, "", evalErr
				}
				return false, curTV.ResourceVersion, nil
			}

			seen := make(map[types.NamespacedName]struct{}, len(pending))
			var listRV string
			var cont string
			for {
				page, listErr := c.ListTrashedVolumes(checkCtx, watchNS, metav1.ListOptions{
					Limit:    chunkSize,
					Continue: cont,
				})
				if listErr != nil {
					return false, "", listErr
				}
				if listRV == "" {
					listRV = page.ResourceVersion
				}
				for i := range page.Items {
					curTV := &page.Items[i]
					key := types.NamespacedName{Namespace: curTV.Namespace, Name: curTV.Name}
					patchedGen, tracked := pending[key]
					if !tracked {
						continue
					}
					seen[key] = struct{}{}
					if evalErr := evalTV(curTV, patchedGen); evalErr != nil {
						return false, "", evalErr
					}
				}
				if page.Continue == "" {
					break
				}
				cont = page.Continue
			}
			for key := range pending {
				if _, stillExists := seen[key]; !stillExists {
					delete(pending, key)
				}
			}
			return len(pending) == 0, listRV, nil
		},
		func(watchCtx context.Context, rv string) (watch.Interface, error) {
			return c.WatchTrashedVolumes(watchCtx, watchNS, metav1.ListOptions{
				FieldSelector:   fieldSel,
				ResourceVersion: rv,
			})
		},
		func(ev watch.Event) (bool, error) {
			curTV, ok := ev.Object.(*voltrashv1alpha1.TrashedVolume)
			if !ok {
				return false, nil
			}
			key := types.NamespacedName{Namespace: curTV.Namespace, Name: curTV.Name}
			patchedGen, tracked := pending[key]
			if !tracked {
				return false, nil
			}
			if ev.Type == watch.Deleted {
				delete(pending, key)
				return len(pending) == 0, nil
			}
			if evalErr := evalTV(curTV, patchedGen); evalErr != nil {
				return false, evalErr
			}
			return false, nil
		},
	)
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
      --chunk-size int       Pagination chunk size for API list calls (default 500)
      --concurrency int      Maximum concurrent patch requests for --all (default 16)
  -n, --namespace string     Kubernetes namespace
  -A, --all-namespaces       With --all, purge across all namespaces
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
