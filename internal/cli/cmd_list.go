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
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func (a *App) runList(ctx context.Context, opts GlobalOptions, args []string) error {
	var selectorRaw string
	var orphans bool

	fs := flag.NewFlagSet(cmdList, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindGlobalFlags(fs, &opts)
	fs.StringVar(&selectorRaw, "selector", "", "Label selector to filter resources")
	fs.StringVar(&selectorRaw, "l", "", "Label selector to filter resources (shorthand)")
	fs.BoolVar(&orphans, "orphans", false, "List trashed PersistentVolumes that have no active authentic TrashedVolume")

	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printListUsage()
		}
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected arguments for list: %v", pos)
	}
	outFmt, err := normalizeOutput(opts.Output)
	if err != nil {
		return err
	}

	var sel labels.Selector
	if selectorRaw != "" {
		sel, err = labels.Parse(selectorRaw)
		if err != nil {
			return fmt.Errorf("invalid label selector %q: %w", selectorRaw, err)
		}
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}
	if orphans {
		return a.listOrphans(ctx, c, opts, sel, outFmt)
	}
	return a.listTrashedVolumes(ctx, c, opts, defaultNS, sel, outFmt)
}

func (a *App) listTrashedVolumes(
	ctx context.Context,
	c client.Client,
	opts GlobalOptions,
	defaultNS string,
	sel labels.Selector,
	outFmt string,
) error {
	var listOpts []client.ListOption
	ns := ""
	if !opts.AllNamespaces {
		ns = resolveNamespace(opts, defaultNS)
		listOpts = append(listOpts, client.InNamespace(ns))
	}
	if sel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: sel})
	}

	var tvList voltrashv1alpha1.TrashedVolumeList
	if err := c.List(ctx, &tvList, listOpts...); err != nil {
		return fmt.Errorf("list trashed volumes: %w", err)
	}
	slices.SortFunc(tvList.Items, func(x, y voltrashv1alpha1.TrashedVolume) int {
		if d := cmp.Compare(x.Namespace, y.Namespace); d != 0 {
			return d
		}
		return cmp.Compare(x.Name, y.Name)
	})

	tvList.APIVersion = voltrashv1alpha1.GroupVersion.String()
	tvList.Kind = "TrashedVolumeList"
	for i := range tvList.Items {
		if tvList.Items[i].APIVersion == "" {
			tvList.Items[i].APIVersion = voltrashv1alpha1.GroupVersion.String()
		}
		if tvList.Items[i].Kind == "" {
			tvList.Items[i].Kind = "TrashedVolume"
		}
	}

	switch outFmt {
	case outputJSON:
		return writeJSON(a.Out, &tvList)
	case outputYAML:
		return writeYAMLObject(a.Out, a.scheme(), &tvList)
	default:
		return a.renderTrashedVolumeTable(tvList.Items, ns, opts.AllNamespaces, outFmt == outputWide)
	}
}

func (a *App) renderTrashedVolumeTable(items []voltrashv1alpha1.TrashedVolume, ns string, allNS, wide bool) error {
	if len(items) == 0 {
		if allNS {
			_, err := fmt.Fprintln(a.Out, "No trashed volumes found.")
			return err
		}
		_, err := fmt.Fprintf(a.Out, "No trashed volumes found in namespace %s.\n", ns)
		return err
	}

	now := a.now()
	headers := make([]string, 0, 11)
	if allNS {
		headers = append(headers, "NAMESPACE")
	}
	headers = append(headers, "NAME", "CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES")
	if wide {
		headers = append(headers, "VOLUME", "TARGET", "MESSAGE")
	}

	rows := make([][]string, 0, len(items))
	for i := range items {
		tv := &items[i]
		expireAt := tv.Spec.ExpireAt.Time
		if tv.Status.ExpireAt != nil && !tv.Status.ExpireAt.IsZero() {
			expireAt = tv.Status.ExpireAt.Time
		}
		row := make([]string, 0, len(headers))
		if allNS {
			row = append(row, tv.Namespace)
		}
		row = append(row,
			tv.Name,
			valueOrDash(tv.Spec.ClaimName),
			tv.Spec.Capacity.String(),
			valueOrDash(tv.Spec.StorageClassName),
			valueOrDash(string(tv.Status.Phase)),
			formatRemaining(expireAt, now),
			formatRFC3339(expireAt),
		)
		if wide {
			target := tv.Status.RestoreClaimName
			if target == "" {
				target = tv.Spec.RestoreClaimName
			}
			row = append(row, valueOrDash(tv.Spec.VolumeName), valueOrDash(target), tv.Status.Message)
		}
		rows = append(rows, row)
	}
	return writeTable(a.Out, headers, rows)
}

func (a *App) listOrphans(
	ctx context.Context,
	c client.Client,
	opts GlobalOptions,
	userSel labels.Selector,
	outFmt string,
) error {
	req, err := labels.NewRequirement(trash.LabelTrash, selection.Equals, []string{trash.ValueTrue})
	if err != nil {
		return err
	}
	pvSel := labels.NewSelector().Add(*req)
	if userSel != nil {
		reqs, _ := userSel.Requirements()
		pvSel = pvSel.Add(reqs...)
	}

	var pvList corev1.PersistentVolumeList
	if err := c.List(ctx, &pvList, client.MatchingLabelsSelector{Selector: pvSel}); err != nil {
		return fmt.Errorf("list trashed persistent volumes: %w", err)
	}

	orphans := []OrphanVolume{}
	if len(pvList.Items) > 0 {
		var nsList corev1.NamespaceList
		if err := c.List(ctx, &nsList); err != nil {
			return fmt.Errorf("list namespaces: %w", err)
		}
		nsByName := make(map[string]*corev1.Namespace, len(nsList.Items))
		for i := range nsList.Items {
			ns := &nsList.Items[i]
			nsByName[ns.Name] = ns
		}

		var tvList voltrashv1alpha1.TrashedVolumeList
		if err := c.List(ctx, &tvList); err != nil {
			return fmt.Errorf("list trashed volumes: %w", err)
		}
		tvByKey := make(map[types.NamespacedName]*voltrashv1alpha1.TrashedVolume, len(tvList.Items))
		for i := range tvList.Items {
			tv := &tvList.Items[i]
			tvByKey[types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name}] = tv
		}

		now := a.now()
		filterNS := ""
		if !opts.AllNamespaces && opts.Namespace != "" {
			filterNS = opts.Namespace
		}
		for i := range pvList.Items {
			pv := &pvList.Items[i]
			var origNS string
			if pv.Spec.ClaimRef != nil {
				origNS = pv.Spec.ClaimRef.Namespace
			}
			if filterNS != "" && origNS != filterNS {
				continue
			}
			var tv *voltrashv1alpha1.TrashedVolume
			if origNS != "" {
				if tvName := pv.Annotations[trash.AnnotationTrashedVolume]; tvName != "" {
					tv = tvByKey[types.NamespacedName{Namespace: origNS, Name: tvName}]
				}
			}
			if reason, isOrphan := classifyOrphanPV(pv, nsByName[origNS], tv); isOrphan {
				orphans = append(orphans, buildOrphanVolume(pv, reason, now))
			}
		}
	}

	slices.SortFunc(orphans, func(x, y OrphanVolume) int {
		if d := cmp.Compare(x.OrigNamespace, y.OrigNamespace); d != 0 {
			return d
		}
		if d := cmp.Compare(x.OrigClaim, y.OrigClaim); d != 0 {
			return d
		}
		return cmp.Compare(x.PV, y.PV)
	})

	switch outFmt {
	case outputJSON:
		return writeJSON(a.Out, OrphanVolumeList{
			APIVersion: voltrashv1alpha1.GroupVersion.String(),
			Kind:       "OrphanVolumeList",
			Items:      orphans,
		})
	case outputYAML:
		return writeYAMLValue(a.Out, a.scheme(), OrphanVolumeList{
			APIVersion: voltrashv1alpha1.GroupVersion.String(),
			Kind:       "OrphanVolumeList",
			Items:      orphans,
		})
	default:
		return a.renderOrphanTable(orphans, outFmt == outputWide)
	}
}

func (a *App) renderOrphanTable(orphans []OrphanVolume, wide bool) error {
	if len(orphans) == 0 {
		_, err := fmt.Fprintln(a.Out, "No orphan trashed volumes found.")
		return err
	}
	headers := []string{"PV", "ORIG_NAMESPACE", "ORIG_CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES", "REASON"}
	if wide {
		headers = append(headers, "TRASHED_AT", "TRASHED_VOLUME", "NAMESPACE_UID")
	}
	rows := make([][]string, 0, len(orphans))
	for _, o := range orphans {
		row := []string{
			o.PV,
			valueOrDash(o.OrigNamespace),
			valueOrDash(o.OrigClaim),
			valueOrDash(o.Capacity),
			valueOrDash(o.StorageClass),
			valueOrDash(o.Phase),
			o.Remaining,
			o.Expires,
			o.Reason,
		}
		if wide {
			row = append(row, valueOrDash(o.TrashedAt), valueOrDash(o.TrashedVolume), valueOrDash(o.NamespaceUID))
		}
		rows = append(rows, row)
	}
	return writeTable(a.Out, headers, rows)
}

func (a *App) printListUsage() error {
	const usage = `List trashed volumes in the current namespace, across all namespaces, or list orphaned trashed PVs.

Usage:
  kubectl voltrash list [flags]
  kubectl voltrash ls [flags]

Flags:
  -l, --selector string      Label selector to filter resources
      --orphans              List trashed PVs with no active authentic TrashedVolume (cluster-admin)
  -n, --namespace string     Kubernetes namespace (with --orphans, filters by ORIG_NAMESPACE)
  -A, --all-namespaces       List across all namespaces
  -o, --output string        Output format (table|wide|json|yaml)
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
