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
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

var listScope = flagScope{kube: true, namespace: true, allNS: true, output: true}

type nsMeta struct {
	uid      types.UID
	deleting bool
}

func (a *App) runList(ctx context.Context, opts GlobalOptions, args []string) error {
	var selectorRaw string
	var claimFilter string
	var scFilter string
	var volumeFilter string
	var orphans bool
	var chunkSize int64 = defaultChunkSize

	fs := newSubcommandFlagSet(cmdList, &opts, listScope)
	fs.StringVarP(&selectorRaw, "selector", "l", "", "Label selector to filter resources")
	fs.StringVar(&claimFilter, "claim", "", "Filter trashed volumes by original PVC name (server-side label)")
	fs.StringVar(&scFilter, "storage-class", "", "Filter trashed volumes by StorageClass name (server-side label)")
	fs.StringVar(&volumeFilter, "volume", "", "Filter trashed volumes by backing PV name (server-side label)")
	fs.BoolVar(&orphans, "orphans", false, "List trashed PersistentVolumes that have no active authentic TrashedVolume")
	fs.Int64Var(&chunkSize, flagChunkSize, defaultChunkSize, "Pagination chunk size for Kubernetes API list requests")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printListUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdList, opts, listScope); err != nil {
		return err
	}
	if pos := fs.Args(); len(pos) > 0 {
		return fmt.Errorf("unexpected arguments for list: %v", pos)
	}
	if err := validateChunkSize(chunkSize); err != nil {
		return err
	}
	outFmt, err := normalizeOutput(opts.Output, true)
	if err != nil {
		return err
	}

	sel := labels.NewSelector()
	if selectorRaw != "" {
		sel, err = labels.Parse(selectorRaw)
		if err != nil {
			return fmt.Errorf("invalid label selector %q: %w", selectorRaw, err)
		}
	}

	if orphans {
		if claimFilter != "" || scFilter != "" || volumeFilter != "" {
			return errors.New("--claim, --storage-class, and --volume cannot be used with --orphans")
		}
		c, _, err := a.getClient(opts)
		if err != nil {
			return err
		}
		return a.listOrphans(ctx, c, opts, sel, chunkSize, outFmt)
	}

	var clientFilters tvSpecFilters
	sel, clientFilters.claim, err = addIndexedLabelFilter(sel, trash.LabelClaim, "--claim", claimFilter)
	if err != nil {
		return err
	}
	sel, clientFilters.storageClass, err = addIndexedLabelFilter(sel, trash.LabelStorageClass, "--storage-class", scFilter)
	if err != nil {
		return err
	}
	sel, clientFilters.volume, err = addIndexedLabelFilter(sel, trash.LabelVolume, "--volume", volumeFilter)
	if err != nil {
		return err
	}

	c, defaultNS, err := a.getClient(opts)
	if err != nil {
		return err
	}
	return a.listTrashedVolumes(ctx, c, opts, defaultNS, sel, clientFilters, chunkSize, outFmt)
}

type tvSpecFilters struct {
	claim        string
	storageClass string
	volume       string
}

func (f tvSpecFilters) matches(tv *voltrashv1alpha1.TrashedVolume) bool {
	if f.claim != "" && tv.Spec.ClaimName != f.claim {
		return false
	}
	if f.storageClass != "" && tv.Spec.StorageClassName != f.storageClass {
		return false
	}
	if f.volume != "" && tv.Spec.VolumeName != f.volume {
		return false
	}
	return true
}

func addIndexedLabelFilter(sel labels.Selector, key, flagName, value string) (labels.Selector, string, error) {
	if value == "" {
		return sel, "", nil
	}
	if lv, ok := trash.LabelValue(value); ok {
		req, err := labels.NewRequirement(key, selection.Equals, []string{lv})
		if err != nil {
			return nil, "", err
		}
		return sel.Add(*req), "", nil
	}
	// Kubernetes PVC, PV, and StorageClass names can be DNS-1123 subdomains up
	// to 253 characters, whereas labels cap at 63 characters (so controller
	// omits the index label on >63-char names). Fall back to client-side spec
	// filtering for valid >63-char DNS-1123 subdomain names.
	if errs := validation.IsDNS1123Subdomain(value); len(errs) > 0 {
		return nil, "", fmt.Errorf("invalid %s value %q: %s", flagName, value, strings.Join(errs, "; "))
	}
	return sel, value, nil
}

func (a *App) listTrashedVolumes(
	ctx context.Context,
	c Client,
	opts GlobalOptions,
	defaultNS string,
	sel labels.Selector,
	clientFilters tvSpecFilters,
	chunkSize int64,
	outFmt string,
) error {
	ns := ""
	if !opts.AllNamespaces {
		ns = resolveNamespace(opts, defaultNS)
	}
	selStr := ""
	if sel != nil && !sel.Empty() {
		selStr = sel.String()
	}

	var ptrs []*voltrashv1alpha1.TrashedVolume
	var cont string
	for {
		page, err := c.ListTrashedVolumes(ctx, ns, metav1.ListOptions{
			LabelSelector: selStr,
			Limit:         chunkSize,
			Continue:      cont,
		})
		if err != nil {
			return fmt.Errorf("list trashed volumes: %w", err)
		}
		for i := range page.Items {
			if clientFilters.matches(&page.Items[i]) {
				ptrs = append(ptrs, &page.Items[i])
			}
		}
		if page.Continue == "" {
			break
		}
		cont = page.Continue
	}

	slices.SortFunc(ptrs, func(x, y *voltrashv1alpha1.TrashedVolume) int {
		if d := cmp.Compare(x.Namespace, y.Namespace); d != 0 {
			return d
		}
		return cmp.Compare(x.Name, y.Name)
	})

	switch outFmt {
	case outputJSON, outputYAML:
		tvList := voltrashv1alpha1.TrashedVolumeList{
			TypeMeta: metav1.TypeMeta{
				APIVersion: voltrashv1alpha1.GroupVersion.String(),
				Kind:       "TrashedVolumeList",
			},
			Items: make([]voltrashv1alpha1.TrashedVolume, len(ptrs)),
		}
		for i, p := range ptrs {
			tvList.Items[i] = *p
			if tvList.Items[i].APIVersion == "" {
				tvList.Items[i].APIVersion = voltrashv1alpha1.GroupVersion.String()
			}
			if tvList.Items[i].Kind == "" {
				tvList.Items[i].Kind = "TrashedVolume"
			}
		}
		if outFmt == outputJSON {
			return writeJSON(a.Out, &tvList)
		}
		return writeYAML(a.Out, &tvList)
	default:
		return a.renderTrashedVolumeTable(ptrs, ns, opts.AllNamespaces, outFmt == outputWide)
	}
}

func formatTVRemaining(tv *voltrashv1alpha1.TrashedVolume, expireAt, now metav1.Time) string {
	switch tv.Status.Phase {
	case voltrashv1alpha1.TrashedVolumePhaseRestoring, voltrashv1alpha1.TrashedVolumePhaseRestoreConflict:
		return "RESTORING"
	}
	if apimeta.IsStatusConditionTrue(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused) {
		return "PAUSED"
	}
	return formatRemaining(expireAt.Time, now.Time)
}

func (a *App) renderTrashedVolumeTable(items []*voltrashv1alpha1.TrashedVolume, ns string, allNS, wide bool) error {
	if len(items) == 0 {
		if allNS {
			_, err := fmt.Fprintln(a.Err, "No trashed volumes found.")
			return err
		}
		_, err := fmt.Fprintf(a.Err, "No trashed volumes found in namespace %s.\n", ns)
		return err
	}

	now := metav1.NewTime(a.now())
	tw := newTableWriter(a.Out)

	cols := make([]string, 0, 11)
	if allNS {
		cols = append(cols, "NAMESPACE")
	}
	cols = append(cols, "NAME", "CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES")
	if wide {
		cols = append(cols, "VOLUME", "TARGET", "MESSAGE")
	}
	if err := writeTableRow(tw, cols...); err != nil {
		return err
	}

	for _, tv := range items {
		expireAt := tv.Spec.ExpireAt
		if tv.Status.ExpireAt != nil && !tv.Status.ExpireAt.IsZero() {
			expireAt = *tv.Status.ExpireAt
		}
		cols = cols[:0]
		if allNS {
			cols = append(cols, sanitizeTerminal(tv.Namespace))
		}
		cols = append(cols,
			sanitizeTerminal(tv.Name),
			valueOrDash(tv.Spec.ClaimName),
			tv.Spec.Capacity.String(),
			valueOrDash(tv.Spec.StorageClassName),
			valueOrDash(string(tv.Status.Phase)),
			formatTVRemaining(tv, expireAt, now),
			formatRFC3339(expireAt.Time),
		)
		if wide {
			target := tv.Status.RestoreClaimName
			if target == "" {
				target = tv.Spec.RestoreClaimName
			}
			cols = append(cols, valueOrDash(tv.Spec.VolumeName), valueOrDash(target), valueOrDash(tv.Status.Message))
		}
		if err := writeTableRow(tw, cols...); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func (a *App) listOrphans(
	ctx context.Context,
	c Client,
	opts GlobalOptions,
	userSel labels.Selector,
	chunkSize int64,
	outFmt string,
) error {
	managedReq, err := labels.NewRequirement(trash.LabelManaged, selection.Equals, []string{trash.ValueTrue})
	if err != nil {
		return err
	}
	trashReq, err := labels.NewRequirement(trash.LabelTrash, selection.Equals, []string{trash.ValueTrue})
	if err != nil {
		return err
	}
	pvSel := labels.NewSelector().Add(*managedReq, *trashReq)
	if userSel != nil && !userSel.Empty() {
		reqs, _ := userSel.Requirements()
		pvSel = pvSel.Add(reqs...)
	}

	// Fetch the first PV page first; if there are no trashed PVs, skip Namespace
	// and TrashedVolume list requests completely.
	firstPVPage, err := c.ListPVs(ctx, metav1.ListOptions{
		LabelSelector: pvSel.String(),
		Limit:         chunkSize,
	})
	if err != nil {
		return fmt.Errorf("list trashed persistent volumes: %w", err)
	}

	filterNS := ""
	if !opts.AllNamespaces && opts.Namespace != "" {
		filterNS = opts.Namespace
	}

	orphans := []OrphanVolume{}
	if len(firstPVPage.Items) > 0 || firstPVPage.Continue != "" {
		nsByName, tvByKey, err := fetchOrphanReferenceMaps(ctx, c, filterNS, chunkSize)
		if err != nil {
			return err
		}

		now := a.now()
		processPVPage := func(items []corev1.PersistentVolume) {
			for i := range items {
				pv := &items[i]
				var origNS string
				if pv.Spec.ClaimRef != nil {
					origNS = pv.Spec.ClaimRef.Namespace
				}
				if filterNS != "" && origNS != filterNS {
					continue
				}
				nsInfo, nsExists := nsByName[origNS]
				var stv *slimTV
				if origNS != "" {
					if tvName := pv.Annotations[trash.AnnotationTrashedVolume]; tvName != "" {
						if found, ok := tvByKey[types.NamespacedName{Namespace: origNS, Name: tvName}]; ok {
							stv = &found
						}
					}
				}
				if reason, isOrphan := classifyOrphanPV(pv, nsInfo.uid, nsExists, nsInfo.deleting, stv); isOrphan {
					orphans = append(orphans, buildOrphanVolume(pv, reason, now))
				}
			}
		}

		processPVPage(firstPVPage.Items)
		cont := firstPVPage.Continue
		for cont != "" {
			page, err := c.ListPVs(ctx, metav1.ListOptions{
				LabelSelector: pvSel.String(),
				Limit:         chunkSize,
				Continue:      cont,
			})
			if err != nil {
				return fmt.Errorf("list trashed persistent volumes: %w", err)
			}
			processPVPage(page.Items)
			cont = page.Continue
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
		return writeYAML(a.Out, OrphanVolumeList{
			APIVersion: voltrashv1alpha1.GroupVersion.String(),
			Kind:       "OrphanVolumeList",
			Items:      orphans,
		})
	default:
		return a.renderOrphanTable(orphans, filterNS, outFmt == outputWide)
	}
}

func fetchOrphanReferenceMaps(
	ctx context.Context,
	c Client,
	filterNS string,
	chunkSize int64,
) (map[string]nsMeta, map[types.NamespacedName]slimTV, error) {
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nsByName map[string]nsMeta
		tvByKey  map[types.NamespacedName]slimTV
		nsErr    error
		tvErr    error
		wg       sync.WaitGroup
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		if filterNS != "" {
			nsObj, err := c.GetNamespace(childCtx, filterNS)
			if err != nil {
				if apierrors.IsNotFound(err) {
					nsByName = map[string]nsMeta{}
					return
				}
				nsErr = fmt.Errorf("get namespace %s: %w", filterNS, err)
				cancel()
				return
			}
			nsByName = map[string]nsMeta{
				nsObj.Name: {uid: nsObj.UID, deleting: !nsObj.DeletionTimestamp.IsZero()},
			}
			return
		}
		m := make(map[string]nsMeta)
		var cont string
		for {
			page, err := c.ListNamespaceMeta(childCtx, metav1.ListOptions{
				Limit:    chunkSize,
				Continue: cont,
			})
			if err != nil {
				nsErr = fmt.Errorf("list namespaces: %w", err)
				cancel()
				return
			}
			for i := range page.Items {
				item := &page.Items[i]
				m[item.Name] = nsMeta{
					uid:      item.UID,
					deleting: !item.DeletionTimestamp.IsZero(),
				}
			}
			if page.Continue == "" {
				break
			}
			cont = page.Continue
		}
		nsByName = m
	}()

	go func() {
		defer wg.Done()
		m := make(map[types.NamespacedName]slimTV)
		var cont string
		for {
			page, err := c.ListTrashedVolumes(childCtx, filterNS, metav1.ListOptions{
				Limit:    chunkSize,
				Continue: cont,
			})
			if err != nil {
				tvErr = fmt.Errorf("list trashed volumes: %w", err)
				cancel()
				return
			}
			for i := range page.Items {
				tv := &page.Items[i]
				m[types.NamespacedName{Namespace: tv.Namespace, Name: tv.Name}] = slimTV{
					uid:        tv.UID,
					volumeName: tv.Spec.VolumeName,
					deleting:   !tv.DeletionTimestamp.IsZero(),
				}
			}
			if page.Continue == "" {
				break
			}
			cont = page.Continue
		}
		tvByKey = m
	}()

	wg.Wait()
	if nsErr != nil {
		return nil, nil, nsErr
	}
	if tvErr != nil {
		return nil, nil, tvErr
	}
	return nsByName, tvByKey, nil
}

func (a *App) renderOrphanTable(orphans []OrphanVolume, filterNS string, wide bool) error {
	if len(orphans) == 0 {
		if filterNS != "" {
			_, err := fmt.Fprintf(a.Err, "No orphan trashed volumes found in namespace %s.\n", filterNS)
			return err
		}
		_, err := fmt.Fprintln(a.Err, "No orphan trashed volumes found.")
		return err
	}
	tw := newTableWriter(a.Out)
	cols := make([]string, 0, 12)
	cols = append(cols, "PV", "ORIG_NAMESPACE", "ORIG_CLAIM", "CAPACITY", "STORAGECLASS", "PHASE", "REMAINING", "EXPIRES", "REASON")
	if wide {
		cols = append(cols, "TRASHED_AT", "TRASHED_VOLUME", "NAMESPACE_UID")
	}
	if err := writeTableRow(tw, cols...); err != nil {
		return err
	}
	for i := range orphans {
		o := &orphans[i]
		cols = cols[:0]
		cols = append(cols,
			sanitizeTerminal(o.PV),
			valueOrDash(o.OrigNamespace),
			valueOrDash(o.OrigClaim),
			valueOrDash(o.Capacity),
			valueOrDash(o.StorageClass),
			valueOrDash(o.Phase),
			o.Remaining,
			o.Expires,
			sanitizeTerminal(o.Reason),
		)
		if wide {
			cols = append(cols, valueOrDash(o.TrashedAt), valueOrDash(o.TrashedVolume), valueOrDash(o.NamespaceUID))
		}
		if err := writeTableRow(tw, cols...); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func (a *App) printListUsage() error {
	const usage = `List trashed volumes in the current namespace, across all namespaces, or list orphaned trashed PVs.

Usage:
  kubectl voltrash list [flags]
  kubectl voltrash ls [flags]

Flags:
  -l, --selector string      Label selector to filter resources
      --claim string         Filter trashed volumes by original PVC name (server-side)
      --storage-class string Filter trashed volumes by StorageClass name (server-side)
      --volume string        Filter trashed volumes by backing PV name (server-side)
      --chunk-size int       Pagination chunk size for API list calls (default 500)
      --orphans              List trashed PVs with no active authentic TrashedVolume (cluster-admin)
  -n, --namespace string     Kubernetes namespace (with --orphans, filters by ORIG_NAMESPACE)
  -A, --all-namespaces       List across all namespaces
  -o, --output string        Output format (table|wide|json|yaml)
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
