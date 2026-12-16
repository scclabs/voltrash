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
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

var fixedNow = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

type fakeHooks struct {
	getPV       func(name string) (*corev1.PersistentVolume, error)
	createPVC   func(ns string, pvc *corev1.PersistentVolumeClaim) error
	patchPV     func(name string, patch []byte) error
	patchPVC    func(ns, name string, patch []byte) error
	deletePVC   func(ns, name string, opts metav1.DeleteOptions) error
	patchTV     func(ns, name string, patch []byte) error
	disableW    bool
	countListPV int
	countListNS int
	countListTV int
	countGetNS  int
	countGetTV  int
}

type watchSub struct {
	fw       *watch.FakeWatcher
	ns       string
	nameOnly string
}

type recordedWatchEvent struct {
	rv     int64
	evType watch.EventType
	ns     string
	name   string
	obj    runtime.Object
}

type fakeClient struct {
	mu        sync.RWMutex
	rvSeq     int64
	pvs       map[string]*corev1.PersistentVolume
	pvcs      map[types.NamespacedName]*corev1.PersistentVolumeClaim
	nss       map[string]*corev1.Namespace
	tvs       map[types.NamespacedName]*voltrashv1alpha1.TrashedVolume
	hooks     fakeHooks
	pvWatch   []*watchSub
	pvcWatch  []*watchSub
	tvWatch   []*watchSub
	pvEvents  []recordedWatchEvent
	pvcEvents []recordedWatchEvent
	tvEvents  []recordedWatchEvent
}

func newFakeClient(hooks fakeHooks, objs ...runtime.Object) *fakeClient {
	fc := &fakeClient{
		rvSeq: 100,
		pvs:   make(map[string]*corev1.PersistentVolume),
		pvcs:  make(map[types.NamespacedName]*corev1.PersistentVolumeClaim),
		nss:   make(map[string]*corev1.Namespace),
		tvs:   make(map[types.NamespacedName]*voltrashv1alpha1.TrashedVolume),
		hooks: hooks,
	}
	for _, raw := range objs {
		switch o := raw.(type) {
		case *corev1.PersistentVolume:
			cp := o.DeepCopy()
			if cp.ResourceVersion == "" {
				cp.ResourceVersion = fc.nextRVLocked()
			}
			fc.pvs[cp.Name] = cp
		case *corev1.PersistentVolumeClaim:
			cp := o.DeepCopy()
			if cp.ResourceVersion == "" {
				cp.ResourceVersion = fc.nextRVLocked()
			}
			fc.pvcs[types.NamespacedName{Namespace: cp.Namespace, Name: cp.Name}] = cp
		case *corev1.Namespace:
			cp := o.DeepCopy()
			if cp.ResourceVersion == "" {
				cp.ResourceVersion = fc.nextRVLocked()
			}
			fc.nss[cp.Name] = cp
		case *voltrashv1alpha1.TrashedVolume:
			cp := o.DeepCopy()
			if cp.ResourceVersion == "" {
				cp.ResourceVersion = fc.nextRVLocked()
			}
			fc.tvs[types.NamespacedName{Namespace: cp.Namespace, Name: cp.Name}] = cp
		default:
			panic(fmt.Sprintf("unsupported fake object type %T", raw))
		}
	}
	return fc
}

func (fc *fakeClient) nextRVLocked() string {
	fc.rvSeq++
	return strconv.FormatInt(fc.rvSeq, 10)
}

func (fc *fakeClient) broadcastLocked(subs []*watchSub, history *[]recordedWatchEvent, evType watch.EventType, ns, name string, obj runtime.Object) {
	cp := obj.DeepCopyObject()
	*history = append(*history, recordedWatchEvent{
		rv:     fc.rvSeq,
		evType: evType,
		ns:     ns,
		name:   name,
		obj:    cp,
	})
	for _, sub := range subs {
		if sub.ns != "" && sub.ns != ns {
			continue
		}
		if sub.nameOnly != "" && sub.nameOnly != name {
			continue
		}
		if !sub.fw.IsStopped() {
			sub.fw.Action(evType, cp.DeepCopyObject())
		}
	}
}

func (fc *fakeClient) registerWatchLocked(subs *[]*watchSub, history []recordedWatchEvent, ns string, opts metav1.ListOptions) watch.Interface {
	fw := watch.NewFakeWithChanSize(64, false)
	nameOnly := parseNameFieldSelector(opts.FieldSelector)
	if opts.ResourceVersion != "" {
		if sinceRV, err := strconv.ParseInt(opts.ResourceVersion, 10, 64); err == nil {
			for _, ev := range history {
				if ev.rv <= sinceRV {
					continue
				}
				if ns != "" && ev.ns != ns {
					continue
				}
				if nameOnly != "" && ev.name != nameOnly {
					continue
				}
				fw.Action(ev.evType, ev.obj.DeepCopyObject())
			}
		}
	}
	*subs = append(*subs, &watchSub{fw: fw, ns: ns, nameOnly: nameOnly})
	return fw
}

func parseNameFieldSelector(raw string) string {
	if raw == "" {
		return ""
	}
	sel, err := fields.ParseSelector(raw)
	if err != nil {
		return ""
	}
	if v, ok := sel.RequiresExactMatch("metadata.name"); ok {
		return v
	}
	return ""
}

func applyMergePatchJSON(orig any, patchBytes []byte, out any) (specChanged bool, err error) {
	origBytes, err := json.Marshal(orig)
	if err != nil {
		return false, err
	}
	var baseMap map[string]any
	if err := json.Unmarshal(origBytes, &baseMap); err != nil {
		return false, err
	}
	var patchMap map[string]any
	if err := json.Unmarshal(patchBytes, &patchMap); err != nil {
		return false, err
	}

	if metaPatch, ok := patchMap["metadata"].(map[string]any); ok {
		baseMeta, _ := baseMap["metadata"].(map[string]any)
		if rv, ok := metaPatch["resourceVersion"].(string); ok && rv != "" {
			if curRV, _ := baseMeta["resourceVersion"].(string); curRV != "" && curRV != rv {
				return false, apierrors.NewConflict(schema.GroupResource{Resource: "object"}, "", errors.New("resourceVersion mismatch"))
			}
		}
		if uid, ok := metaPatch["uid"].(string); ok && uid != "" {
			if curUID, _ := baseMeta["uid"].(string); curUID != "" && curUID != uid {
				return false, apierrors.NewConflict(schema.GroupResource{Resource: "object"}, "", errors.New("uid mismatch"))
			}
		}
	}

	if _, hasSpec := patchMap["spec"]; hasSpec {
		specChanged = true
	}
	merged := mergePatchMaps(baseMap, patchMap)
	mergedBytes, err := json.Marshal(merged)
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(mergedBytes, out); err != nil {
		return false, err
	}
	return specChanged, nil
}

func mergePatchMaps(base, patch map[string]any) map[string]any {
	if base == nil {
		base = make(map[string]any, len(patch))
	}
	for k, v := range patch {
		if v == nil {
			delete(base, k)
			continue
		}
		if subPatch, ok := v.(map[string]any); ok {
			subBase, _ := base[k].(map[string]any)
			base[k] = mergePatchMaps(subBase, subPatch)
			continue
		}
		base[k] = v
	}
	return base
}

func paginateSlice[T any](items []T, opts metav1.ListOptions) ([]T, string) {
	start := 0
	if opts.Continue != "" {
		if n, err := strconv.Atoi(opts.Continue); err == nil && n >= 0 {
			start = n
		}
	}
	if start >= len(items) {
		return nil, ""
	}
	end := len(items)
	var next string
	if opts.Limit > 0 && start+int(opts.Limit) < end {
		end = start + int(opts.Limit)
		next = strconv.Itoa(end)
	}
	return items[start:end], next
}

func matchLabelSelector(raw string, lbls map[string]string) bool {
	if raw == "" {
		return true
	}
	sel, err := labels.Parse(raw)
	if err != nil {
		return false
	}
	return sel.Matches(labels.Set(lbls))
}

func (fc *fakeClient) GetPV(_ context.Context, name string) (*corev1.PersistentVolume, error) {
	if fc.hooks.getPV != nil {
		return fc.hooks.getPV(name)
	}
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	pv, ok := fc.pvs[name]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumes"}, name)
	}
	return pv.DeepCopy(), nil
}

func (fc *fakeClient) ListPVs(_ context.Context, opts metav1.ListOptions) (*corev1.PersistentVolumeList, error) {
	fc.mu.Lock()
	fc.hooks.countListPV++
	all := make([]corev1.PersistentVolume, 0, len(fc.pvs))
	for _, pv := range fc.pvs {
		if matchLabelSelector(opts.LabelSelector, pv.Labels) {
			all = append(all, *pv.DeepCopy())
		}
	}
	rv := strconv.FormatInt(fc.rvSeq, 10)
	fc.mu.Unlock()

	slices.SortFunc(all, func(a, b corev1.PersistentVolume) int { return cmp.Compare(a.Name, b.Name) })
	page, cont := paginateSlice(all, opts)
	return &corev1.PersistentVolumeList{
		ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: cont},
		Items:    page,
	}, nil
}

func (fc *fakeClient) PatchPV(_ context.Context, name string, patch []byte) (*corev1.PersistentVolume, error) {
	if fc.hooks.patchPV != nil {
		if err := fc.hooks.patchPV(name, patch); err != nil {
			return nil, err
		}
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	pv, ok := fc.pvs[name]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumes"}, name)
	}
	var updated corev1.PersistentVolume
	if _, err := applyMergePatchJSON(pv, patch, &updated); err != nil {
		return nil, err
	}
	updated.ResourceVersion = fc.nextRVLocked()
	fc.pvs[name] = &updated
	fc.broadcastLocked(fc.pvWatch, &fc.pvEvents, watch.Modified, "", name, &updated)
	return updated.DeepCopy(), nil
}

func (fc *fakeClient) WatchPV(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	if fc.hooks.disableW {
		return nil, errors.New("watch disabled")
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.registerWatchLocked(&fc.pvWatch, fc.pvEvents, "", opts), nil
}

func (fc *fakeClient) GetPVC(_ context.Context, ns, name string) (*corev1.PersistentVolumeClaim, error) {
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	pvc, ok := fc.pvcs[types.NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, name)
	}
	return pvc.DeepCopy(), nil
}

func (fc *fakeClient) CreatePVC(_ context.Context, ns string, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	cp := pvc.DeepCopy()
	cp.Namespace = ns
	if fc.hooks.createPVC != nil {
		if err := fc.hooks.createPVC(ns, cp); err != nil {
			return nil, err
		}
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: cp.Name}
	if _, exists := fc.pvcs[key]; exists {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "persistentvolumeclaims"}, cp.Name)
	}
	cp.ResourceVersion = fc.nextRVLocked()
	if cp.UID == "" {
		cp.UID = types.UID("uid-pvc-" + cp.ResourceVersion)
	}
	fc.pvcs[key] = cp
	fc.broadcastLocked(fc.pvcWatch, &fc.pvcEvents, watch.Added, ns, cp.Name, cp)
	return cp.DeepCopy(), nil
}

func (fc *fakeClient) PatchPVC(_ context.Context, ns, name string, patch []byte) (*corev1.PersistentVolumeClaim, error) {
	if fc.hooks.patchPVC != nil {
		if err := fc.hooks.patchPVC(ns, name, patch); err != nil {
			return nil, err
		}
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	pvc, ok := fc.pvcs[key]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, name)
	}
	var updated corev1.PersistentVolumeClaim
	if _, err := applyMergePatchJSON(pvc, patch, &updated); err != nil {
		return nil, err
	}
	updated.ResourceVersion = fc.nextRVLocked()
	fc.pvcs[key] = &updated
	fc.broadcastLocked(fc.pvcWatch, &fc.pvcEvents, watch.Modified, ns, name, &updated)
	return updated.DeepCopy(), nil
}

func (fc *fakeClient) DeletePVC(_ context.Context, ns, name string, opts metav1.DeleteOptions) error {
	if fc.hooks.deletePVC != nil {
		if err := fc.hooks.deletePVC(ns, name, opts); err != nil {
			return err
		}
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	pvc, ok := fc.pvcs[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, name)
	}
	if opts.Preconditions != nil {
		if opts.Preconditions.UID != nil && pvc.UID != *opts.Preconditions.UID {
			return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, name, errors.New("uid precondition failed"))
		}
		if opts.Preconditions.ResourceVersion != nil && pvc.ResourceVersion != *opts.Preconditions.ResourceVersion {
			return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, name, errors.New("resourceVersion precondition failed"))
		}
	}
	delete(fc.pvcs, key)
	fc.nextRVLocked()
	fc.broadcastLocked(fc.pvcWatch, &fc.pvcEvents, watch.Deleted, ns, name, pvc)
	return nil
}

func (fc *fakeClient) WatchPVC(_ context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error) {
	if fc.hooks.disableW {
		return nil, errors.New("watch disabled")
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.registerWatchLocked(&fc.pvcWatch, fc.pvcEvents, ns, opts), nil
}

func (fc *fakeClient) GetNamespace(_ context.Context, name string) (*corev1.Namespace, error) {
	fc.mu.Lock()
	fc.hooks.countGetNS++
	ns, ok := fc.nss[name]
	fc.mu.Unlock()
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, name)
	}
	return ns.DeepCopy(), nil
}

func (fc *fakeClient) ListNamespaceMeta(_ context.Context, opts metav1.ListOptions) (*metav1.PartialObjectMetadataList, error) {
	fc.mu.Lock()
	fc.hooks.countListNS++
	all := make([]metav1.PartialObjectMetadata, 0, len(fc.nss))
	for _, ns := range fc.nss {
		all = append(all, metav1.PartialObjectMetadata{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
			ObjectMeta: *ns.ObjectMeta.DeepCopy(),
		})
	}
	rv := strconv.FormatInt(fc.rvSeq, 10)
	fc.mu.Unlock()

	slices.SortFunc(all, func(a, b metav1.PartialObjectMetadata) int { return cmp.Compare(a.Name, b.Name) })
	page, cont := paginateSlice(all, opts)
	return &metav1.PartialObjectMetadataList{
		ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: cont},
		Items:    page,
	}, nil
}

func (fc *fakeClient) GetTrashedVolume(_ context.Context, ns, name string) (*voltrashv1alpha1.TrashedVolume, error) {
	fc.mu.Lock()
	fc.hooks.countGetTV++
	tv, ok := fc.tvs[types.NamespacedName{Namespace: ns, Name: name}]
	fc.mu.Unlock()
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: trashedVolumesRes}, name)
	}
	return tv.DeepCopy(), nil
}

func (fc *fakeClient) ListTrashedVolumes(_ context.Context, ns string, opts metav1.ListOptions) (*voltrashv1alpha1.TrashedVolumeList, error) {
	fc.mu.Lock()
	fc.hooks.countListTV++
	all := make([]voltrashv1alpha1.TrashedVolume, 0, len(fc.tvs))
	for _, tv := range fc.tvs {
		if ns != "" && tv.Namespace != ns {
			continue
		}
		if matchLabelSelector(opts.LabelSelector, tv.Labels) {
			all = append(all, *tv.DeepCopy())
		}
	}
	rv := strconv.FormatInt(fc.rvSeq, 10)
	fc.mu.Unlock()

	slices.SortFunc(all, func(a, b voltrashv1alpha1.TrashedVolume) int {
		if d := cmp.Compare(a.Namespace, b.Namespace); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	page, cont := paginateSlice(all, opts)
	return &voltrashv1alpha1.TrashedVolumeList{
		ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: cont},
		Items:    page,
	}, nil
}

func (fc *fakeClient) PatchTrashedVolume(_ context.Context, ns, name string, patch []byte) (*voltrashv1alpha1.TrashedVolume, error) {
	if fc.hooks.patchTV != nil {
		if err := fc.hooks.patchTV(ns, name, patch); err != nil {
			return nil, err
		}
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	tv, ok := fc.tvs[key]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: trashedVolumesRes}, name)
	}
	var updated voltrashv1alpha1.TrashedVolume
	specChanged, err := applyMergePatchJSON(tv, patch, &updated)
	if err != nil {
		return nil, err
	}
	if specChanged && updated.Generation > 0 {
		updated.Generation++
	}
	updated.ResourceVersion = fc.nextRVLocked()
	fc.tvs[key] = &updated
	fc.broadcastLocked(fc.tvWatch, &fc.tvEvents, watch.Modified, ns, name, &updated)
	return updated.DeepCopy(), nil
}

func (fc *fakeClient) DeleteTrashedVolume(_ context.Context, ns, name string, opts metav1.DeleteOptions) error {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	tv, ok := fc.tvs[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: trashedVolumesRes}, name)
	}
	if opts.Preconditions != nil {
		if opts.Preconditions.UID != nil && tv.UID != *opts.Preconditions.UID {
			return apierrors.NewConflict(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: trashedVolumesRes}, name, errors.New("uid precondition failed"))
		}
		if opts.Preconditions.ResourceVersion != nil && tv.ResourceVersion != *opts.Preconditions.ResourceVersion {
			return apierrors.NewConflict(schema.GroupResource{Group: voltrashv1alpha1.GroupVersion.Group, Resource: trashedVolumesRes}, name, errors.New("resourceVersion precondition failed"))
		}
	}
	delete(fc.tvs, key)
	fc.nextRVLocked()
	fc.broadcastLocked(fc.tvWatch, &fc.tvEvents, watch.Deleted, ns, name, tv)
	return nil
}

func (fc *fakeClient) WatchTrashedVolumes(_ context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error) {
	if fc.hooks.disableW {
		return nil, errors.New("watch disabled")
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.registerWatchLocked(&fc.tvWatch, fc.tvEvents, ns, opts), nil
}

// Test mutation helpers (simulate controller / kube-controller-manager state changes).

func (fc *fakeClient) mutateTV(ns, name string, fn func(*voltrashv1alpha1.TrashedVolume)) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	tv, ok := fc.tvs[key]
	if !ok {
		return
	}
	cp := tv.DeepCopy()
	fn(cp)
	cp.ResourceVersion = fc.nextRVLocked()
	fc.tvs[key] = cp
	fc.broadcastLocked(fc.tvWatch, &fc.tvEvents, watch.Modified, ns, name, cp)
}

func (fc *fakeClient) deleteTV(ns, name string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	tv, ok := fc.tvs[key]
	if !ok {
		return
	}
	delete(fc.tvs, key)
	fc.nextRVLocked()
	fc.broadcastLocked(fc.tvWatch, &fc.tvEvents, watch.Deleted, ns, name, tv)
}

func (fc *fakeClient) mutatePV(name string, fn func(*corev1.PersistentVolume)) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	pv, ok := fc.pvs[name]
	if !ok {
		return
	}
	cp := pv.DeepCopy()
	fn(cp)
	cp.ResourceVersion = fc.nextRVLocked()
	fc.pvs[name] = cp
	fc.broadcastLocked(fc.pvWatch, &fc.pvEvents, watch.Modified, "", name, cp)
}

func (fc *fakeClient) mutatePVC(ns, name string, fn func(*corev1.PersistentVolumeClaim)) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := types.NamespacedName{Namespace: ns, Name: name}
	pvc, ok := fc.pvcs[key]
	if !ok {
		return
	}
	cp := pvc.DeepCopy()
	fn(cp)
	cp.ResourceVersion = fc.nextRVLocked()
	fc.pvcs[key] = cp
	fc.broadcastLocked(fc.pvcWatch, &fc.pvcEvents, watch.Modified, ns, name, cp)
}

type testHarness struct {
	app *App
	c   *fakeClient
	in  *bytes.Buffer
	out *bytes.Buffer
	err *bytes.Buffer
}

func newTestHarness(t *testing.T, defaultNS string, hooks fakeHooks, objs ...runtime.Object) *testHarness {
	t.Helper()
	fc := newFakeClient(hooks, objs...)
	inBuf := &bytes.Buffer{}
	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}

	app := &App{
		ClientFactory: func(GlobalOptions) (Client, string, error) {
			return fc, defaultNS, nil
		},
		In:           inBuf,
		Out:          outBuf,
		Err:          errBuf,
		Now:          func() time.Time { return fixedNow },
		PollInterval: 2 * time.Millisecond,
		Version:      VersionInfo{Version: "v0.2.0-test", Commit: "abc1234", Date: "2026-12-10"},
	}
	return &testHarness{app: app, c: fc, in: inBuf, out: outBuf, err: errBuf}
}

func makeNS(name string, uid types.UID, terminating bool) *corev1.Namespace {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			UID:  uid,
		},
	}
	if terminating {
		ns.DeletionTimestamp = new(metav1.NewTime(fixedNow))
		ns.Finalizers = []string{"kubernetes"}
	}
	return ns
}

func makeTV(ns, name, claim, pv, sc, capStr string, uid types.UID, trashedAt, expireAt time.Time, phase voltrashv1alpha1.TrashedVolumePhase) *voltrashv1alpha1.TrashedVolume {
	return &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  ns,
			Name:       name,
			UID:        uid,
			Generation: 1,
		},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        claim,
			VolumeName:       pv,
			Capacity:         resource.MustParse(capStr),
			StorageClassName: sc,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:       corev1.PersistentVolumeFilesystem,
			TrashedAt:        metav1.NewTime(trashedAt),
			ExpireAt:         metav1.NewTime(expireAt),
		},
		Status: voltrashv1alpha1.TrashedVolumeStatus{
			ObservedGeneration: 1,
			Phase:              phase,
			ExpireAt:           new(metav1.NewTime(expireAt)),
		},
	}
}

func makeTrashedPV(pvName, origNS, origClaim string, origClaimUID, nsUID types.UID, tvName, tvUID string, expireAt time.Time) *corev1.PersistentVolume {
	ann := map[string]string{
		trash.AnnotationOriginalReclaimPolicy: string(corev1.PersistentVolumeReclaimDelete),
		trash.AnnotationTrashedAt:             fixedNow.Add(-24 * time.Hour).Format(time.RFC3339),
		trash.AnnotationExpireAt:              expireAt.Format(time.RFC3339),
		trash.AnnotationClaimUID:              string(origClaimUID),
	}
	if nsUID != "" {
		ann[trash.AnnotationNamespaceUID] = string(nsUID)
	}
	if tvName != "" {
		ann[trash.AnnotationTrashedVolume] = tvName
	}
	if tvUID != "" {
		ann[trash.AnnotationTrashedVolumeUID] = tvUID
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            pvName,
			ResourceVersion: "100",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: ann,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("10Gi"),
			},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "standard",
			VolumeMode:                    new(corev1.PersistentVolumeFilesystem),
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  origNS,
				Name:       origClaim,
				UID:        origClaimUID,
			},
		},
		Status: corev1.PersistentVolumeStatus{
			Phase: corev1.VolumeReleased,
		},
	}
}

func TestFormatRemaining(t *testing.T) {
	tests := []struct {
		name     string
		expireAt time.Time
		want     string
	}{
		{name: "zero", expireAt: time.Time{}, want: "-"},
		{name: "expired-past", expireAt: fixedNow.Add(-5 * time.Minute), want: "EXPIRED"},
		{name: "expired-exact", expireAt: fixedNow, want: "EXPIRED"},
		{name: "subsecond", expireAt: fixedNow.Add(300 * time.Millisecond), want: "1s"},
		{name: "seconds", expireAt: fixedNow.Add(42 * time.Second), want: "42s"},
		{name: "minutes", expireAt: fixedNow.Add(45*time.Minute + 20*time.Second), want: "45m"},
		{name: "hours-exact", expireAt: fixedNow.Add(3 * time.Hour), want: "3h"},
		{name: "hours-minutes", expireAt: fixedNow.Add(5*time.Hour + 20*time.Minute), want: "5h20m"},
		{name: "days-exact", expireAt: fixedNow.Add(7 * 24 * time.Hour), want: "7d"},
		{name: "days-hours", expireAt: fixedNow.Add(6*24*time.Hour + 12*time.Hour + 30*time.Minute), want: "6d12h"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatRemaining(tc.expireAt, fixedNow); got != tc.want {
				t.Fatalf("formatRemaining() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSanitizeTerminal(t *testing.T) {
	got := sanitizeTerminal("bad\x1b[31mred\x1b[0m\tline\nnext\r")
	want := "badred line next "
	if got != want {
		t.Fatalf("sanitizeTerminal() = %q, want %q", got, want)
	}
}

func TestCLISchemeEncodesCoreV1ListOptionsAndDecodesPartialObjectMetadataList(t *testing.T) {
	params, err := cliParamCodec.EncodeParameters(&metav1.ListOptions{Limit: 500, Continue: "tok"}, corev1.SchemeGroupVersion)
	if err != nil {
		t.Fatalf("EncodeParameters(core/v1 ListOptions) error = %v", err)
	}
	if params.Get("limit") != "500" || params.Get("continue") != "tok" {
		t.Fatalf("unexpected encoded params: %v", params)
	}

	raw := []byte(`{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadataList","items":[{"metadata":{"name":"demo","uid":"ns-uid-1"}}]}`)
	obj, _, err := cliCodecs.UniversalDeserializer().Decode(raw, nil, nil)
	if err != nil {
		t.Fatalf("Decode(PartialObjectMetadataList) error = %v", err)
	}
	list, ok := obj.(*metav1.PartialObjectMetadataList)
	if !ok || len(list.Items) != 1 || list.Items[0].Name != "demo" || list.Items[0].UID != "ns-uid-1" {
		t.Fatalf("unexpected decoded metadata list: %#v", obj)
	}
}

func TestVersionAndRootHelp(t *testing.T) {
	t.Run("root-help-default-and-help-help", func(t *testing.T) {
		h := newTestHarness(t, "default", fakeHooks{})
		if err := h.app.Run(context.Background(), nil); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if !strings.Contains(h.out.String(), "recover-orphan") {
			t.Fatalf("expected usage to list subcommands, got:\n%s", h.out.String())
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"help", "help"}); err != nil {
			t.Fatalf("help help error = %v", err)
		}
		if !strings.Contains(h.out.String(), "kubectl-voltrash") {
			t.Fatalf("expected root usage for 'help help', got:\n%s", h.out.String())
		}
	})

	t.Run("help-subcommand", func(t *testing.T) {
		h := newTestHarness(t, "default", fakeHooks{})
		if err := h.app.Run(context.Background(), []string{"help", "restore"}); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if !strings.Contains(h.out.String(), "--as") {
			t.Fatalf("expected restore help, got:\n%s", h.out.String())
		}
	})

	t.Run("unknown-command", func(t *testing.T) {
		h := newTestHarness(t, "default", fakeHooks{})
		err := h.app.Run(context.Background(), []string{"bogus"})
		if err == nil || !strings.Contains(err.Error(), "unknown command") {
			t.Fatalf("expected unknown command error, got %v", err)
		}
	})

	t.Run("version-text-json-yaml-and-flag-validation", func(t *testing.T) {
		h := newTestHarness(t, "default", fakeHooks{})
		if err := h.app.Run(context.Background(), []string{"version"}); err != nil {
			t.Fatalf("version error = %v", err)
		}
		if !strings.Contains(h.out.String(), "kubectl-voltrash v0.2.0-test (commit: abc1234, date: 2026-12-10)") {
			t.Fatalf("unexpected version output: %q", h.out.String())
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"version", "-o", "json"}); err != nil {
			t.Fatalf("version -o json error = %v", err)
		}
		var ver VersionInfo
		if err := json.Unmarshal(h.out.Bytes(), &ver); err != nil {
			t.Fatalf("unmarshal version json: %v", err)
		}
		if ver.Version != "v0.2.0-test" || ver.Commit != "abc1234" {
			t.Fatalf("unexpected version json: %+v", ver)
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"version", "-o", "yaml"}); err != nil {
			t.Fatalf("version -o yaml error = %v", err)
		}
		if !strings.Contains(h.out.String(), "version: v0.2.0-test") {
			t.Fatalf("unexpected version yaml:\n%s", h.out.String())
		}

		if err := h.app.Run(context.Background(), []string{"version", "-o", "wide"}); err == nil {
			t.Fatal("expected error for version -o wide")
		}
		if err := h.app.Run(context.Background(), []string{"-n", "demo", "version"}); err == nil {
			t.Fatal("expected error for -n demo version")
		}
		if err := h.app.Run(context.Background(), []string{"--version", "extra"}); err == nil {
			t.Fatal("expected error for trailing args with --version")
		}
	})

	t.Run("version-partial-commit-and-dev-default", func(t *testing.T) {
		h := newTestHarness(t, "default", fakeHooks{})
		h.app.Version = VersionInfo{Version: "dev", Commit: "none", Date: "unknown"}
		if err := h.app.Run(context.Background(), []string{"--version"}); err != nil {
			t.Fatalf("--version error = %v", err)
		}
		if got := strings.TrimSpace(h.out.String()); got != "kubectl-voltrash dev" {
			t.Fatalf("got %q, want %q", got, "kubectl-voltrash dev")
		}

		h.out.Reset()
		h.app.Version = VersionInfo{Version: "v1.0.0", Commit: "deadbeef", Date: "unknown"}
		if err := h.app.Run(context.Background(), []string{"version"}); err != nil {
			t.Fatalf("version error = %v", err)
		}
		if got := strings.TrimSpace(h.out.String()); got != "kubectl-voltrash v1.0.0 (commit: deadbeef)" {
			t.Fatalf("got %q, want partial metadata without empty date", got)
		}
	})
}
