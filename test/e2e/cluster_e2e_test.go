//go:build e2e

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

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	defaultClusterStorageClass = "shared-nfs"
	defaultClusterPodImage     = "busybox:1.36"
	operatorNamespace          = "voltrash-system"
	staticPVLabelKey           = "voltrash-e2e-static"
)

type clusterEnv struct {
	t            *testing.T
	runID        string
	prefix       string
	kubeconfig   string
	kubeContext  string
	storageClass string
	podImage     string
	restCfg      *rest.Config
	client       client.Client
	clientset    kubernetes.Interface

	mu            sync.Mutex
	namespaces    []string
	storageClasss []string
}

func newClusterEnv(t *testing.T) *clusterEnv {
	t.Helper()
	if os.Getenv("E2E_SKIP_CLUSTER") == "1" {
		t.Skip("skipping live cluster E2E tests (E2E_SKIP_CLUSTER=1)")
	}

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kc := os.Getenv("KUBECONFIG"); kc != "" {
		loadingRules.ExplicitPath = kc
	}
	kubeContext := os.Getenv("E2E_KUBE_CONTEXT")
	overrides := &clientcmd.ConfigOverrides{CurrentContext: kubeContext}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		t.Fatalf("load cluster kubeconfig: %v", err)
	}
	restCfg.QPS = 50
	restCfg.Burst = 100

	cli, err := client.New(restCfg, client.Options{Scheme: e2eScheme})
	if err != nil {
		t.Fatalf("create cluster client: %v", err)
	}
	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("create cluster clientset: %v", err)
	}

	sc := resolveClusterStorageClass(t, cli)
	img := os.Getenv("E2E_POD_IMAGE")
	if img == "" {
		img = defaultClusterPodImage
	}

	rid := newRunID(t)
	env := &clusterEnv{
		t:            t,
		runID:        rid,
		prefix:       fmt.Sprintf(e2ePrefixFormat, rid),
		kubeconfig:   os.Getenv("KUBECONFIG"),
		kubeContext:  kubeContext,
		storageClass: sc,
		podImage:     img,
		restCfg:      restCfg,
		client:       cli,
		clientset:    cs,
	}
	t.Cleanup(env.cleanup)
	return env
}

func (e *clusterEnv) nsName(suffix string) string {
	return e.prefix + "-" + suffix
}

func (e *clusterEnv) trackNamespace(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if slices.Contains(e.namespaces, name) {
		return
	}
	e.namespaces = append(e.namespaces, name)
}

func (e *clusterEnv) createNamespace(suffix string, labels, annotations map[string]string) *corev1.Namespace {
	e.t.Helper()
	name := e.nsName(suffix)
	lbls := map[string]string{e2eRunLabelKey: e.runID}
	maps.Copy(lbls, labels)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      lbls,
			Annotations: annotations,
		},
	}
	if err := e.client.Create(context.Background(), ns); err != nil {
		e.t.Fatalf("create namespace %s: %v", name, err)
	}
	e.trackNamespace(name)
	return ns
}

func (e *clusterEnv) createTempStorageClass(suffix string, labels, annotations map[string]string) string {
	e.t.Helper()
	name := e.prefix + "-sc-" + suffix
	lbls := map[string]string{e2eRunLabelKey: e.runID}
	maps.Copy(lbls, labels)
	reclaim := corev1.PersistentVolumeReclaimDelete
	bindMode := storagev1.VolumeBindingImmediate
	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      lbls,
			Annotations: annotations,
		},
		Provisioner:       "voltrash-e2e.invalid/static",
		ReclaimPolicy:     &reclaim,
		VolumeBindingMode: &bindMode,
	}
	if err := e.client.Create(context.Background(), sc); err != nil {
		e.t.Fatalf("create temp storageclass %s: %v", name, err)
	}
	e.mu.Lock()
	e.storageClasss = append(e.storageClasss, name)
	e.mu.Unlock()
	return name
}

func (e *clusterEnv) createPVC(ns, name, scName, size string, labels map[string]string) *corev1.PersistentVolumeClaim {
	e.t.Helper()
	if scName == "" {
		scName = e.storageClass
	}
	if size == "" {
		size = "100Mi"
	}
	lbls := map[string]string{e2eRunLabelKey: e.runID}
	maps.Copy(lbls, labels)
	scCopy := scName
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    lbls,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &scCopy,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		},
	}
	if err := e.client.Create(context.Background(), pvc); err != nil {
		e.t.Fatalf("create pvc %s/%s: %v", ns, name, err)
	}
	return pvc
}

func (e *clusterEnv) createStaticPV(name, scName, size string, reclaim corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolume {
	e.t.Helper()
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				e2eRunLabelKey:   e.runID,
				staticPVLabelKey: "true",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName:              scName,
			PersistentVolumeReclaimPolicy: reclaim,
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/" + name},
			},
		},
	}
	if err := e.client.Create(context.Background(), pv); err != nil {
		e.t.Fatalf("create static pv %s: %v", name, err)
	}
	return pv
}

func (e *clusterEnv) waitPVCBound(ns, name string, timeout time.Duration) (*corev1.PersistentVolumeClaim, string) {
	e.t.Helper()
	var bound *corev1.PersistentVolumeClaim
	eventually(e.t, timeout, 300*time.Millisecond, fmt.Sprintf("pvc %s/%s bound", ns, name), func() error {
		var pvc corev1.PersistentVolumeClaim
		if err := e.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &pvc); err != nil {
			return err
		}
		if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
			return fmt.Errorf("phase=%s volumeName=%q", pvc.Status.Phase, pvc.Spec.VolumeName)
		}
		bound = pvc.DeepCopy()
		return nil
	})
	return bound, bound.Spec.VolumeName
}

func (e *clusterEnv) waitPVManaged(pvName string, timeout time.Duration) {
	e.t.Helper()
	eventually(e.t, timeout, 300*time.Millisecond, "pv "+pvName+" managed", func() error {
		var pv corev1.PersistentVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if !trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			return fmt.Errorf("managed=%v policy=%s", trash.IsManaged(pv.Labels), pv.Spec.PersistentVolumeReclaimPolicy)
		}
		return nil
	})
}

func (e *clusterEnv) waitPVDeleted(pvName string, timeout time.Duration) {
	e.t.Helper()
	eventually(e.t, timeout, 500*time.Millisecond, "pv "+pvName+" deleted by provisioner", func() error {
		var pv corev1.PersistentVolume
		err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("pv %s still exists (phase=%s policy=%s labels=%v)",
			pvName, pv.Status.Phase, pv.Spec.PersistentVolumeReclaimPolicy, pv.Labels)
	})
}

func (e *clusterEnv) waitTrashedVolume(ns, pvName string, timeout time.Duration) *voltrashv1alpha1.TrashedVolume {
	e.t.Helper()
	var found *voltrashv1alpha1.TrashedVolume
	eventually(e.t, timeout, 300*time.Millisecond, fmt.Sprintf("TrashedVolume for pv %s in %s", pvName, ns), func() error {
		var pv corev1.PersistentVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if !trash.IsTrashed(pv.Labels) {
			return fmt.Errorf("pv %s not yet trashed (phase=%s labels=%v)", pvName, pv.Status.Phase, pv.Labels)
		}
		tvName := pv.Annotations[trash.AnnotationTrashedVolume]
		if tvName == "" {
			return fmt.Errorf("pv %s missing trashed-volume annotation", pvName)
		}
		var tv voltrashv1alpha1.TrashedVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: tvName}, &tv); err != nil {
			return err
		}
		if tv.Status.Phase == "" {
			return fmt.Errorf("tv %s/%s status.phase empty", ns, tvName)
		}
		found = tv.DeepCopy()
		return nil
	})
	return found
}

// runDataPod mounts pvcName at /data in a busybox Pod, executes script, asserts
// PodSucceeded, returns captured stdout logs, and deletes the Pod.
func (e *clusterEnv) runDataPod(ns, podName, pvcName, script string) string {
	e.t.Helper()
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: ns,
			Labels:    map[string]string{e2eRunLabelKey: e.runID},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:            "worker",
					Image:           e.podImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{"sh", "-ec", script},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("10m"),
							corev1.ResourceMemory: resource.MustParse("16Mi"),
						},
					},
					VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
					},
				},
			},
		},
	}
	if err := e.client.Create(ctx, pod); err != nil {
		e.t.Fatalf("create pod %s/%s: %v", ns, podName, err)
	}
	defer func() {
		zero := int64(0)
		_ = e.client.Delete(context.Background(), pod, &client.DeleteOptions{GracePeriodSeconds: &zero})
	}()

	var podFailed bool
	var failedNode string
	eventually(e.t, 90*time.Second, 500*time.Millisecond, fmt.Sprintf("pod %s/%s completed", ns, podName), func() error {
		var cur corev1.Pod
		if err := e.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: podName}, &cur); err != nil {
			return err
		}
		switch cur.Status.Phase {
		case corev1.PodSucceeded:
			return nil
		case corev1.PodFailed:
			podFailed = true
			failedNode = cur.Spec.NodeName
			return nil
		default:
			return fmt.Errorf("pod %s/%s phase=%s node=%s", ns, podName, cur.Status.Phase, cur.Spec.NodeName)
		}
	})

	stream, err := e.clientset.CoreV1().Pods(ns).GetLogs(podName, &corev1.PodLogOptions{Container: "worker"}).Stream(ctx)
	if err != nil {
		e.t.Fatalf("read logs for pod %s/%s (failed=%v node=%s): %v", ns, podName, podFailed, failedNode, err)
	}
	defer func() { _ = stream.Close() }()
	raw, err := io.ReadAll(stream)
	if err != nil {
		e.t.Fatalf("read pod log stream: %v", err)
	}
	if podFailed {
		var pvc corev1.PersistentVolumeClaim
		_ = e.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: pvcName}, &pvc)
		e.t.Fatalf("pod %s/%s failed on node %s (pvc=%s volumeName=%s phase=%s)\nlogs:\n%s",
			ns, podName, failedNode, pvcName, pvc.Spec.VolumeName, pvc.Status.Phase, string(raw))
	}
	return string(raw)
}

func (e *clusterEnv) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	zero := int64(0)
	e.mu.Lock()
	namespaces := append([]string(nil), e.namespaces...)
	scs := append([]string(nil), e.storageClasss...)
	e.mu.Unlock()

	// 1. Delete Pods, TrashedVolumes, PVCs, and Namespaces for this run.
	for _, ns := range namespaces {
		var pods corev1.PodList
		if err := e.client.List(ctx, &pods, client.InNamespace(ns)); err == nil {
			for i := range pods.Items {
				_ = e.client.Delete(ctx, &pods.Items[i], &client.DeleteOptions{GracePeriodSeconds: &zero})
			}
		}
		var tvs voltrashv1alpha1.TrashedVolumeList
		if err := e.client.List(ctx, &tvs, client.InNamespace(ns)); err == nil {
			for i := range tvs.Items {
				_ = e.client.Delete(ctx, &tvs.Items[i])
			}
		}
		var pvcs corev1.PersistentVolumeClaimList
		if err := e.client.List(ctx, &pvcs, client.InNamespace(ns)); err == nil {
			for i := range pvcs.Items {
				_ = e.client.Delete(ctx, &pvcs.Items[i])
			}
		}
		_ = e.client.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}

	// 2. Sweep any remaining cluster PVs belonging to this run and wait for full reclamation.
	deadline := time.Now().Add(90 * time.Second)
	for {
		remainingNS := 0
		for _, ns := range namespaces {
			var cur corev1.Namespace
			if err := e.client.Get(ctx, types.NamespacedName{Name: ns}, &cur); err == nil {
				remainingNS++
			}
		}

		remainingPVs := 0
		var pvList corev1.PersistentVolumeList
		if err := e.client.List(ctx, &pvList); err == nil {
			for i := range pvList.Items {
				pv := &pvList.Items[i]
				owned := pv.Labels[e2eRunLabelKey] == e.runID ||
					(pv.Spec.ClaimRef != nil && strings.HasPrefix(pv.Spec.ClaimRef.Namespace, e.prefix+"-"))
				if !owned {
					continue
				}
				remainingPVs++
				isStatic := pv.Labels[staticPVLabelKey] == "true"
				if isStatic || pv.Status.Phase != corev1.VolumeBound {
					_ = revertOrDeletePV(ctx, e.client, pv, isStatic)
				}
			}
		}

		if remainingNS == 0 && remainingPVs == 0 {
			break
		}
		if time.Now().After(deadline) {
			e.t.Errorf("cleanup run %s timed out with remainingNS=%d remainingPVs=%d", e.runID, remainingNS, remainingPVs)
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// 3. Delete any temporary StorageClasses created by this run.
	for _, scName := range scs {
		_ = e.client.Delete(ctx, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: scName}})
	}
}

// TestE2EClusterFullDataLifecycle tests the full live-cluster data lifecycle on bz1-dev1:
// simultaneous NS+PVC apply, real Pod write/read data persistence, native pvc-protection
// Pod occupancy guard, CLI list/ls formats + >63-char PVC name fallback, extend (including
// CRD CEL timezone comparison and maxRetention rejection), restore with labels + 400-rune CJK
// annotations, RestoreConflict fast-fail, and rename-restore (--as) preserving data byte-for-byte.
func TestE2EClusterFullDataLifecycle(t *testing.T) {
	env := newClusterEnv(t)
	ctx := context.Background()

	// 1. Simultaneous Namespace + PVC creation (verifies cross-informer race fix).
	ns := env.createNamespace("life", nil, nil)
	env.createPVC(ns.Name, "data-pvc", "", "100Mi", nil)
	env.createPVC(ns.Name, "busy-pvc", "", "100Mi", nil)
	longPVCName := "long-pvc-name-exceeding-sixty-three-characters-for-e2e-filter-123456"
	env.createPVC(ns.Name, longPVCName, "", "100Mi", nil)

	_, dataPV := env.waitPVCBound(ns.Name, "data-pvc", 60*time.Second)
	_, busyPV := env.waitPVCBound(ns.Name, "busy-pvc", 60*time.Second)
	_, longPV := env.waitPVCBound(ns.Name, longPVCName, 60*time.Second)

	env.waitPVManaged(dataPV, 30*time.Second)
	env.waitPVManaged(busyPV, 30*time.Second)
	env.waitPVManaged(longPV, 30*time.Second)
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "PersistentVolume", dataPV, "Protected", 15*time.Second)

	// 2. Write unique sentinel data to data-pvc using a real Pod.
	sentinel := "voltrash-e2e-sentinel-" + env.runID + "-ok"
	env.runDataPod(ns.Name, "writer", "data-pvc", fmt.Sprintf("printf '%%s' '%s' > /data/sentinel.txt && sync", sentinel))

	// 3. Pod occupancy protection via native kubernetes.io/pvc-protection.
	holderPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-holder",
			Namespace: ns.Name,
			Labels:    map[string]string{e2eRunLabelKey: env.runID},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:            "holder",
					Image:           env.podImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{"sleep", "300"},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("10m"),
							corev1.ResourceMemory: resource.MustParse("16Mi"),
						},
					},
					VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "busy-pvc"},
					},
				},
			},
		},
	}
	if err := env.client.Create(ctx, holderPod); err != nil {
		t.Fatalf("create holder pod: %v", err)
	}
	eventually(t, 90*time.Second, 500*time.Millisecond, "holder pod running", func() error {
		var cur corev1.Pod
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "pvc-holder"}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != corev1.PodRunning {
			return fmt.Errorf("holder pod phase=%s", cur.Status.Phase)
		}
		return nil
	})
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "busy-pvc", Namespace: ns.Name},
	}); err != nil {
		t.Fatalf("delete busy-pvc: %v", err)
	}
	// While holder pod runs, busy-pvc must stay Terminating and busyPV must stay Bound (not trashed).
	consistently(t, 3*time.Second, 300*time.Millisecond, "busy-pvc held by pvc-protection while Pod runs", func() error {
		var pvc corev1.PersistentVolumeClaim
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "busy-pvc"}, &pvc); err != nil {
			return fmt.Errorf("busy-pvc disappeared while Pod still mounted it: %w", err)
		}
		if pvc.DeletionTimestamp.IsZero() {
			return fmt.Errorf("busy-pvc missing DeletionTimestamp")
		}
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: busyPV}, &pv); err != nil {
			return err
		}
		if trash.IsTrashed(pv.Labels) || pv.Status.Phase != corev1.VolumeBound {
			return fmt.Errorf("busyPV prematurely released/trashed: phase=%s labels=%v", pv.Status.Phase, pv.Labels)
		}
		return nil
	})
	zero := int64(0)
	if err := env.client.Delete(ctx, holderPod, &client.DeleteOptions{GracePeriodSeconds: &zero}); err != nil {
		t.Fatalf("delete holder pod: %v", err)
	}
	busyTV := env.waitTrashedVolume(ns.Name, busyPV, 45*time.Second)

	// 4. Delete data-pvc and longPVCName -> both enter trash.
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-pvc", Namespace: ns.Name},
	}); err != nil {
		t.Fatalf("delete data-pvc: %v", err)
	}
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: longPVCName, Namespace: ns.Name},
	}); err != nil {
		t.Fatalf("delete longPVC: %v", err)
	}
	dataTV := env.waitTrashedVolume(ns.Name, dataPV, 30*time.Second)
	longTV := env.waitTrashedVolume(ns.Name, longPV, 30*time.Second)

	if dataTV.Labels[trash.LabelStorageClass] != env.storageClass ||
		dataTV.Labels[trash.LabelClaim] != "data-pvc" ||
		dataTV.Labels[trash.LabelVolume] != dataPV {
		t.Fatalf("unexpected standardized labels on dataTV: %v", dataTV.Labels)
	}
	if readyCond := findCondition(dataTV.Status.Conditions, voltrashv1alpha1.ConditionTypeReady); readyCond == nil || readyCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected Ready=True on dataTV, got %+v", readyCond)
	}
	waitForEventReason(t, env.clientset, ns.Name, "TrashedVolume", dataTV.Name, "Trashed", 15*time.Second)

	// 5. CLI version + list/ls output formats & filters + >63-char PVC fallback.
	verOut := mustCLI(t, 15*time.Second, env.kubeconfig, env.kubeContext, "version", "-o", "json")
	if !strings.Contains(verOut, `"version"`) {
		t.Fatalf("unexpected version output: %s", verOut)
	}
	for _, fmtArg := range []string{"table", "wide", "yaml"} {
		out := mustCLI(t, 20*time.Second, env.kubeconfig, env.kubeContext, "ls", "-n", ns.Name, "-o", fmtArg)
		if !strings.Contains(out, dataTV.Name) {
			t.Fatalf("list -o %s missing %s:\n%s", fmtArg, dataTV.Name, out)
		}
	}
	jsonOut := mustCLI(t, 20*time.Second, env.kubeconfig, env.kubeContext,
		"list", "-n", ns.Name, "--claim", "data-pvc", "--storage-class", env.storageClass, "--volume", dataPV, "-o", "json")
	var tvList voltrashv1alpha1.TrashedVolumeList
	if err := json.Unmarshal([]byte(jsonOut), &tvList); err != nil {
		t.Fatalf("parse list json: %v\n%s", err, jsonOut)
	}
	if len(tvList.Items) != 1 || tvList.Items[0].Name != dataTV.Name {
		t.Fatalf("filtered list returned %d items, want only %s", len(tvList.Items), dataTV.Name)
	}
	longOut := mustCLI(t, 20*time.Second, env.kubeconfig, env.kubeContext,
		"list", "-n", ns.Name, "--claim", longPVCName, "-o", "json")
	var longList voltrashv1alpha1.TrashedVolumeList
	if err := json.Unmarshal([]byte(longOut), &longList); err != nil {
		t.Fatalf("parse long list json: %v", err)
	}
	if len(longList.Items) != 1 || longList.Items[0].Name != longTV.Name {
		t.Fatalf(">63-char --claim filter returned %d items, want only %s", len(longList.Items), longTV.Name)
	}

	// 6. Extend via CLI + CRD CEL timezone offset regression + maxRetention rejection.
	mustCLI(t, 30*time.Second, env.kubeconfig, env.kubeContext,
		"extend", "-n", ns.Name, dataTV.Name, "--by", "2h", "--wait")
	var afterExt voltrashv1alpha1.TrashedVolume
	if err := env.client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: dataTV.Name}, &afterExt); err != nil {
		t.Fatal(err)
	}
	if extCond := findCondition(afterExt.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended); extCond == nil || extCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected RetentionExtended=True, got %+v", extCond)
	}
	if afterExt.Status.ExpireAt == nil || !afterExt.Status.ExpireAt.After(dataTV.Spec.ExpireAt.Time) {
		t.Fatalf("expected status.expireAt (%v) > spec.expireAt (%v)", afterExt.Status.ExpireAt, dataTV.Spec.ExpireAt)
	}

	// Timezone CEL regression: earlier instant in +08:00 must be rejected; later instant in -05:00 accepted!
	plus8 := time.FixedZone("UTC+8", 8*3600)
	minus5 := time.FixedZone("UTC-5", -5*3600)
	earlierTZ := dataTV.Spec.ExpireAt.Add(-1 * time.Hour).In(plus8).Format(time.RFC3339)
	if err := patchObjectJSON(ctx, env.client, &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: dataTV.Name},
	}, map[string]any{"spec": map[string]any{"extendUntil": earlierTZ}}); err == nil {
		t.Fatalf("expected CRD CEL to reject earlier extendUntil %s in +08:00", earlierTZ)
	}
	laterTZ := afterExt.Status.ExpireAt.Add(1 * time.Hour).In(minus5).Format(time.RFC3339)
	if err := patchObjectJSON(ctx, env.client, &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: dataTV.Name},
	}, map[string]any{"spec": map[string]any{"extendUntil": laterTZ}}); err != nil {
		t.Fatalf("expected CRD CEL to accept later extendUntil %s in -05:00: %v", laterTZ, err)
	}

	// Extending beyond maxRetention (720h) must be rejected by controller (ExtendRejected).
	resExtRej := runCLI(t, 30*time.Second, env.kubeconfig, env.kubeContext,
		"extend", "-n", ns.Name, busyTV.Name, "--by", "40d", "--wait")
	if resExtRej.Err == nil {
		t.Fatalf("expected extend --by 40d to be rejected beyond maxRetention")
	}
	waitForEventReason(t, env.clientset, ns.Name, "TrashedVolume", busyTV.Name, "ExtendRejected", 15*time.Second)

	// 7. Restore dataTV with app.kubernetes.io label + 400-rune CJK annotation -> verify byte-for-byte data!
	cjkNote := strings.Repeat("卷恢复验证数据", 57) // 399 runes, >1197 UTF-8 bytes (>1024 bytes, <=1024 runes!)
	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext,
		"restore", "-n", ns.Name, dataTV.Name,
		"--label", "app.kubernetes.io/name=e2e-restored",
		"--annotation", "example.com/cjk="+cjkNote,
		"--wait", "--timeout", "60s")

	var restoredPVC corev1.PersistentVolumeClaim
	if err := env.client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "data-pvc"}, &restoredPVC); err != nil {
		t.Fatalf("get restored data-pvc: %v", err)
	}
	if restoredPVC.Labels["app.kubernetes.io/name"] != "e2e-restored" {
		t.Fatalf("missing restored label: %v", restoredPVC.Labels)
	}
	if restoredPVC.Annotations["example.com/cjk"] != cjkNote {
		t.Fatalf("cjk annotation mismatch (len=%d)", len(restoredPVC.Annotations["example.com/cjk"]))
	}
	if restoredPVC.Annotations[trash.AnnotationRestoredFrom] != dataTV.Name {
		t.Fatalf("restored-from=%q, want %q", restoredPVC.Annotations[trash.AnnotationRestoredFrom], dataTV.Name)
	}
	var restoredPV corev1.PersistentVolume
	if err := env.client.Get(ctx, types.NamespacedName{Name: dataPV}, &restoredPV); err != nil {
		t.Fatal(err)
	}
	if !trash.IsManaged(restoredPV.Labels) || restoredPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("restored PV did not stay managed/Retain: labels=%v policy=%s",
			restoredPV.Labels, restoredPV.Spec.PersistentVolumeReclaimPolicy)
	}

	got1 := env.runDataPod(ns.Name, "reader-1", "data-pvc", "cat /data/sentinel.txt")
	if got1 != sentinel {
		t.Fatalf("data mismatch after restore: got %q, want %q", got1, sentinel)
	}

	// 8. Re-delete restored PVC -> re-enters trash -> create blocking PVC -> RestoreConflict -> rename-restore (--as)!
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-pvc", Namespace: ns.Name},
	}); err != nil {
		t.Fatal(err)
	}
	dataTV2 := env.waitTrashedVolume(ns.Name, dataPV, 30*time.Second)

	// Occupy original name "data-pvc" with a new PVC to trigger RestoreConflict.
	env.createPVC(ns.Name, "data-pvc", "", "100Mi", map[string]string{trash.LabelTrash: trash.ValueSkip})
	_, _ = env.waitPVCBound(ns.Name, "data-pvc", 60*time.Second)

	resConflict := runCLI(t, 30*time.Second, env.kubeconfig, env.kubeContext,
		"restore", "-n", ns.Name, dataTV2.Name, "--wait", "--timeout", "20s")
	if resConflict.Err == nil {
		t.Fatalf("expected restore --wait to fail with RestoreConflict")
	}
	eventually(t, 15*time.Second, 250*time.Millisecond, "dataTV2 RestoreConflict phase", func() error {
		var cur voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: dataTV2.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreConflict {
			return fmt.Errorf("phase=%s, want RestoreConflict", cur.Status.Phase)
		}
		return nil
	})

	// Rename-restore (--as) resolves RestoreConflict and preserves data byte-for-byte!
	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext,
		"restore", "-n", ns.Name, dataTV2.Name, "--as", "data-pvc-renamed", "--wait", "--timeout", "60s")
	got2 := env.runDataPod(ns.Name, "reader-2", "data-pvc-renamed", "cat /data/sentinel.txt")
	if got2 != sentinel {
		t.Fatalf("data mismatch after rename restore: got %q, want %q", got2, sentinel)
	}
}

// TestE2EClusterRetentionAndOptOut verifies 3-level retention precedence (Namespace valid/invalid/capped,
// StorageClass valid & skip), native Retain PV non-interference, PVC/Namespace trash=skip toggles,
// and kubectl-voltrash hard-delete (including Pending PVC cross-volume safety).
func TestE2EClusterRetentionAndOptOut(t *testing.T) {
	env := newClusterEnv(t)
	ctx := context.Background()

	// 1. Namespace valid (48h), invalid (fallback 168h + InvalidRetention), capped (2000h -> 720h + RetentionCapped).
	nsValid := env.createNamespace("ret-valid", nil, map[string]string{trash.AnnotationRetention: "48h"})
	nsInvalid := env.createNamespace("ret-inv", nil, map[string]string{trash.AnnotationRetention: "not-a-duration"})
	nsCapped := env.createNamespace("ret-cap", nil, map[string]string{trash.AnnotationRetention: "2000h"})
	nsSkip := env.createNamespace("ns-skip", map[string]string{trash.LabelTrash: trash.ValueSkip}, nil)

	env.createPVC(nsValid.Name, "pvc-v", "", "100Mi", nil)
	env.createPVC(nsInvalid.Name, "pvc-i", "", "100Mi", nil)
	env.createPVC(nsCapped.Name, "pvc-c", "", "100Mi", nil)
	env.createPVC(nsSkip.Name, "pvc-s", "", "100Mi", nil)

	_, pvV := env.waitPVCBound(nsValid.Name, "pvc-v", 60*time.Second)
	_, pvI := env.waitPVCBound(nsInvalid.Name, "pvc-i", 60*time.Second)
	_, pvC := env.waitPVCBound(nsCapped.Name, "pvc-c", 60*time.Second)
	_, pvS := env.waitPVCBound(nsSkip.Name, "pvc-s", 60*time.Second)

	env.waitPVManaged(pvV, 30*time.Second)
	env.waitPVManaged(pvI, 30*time.Second)
	env.waitPVManaged(pvC, 30*time.Second)

	// Namespace trash=skip PV stays unmanaged and deletes directly.
	consistently(t, 2*time.Second, 300*time.Millisecond, "ns-skip PV unmanaged", func() error {
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: pvS}, &pv); err != nil {
			return err
		}
		if trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			return fmt.Errorf("ns-skip PV unexpectedly managed")
		}
		return nil
	})
	_ = env.client.Delete(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: nsSkip.Name, Name: "pvc-s"}})
	env.waitPVDeleted(pvS, 45*time.Second)

	for _, pair := range [][2]string{{nsValid.Name, "pvc-v"}, {nsInvalid.Name, "pvc-i"}, {nsCapped.Name, "pvc-c"}} {
		if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: pair[0], Name: pair[1]},
		}); err != nil {
			t.Fatal(err)
		}
	}
	tvV := env.waitTrashedVolume(nsValid.Name, pvV, 30*time.Second)
	tvI := env.waitTrashedVolume(nsInvalid.Name, pvI, 30*time.Second)
	tvC := env.waitTrashedVolume(nsCapped.Name, pvC, 30*time.Second)

	assertDurationClose(t, "ns-valid retention", tvV.Spec.ExpireAt.Sub(tvV.Spec.TrashedAt.Time), 48*time.Hour, 5*time.Second)
	assertDurationClose(t, "ns-invalid fallback retention", tvI.Spec.ExpireAt.Sub(tvI.Spec.TrashedAt.Time), 168*time.Hour, 5*time.Second)
	assertDurationClose(t, "ns-capped retention", tvC.Spec.ExpireAt.Sub(tvC.Spec.TrashedAt.Time), 720*time.Hour, 5*time.Second)
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "Namespace", nsInvalid.Name, "InvalidRetention", 15*time.Second)
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "Namespace", nsCapped.Name, "RetentionCapped", 15*time.Second)

	// 2. StorageClass-level retention (36h), StorageClass trash=skip, and native Retain PV untouched.
	nsSC := env.createNamespace("sc-tier", nil, nil)
	scRet := env.createTempStorageClass("ret36", nil, map[string]string{trash.AnnotationRetention: "36h"})
	scSkip := env.createTempStorageClass("skip", map[string]string{trash.LabelTrash: trash.ValueSkip}, nil)
	scNative := env.createTempStorageClass("native-retain", nil, nil)

	pvSCRet := env.prefix + "-pv-scret"
	pvSCSkip := env.prefix + "-pv-scskip"
	pvNative := env.prefix + "-pv-native"
	env.createStaticPV(pvSCRet, scRet, "100Mi", corev1.PersistentVolumeReclaimDelete)
	env.createStaticPV(pvSCSkip, scSkip, "100Mi", corev1.PersistentVolumeReclaimDelete)
	env.createStaticPV(pvNative, scNative, "100Mi", corev1.PersistentVolumeReclaimRetain)

	env.createPVC(nsSC.Name, "pvc-scret", scRet, "100Mi", nil)
	env.createPVC(nsSC.Name, "pvc-scskip", scSkip, "100Mi", nil)
	env.createPVC(nsSC.Name, "pvc-native", scNative, "100Mi", nil)
	_, _ = env.waitPVCBound(nsSC.Name, "pvc-scret", 30*time.Second)
	_, _ = env.waitPVCBound(nsSC.Name, "pvc-scskip", 30*time.Second)
	_, _ = env.waitPVCBound(nsSC.Name, "pvc-native", 30*time.Second)

	env.waitPVManaged(pvSCRet, 20*time.Second)
	consistently(t, 2*time.Second, 300*time.Millisecond, "sc-skip and native Retain PVs untouched", func() error {
		for _, name := range []string{pvSCSkip, pvNative} {
			var pv corev1.PersistentVolume
			if err := env.client.Get(ctx, types.NamespacedName{Name: name}, &pv); err != nil {
				return err
			}
			if trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv %s unexpectedly managed", name)
			}
		}
		return nil
	})
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsSC.Name, Name: "pvc-scret"},
	}); err != nil {
		t.Fatal(err)
	}
	tvSCRet := env.waitTrashedVolume(nsSC.Name, pvSCRet, 30*time.Second)
	assertDurationClose(t, "StorageClass 36h retention", tvSCRet.Spec.ExpireAt.Sub(tvSCRet.Spec.TrashedAt.Time), 36*time.Hour, 5*time.Second)

	// 3. PVC trash=skip toggle (managed -> skip -> Delete -> unskip -> Retain) + CLI hard-delete.
	nsOpt := env.createNamespace("optout", nil, nil)
	env.createPVC(nsOpt.Name, "pvc-toggle", "", "100Mi", nil)
	env.createPVC(nsOpt.Name, "pvc-hd", "", "100Mi", nil)
	env.createPVC(nsOpt.Name, "pvc-victim", "", "100Mi", nil)
	_, pvToggle := env.waitPVCBound(nsOpt.Name, "pvc-toggle", 60*time.Second)
	_, pvHD := env.waitPVCBound(nsOpt.Name, "pvc-hd", 60*time.Second)
	_, pvVictim := env.waitPVCBound(nsOpt.Name, "pvc-victim", 60*time.Second)

	env.waitPVManaged(pvToggle, 30*time.Second)
	env.waitPVManaged(pvHD, 30*time.Second)
	env.waitPVManaged(pvVictim, 30*time.Second)

	// Add skip -> unprotects to Delete.
	if err := patchObjectJSON(ctx, env.client, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsOpt.Name, Name: "pvc-toggle"},
	}, map[string]any{"metadata": map[string]any{"labels": map[string]string{trash.LabelTrash: trash.ValueSkip}}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, 20*time.Second, 250*time.Millisecond, "pvToggle unprotected after skip", func() error {
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: pvToggle}, &pv); err != nil {
			return err
		}
		if trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			return fmt.Errorf("labels=%v policy=%s", pv.Labels, pv.Spec.PersistentVolumeReclaimPolicy)
		}
		return nil
	})
	// Remove skip -> re-protected to Retain!
	if err := patchObjectJSON(ctx, env.client, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsOpt.Name, Name: "pvc-toggle"},
	}, map[string]any{"metadata": map[string]any{"labels": map[string]any{trash.LabelTrash: nil}}}); err != nil {
		t.Fatal(err)
	}
	env.waitPVManaged(pvToggle, 20*time.Second)

	// CLI hard-delete unprotects and deletes backing shared-fs PV cleanly without trashing.
	mustCLI(t, 45*time.Second, env.kubeconfig, env.kubeContext, "hard-delete", "-n", nsOpt.Name, "pvc-hd", "--yes")
	env.waitPVDeleted(pvHD, 45*time.Second)

	// Pending PVC referencing another claim's volumeName: hard-delete deletes ONLY the Pending PVC, victim stays protected!
	pendingPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-spoof-pending",
			Namespace: nsOpt.Name,
			Labels:    map[string]string{e2eRunLabelKey: env.runID},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeName:  pvVictim,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Mi")},
			},
		},
	}
	if err := env.client.Create(ctx, pendingPVC); err != nil {
		t.Fatalf("create spoof pending PVC: %v", err)
	}
	mustCLI(t, 30*time.Second, env.kubeconfig, env.kubeContext, "hard-delete", "-n", nsOpt.Name, "pvc-spoof-pending", "--yes")
	var victimPVObj corev1.PersistentVolume
	if err := env.client.Get(ctx, types.NamespacedName{Name: pvVictim}, &victimPVObj); err != nil {
		t.Fatalf("get victim PV after spoof hard-delete: %v", err)
	}
	if !trash.IsManaged(victimPVObj.Labels) || victimPVObj.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("spoof Pending PVC hard-delete tampered with victim PV: labels=%v policy=%s",
			victimPVObj.Labels, victimPVObj.Spec.PersistentVolumeReclaimPolicy)
	}
}

// TestE2EClusterPurgeQuotaAndConcurrency verifies Namespace allow-purge fail-closed +
// real-time metadata watch wake-up, purge --all skipping Restoring volumes, Namespace
// quota (skip policy + InvalidQuota event), and concurrent multi-PVC deletion stress.
func TestE2EClusterPurgeQuotaAndConcurrency(t *testing.T) {
	env := newClusterEnv(t)
	ctx := context.Background()

	// 1. Namespace allow-purge=invalid (fail-closed) -> allow-purge=false -> remove annotation -> auto purge!
	nsPurge := env.createNamespace("purge", nil, map[string]string{trash.AnnotationAllowPurge: "invalid-bool"})
	env.createPVC(nsPurge.Name, "pvc-p1", "", "100Mi", nil)
	_, pvP1 := env.waitPVCBound(nsPurge.Name, "pvc-p1", 60*time.Second)
	env.waitPVManaged(pvP1, 30*time.Second)

	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsPurge.Name, Name: "pvc-p1"},
	}); err != nil {
		t.Fatal(err)
	}
	tvP1 := env.waitTrashedVolume(nsPurge.Name, pvP1, 30*time.Second)

	resInvPurge := runCLI(t, 25*time.Second, env.kubeconfig, env.kubeContext,
		"purge", "-n", nsPurge.Name, tvP1.Name, "--yes", "--wait", "--timeout", "15s")
	if resInvPurge.Err == nil {
		t.Fatalf("expected fail-closed purge rejection for invalid allow-purge annotation")
	}
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "Namespace", nsPurge.Name, "InvalidAllowPurge", 15*time.Second)

	// Switch to explicit false; verify extend still succeeds while in PurgeDisabled!
	if err := patchObjectJSON(ctx, env.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsPurge.Name}},
		map[string]any{"metadata": map[string]any{"annotations": map[string]string{trash.AnnotationAllowPurge: "false"}}}); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, 30*time.Second, env.kubeconfig, env.kubeContext, "extend", "-n", nsPurge.Name, tvP1.Name, "--by", "1h", "--wait")

	// Remove allow-purge annotation -> real-time Namespace watch wakes reconciler -> TV + PV deleted!
	if err := patchObjectJSON(ctx, env.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsPurge.Name}},
		map[string]any{"metadata": map[string]any{"annotations": map[string]any{trash.AnnotationAllowPurge: nil}}}); err != nil {
		t.Fatal(err)
	}
	env.waitPVDeleted(pvP1, 45*time.Second)

	// 2. CLI purge --all skips an in-progress Restoring volume while purging remaining trashed volumes.
	nsBulk := env.createNamespace("bulk", nil, nil)
	bulkNames := []string{"bulk-a", "bulk-b", "bulk-keep"}
	bulkPVs := make(map[string]string, len(bulkNames))
	for _, n := range bulkNames {
		env.createPVC(nsBulk.Name, n, "", "100Mi", nil)
	}
	for _, n := range bulkNames {
		_, pv := env.waitPVCBound(nsBulk.Name, n, 60*time.Second)
		env.waitPVManaged(pv, 30*time.Second)
		bulkPVs[n] = pv
		if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsBulk.Name, Name: n},
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = env.waitTrashedVolume(nsBulk.Name, bulkPVs["bulk-a"], 30*time.Second)
	_ = env.waitTrashedVolume(nsBulk.Name, bulkPVs["bulk-b"], 30*time.Second)
	tvKeep := env.waitTrashedVolume(nsBulk.Name, bulkPVs["bulk-keep"], 30*time.Second)

	// Block bulk-keep with an existing PVC and set restore=true so bulk-keep has spec.restore=true (skipped by purge --all).
	env.createPVC(nsBulk.Name, "bulk-keep", "", "100Mi", map[string]string{trash.LabelTrash: trash.ValueSkip})
	_, _ = env.waitPVCBound(nsBulk.Name, "bulk-keep", 60*time.Second)
	mustCLI(t, 20*time.Second, env.kubeconfig, env.kubeContext, "restore", "-n", nsBulk.Name, tvKeep.Name)
	eventually(t, 15*time.Second, 250*time.Millisecond, "tvKeep has restore=true", func() error {
		var cur voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsBulk.Name, Name: tvKeep.Name}, &cur); err != nil {
			return err
		}
		if !cur.Spec.Restore {
			return fmt.Errorf("restore not set")
		}
		return nil
	})

	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext, "purge", "-n", nsBulk.Name, "--all", "--yes", "--wait")
	env.waitPVDeleted(bulkPVs["bulk-a"], 45*time.Second)
	env.waitPVDeleted(bulkPVs["bulk-b"], 45*time.Second)
	var stillKeep voltrashv1alpha1.TrashedVolume
	if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsBulk.Name, Name: tvKeep.Name}, &stillKeep); err != nil {
		t.Fatalf("purge --all unexpectedly touched restoring volume: %v", err)
	}

	// 3. Namespace quota skip policy + invalid quota warning event.
	nsQuota := env.createNamespace("quota", nil, map[string]string{
		trash.AnnotationMaxTrashedVolumes: "1",
		trash.AnnotationMaxTrashedBytes:   "not-a-quantity",
	})
	env.createPVC(nsQuota.Name, "q-1", "", "100Mi", nil)
	env.createPVC(nsQuota.Name, "q-2", "", "100Mi", nil)
	_, pvQ1 := env.waitPVCBound(nsQuota.Name, "q-1", 60*time.Second)
	_, pvQ2 := env.waitPVCBound(nsQuota.Name, "q-2", 60*time.Second)
	env.waitPVManaged(pvQ1, 30*time.Second)
	env.waitPVManaged(pvQ2, 30*time.Second)

	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsQuota.Name, Name: "q-1"},
	}); err != nil {
		t.Fatal(err)
	}
	_ = env.waitTrashedVolume(nsQuota.Name, pvQ1, 30*time.Second)
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "Namespace", nsQuota.Name, "InvalidQuota", 15*time.Second)

	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsQuota.Name, Name: "q-2"},
	}); err != nil {
		t.Fatal(err)
	}
	// Quota=1 (skip policy) -> q-2's PV must be reclaimed & deleted while q-1 remains trashed!
	env.waitPVDeleted(pvQ2, 45*time.Second)
	waitForEventReason(t, env.clientset, metav1.NamespaceAll, "Namespace", nsQuota.Name, "TrashQuotaExceeded", 15*time.Second)

	// 4. Live-cluster concurrency stress: 5 PVCs deleted simultaneously in quota=2 namespace.
	nsStress := env.createNamespace("stress", nil, map[string]string{trash.AnnotationMaxTrashedVolumes: "2"})
	const stressCount = 5
	stressPVs := make([]string, stressCount)
	for i := range stressCount {
		env.createPVC(nsStress.Name, fmt.Sprintf("s-%d", i), "", "100Mi", nil)
	}
	for i := range stressCount {
		_, pv := env.waitPVCBound(nsStress.Name, fmt.Sprintf("s-%d", i), 60*time.Second)
		env.waitPVManaged(pv, 30*time.Second)
		stressPVs[i] = pv
	}

	var wg sync.WaitGroup
	errCh := make(chan error, stressCount)
	for i := range stressCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errCh <- env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsStress.Name, Name: fmt.Sprintf("s-%d", idx)},
			})
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent PVC delete failed: %v", err)
		}
	}

	eventually(t, 60*time.Second, 500*time.Millisecond, "concurrent stress converges to <=2 trashed volumes", func() error {
		trashed := 0
		deleted := 0
		for _, pvName := range stressPVs {
			var pv corev1.PersistentVolume
			err := env.client.Get(ctx, types.NamespacedName{Name: pvName}, &pv)
			if apierrors.IsNotFound(err) {
				deleted++
				continue
			}
			if err != nil {
				return err
			}
			if trash.IsTrashed(pv.Labels) && pv.Annotations[trash.AnnotationTrashedVolume] != "" {
				trashed++
			} else {
				return fmt.Errorf("pv %s still settling (phase=%s labels=%v)", pvName, pv.Status.Phase, pv.Labels)
			}
		}
		if trashed == 0 || trashed > 2 || trashed+deleted != stressCount {
			return fmt.Errorf("trashed=%d deleted=%d total=%d", trashed, deleted, stressCount)
		}
		var tvList voltrashv1alpha1.TrashedVolumeList
		if err := env.client.List(ctx, &tvList, client.InNamespace(nsStress.Name)); err != nil {
			return err
		}
		if len(tvList.Items) != trashed {
			return fmt.Errorf("tv count=%d != trashed pv count=%d", len(tvList.Items), trashed)
		}
		return nil
	})

	// Purge all remaining stress volumes and confirm ZERO PVs/TVs remain in nsStress.
	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext, "purge", "-n", nsStress.Name, "--all", "--yes", "--wait")
	for _, pvName := range stressPVs {
		env.waitPVDeleted(pvName, 45*time.Second)
	}
}

// TestE2EClusterSecurityOrphansAndRecovery verifies CRD CEL invalid input rejection,
// forged TrashedVolume rejection (cross-namespace & same-namespace UID mismatch),
// one-shot view invariant + ViewMissing recovery, NamespaceMissing -> NamespaceRecreated
// data recovery into a recovery namespace, and recover-orphan --force takeover with cleanup.
func TestE2EClusterSecurityOrphansAndRecovery(t *testing.T) {
	env := newClusterEnv(t)
	ctx := context.Background()

	nsVictim := env.createNamespace("sec-victim", nil, nil)
	nsAttacker := env.createNamespace("sec-attack", nil, nil)
	nsRecovery := env.createNamespace("sec-recover", nil, nil)

	env.createPVC(nsVictim.Name, "vault-pvc", "", "100Mi", nil)
	_, vaultPV := env.waitPVCBound(nsVictim.Name, "vault-pvc", 60*time.Second)
	env.waitPVManaged(vaultPV, 30*time.Second)

	sentinel := "orphan-recovery-sentinel-" + env.runID
	env.runDataPod(nsVictim.Name, "vault-writer", "vault-pvc", fmt.Sprintf("printf '%%s' '%s' > /data/sentinel.txt && sync", sentinel))

	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsVictim.Name, Name: "vault-pvc"},
	}); err != nil {
		t.Fatal(err)
	}
	vaultTV := env.waitTrashedVolume(nsVictim.Name, vaultPV, 30*time.Second)

	// 1. CRD CEL invalid input matrix against live kube-apiserver.
	assertCELReject := func(desc string, patch map[string]any) {
		t.Helper()
		err := patchObjectJSON(ctx, env.client, &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsVictim.Name, Name: vaultTV.Name},
		}, patch)
		if err == nil {
			t.Fatalf("expected CRD CEL rejection for %s, got nil", desc)
		}
	}
	assertCELReject("immutable claimName", map[string]any{"spec": map[string]any{"claimName": "tampered"}})
	assertCELReject("immutable volumeName", map[string]any{"spec": map[string]any{"volumeName": "tampered-pv"}})
	assertCELReject("immutable capacity", map[string]any{"spec": map[string]any{"capacity": "999Gi"}})
	assertCELReject("mutual exclusion restore+purge", map[string]any{"spec": map[string]any{"restore": true, "purge": true}})
	assertCELReject("reserved restoreLabels prefix voltrash", map[string]any{"spec": map[string]any{"restoreLabels": map[string]string{"voltrash.scclabs.dev/trash": "skip"}}})
	assertCELReject("reserved restoreAnnotations prefix storage.k8s.io", map[string]any{"spec": map[string]any{"restoreAnnotations": map[string]string{"storage.k8s.io/foo": "bar"}}})
	assertCELReject("restoreAnnotations >1024 runes", map[string]any{"spec": map[string]any{"restoreAnnotations": map[string]string{"example.com/big": strings.Repeat("a", 1025)}}})
	assertCELReject("invalid restoreClaimName pattern", map[string]any{"spec": map[string]any{"restoreClaimName": "UPPER_BAD"}})

	tooManyLabels := make(map[string]string, 33)
	for i := range 33 {
		tooManyLabels[fmt.Sprintf("example.com/k%d", i)] = "v"
	}
	assertCELReject("restoreLabels >32 entries", map[string]any{"spec": map[string]any{"restoreLabels": tooManyLabels}})

	// 2. Cross-namespace forged TrashedVolume is silently dropped by byTrashedVolume (DoS-safe, victim untouched).
	forgedCrossNS := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "forged-cross-ns", Namespace: nsAttacker.Name},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "steal-pvc",
			VolumeName:       vaultPV,
			Capacity:         vaultTV.Spec.Capacity,
			StorageClassName: vaultTV.Spec.StorageClassName,
			AccessModes:      vaultTV.Spec.AccessModes,
			TrashedAt:        vaultTV.Spec.TrashedAt,
			ExpireAt:         vaultTV.Spec.ExpireAt,
			Restore:          true,
		},
	}
	if err := env.client.Create(ctx, forgedCrossNS); err != nil {
		t.Fatalf("create forged cross-ns TV: %v", err)
	}
	consistently(t, 2500*time.Millisecond, 300*time.Millisecond, "cross-ns forged TV never creates PVC or alters victim PV", func() error {
		var pvc corev1.PersistentVolumeClaim
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsAttacker.Name, Name: "steal-pvc"}, &pvc); !apierrors.IsNotFound(err) {
			return fmt.Errorf("cross-ns forgery unexpectedly created steal-pvc: err=%v", err)
		}
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: vaultPV}, &pv); err != nil {
			return err
		}
		if pv.Status.Phase != corev1.VolumeReleased || pv.Annotations[trash.AnnotationTrashedVolumeUID] != string(vaultTV.UID) {
			return fmt.Errorf("victim PV altered: phase=%s uid=%s", pv.Status.Phase, pv.Annotations[trash.AnnotationTrashedVolumeUID])
		}
		return nil
	})
	_ = env.client.Delete(ctx, forgedCrossNS)

	// 3. One-shot view invariant + ViewMissing orphan classification.
	if err := env.client.Delete(ctx, vaultTV); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, 250*time.Millisecond, "vaultTV deleted", func() error {
		var cur voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsVictim.Name, Name: vaultTV.Name}, &cur); !apierrors.IsNotFound(err) {
			return fmt.Errorf("still exists")
		}
		return nil
	})
	consistently(t, 3*time.Second, 300*time.Millisecond, "deleted TrashedVolume is never recreated", func() error {
		var list voltrashv1alpha1.TrashedVolumeList
		if err := env.client.List(ctx, &list, client.InNamespace(nsVictim.Name)); err != nil {
			return err
		}
		if len(list.Items) != 0 {
			return fmt.Errorf("unexpectedly recreated %d TVs", len(list.Items))
		}
		return nil
	})
	assertOrphanReason(t, env, vaultPV, string(trash.OrphanReasonViewMissing))

	// 4. Same-name forged TrashedVolume (different UID) is rejected with RestoreInvalid & classified ViewMismatch!
	forgedSameName := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: vaultTV.Name, Namespace: nsVictim.Name},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        vaultTV.Spec.ClaimName,
			VolumeName:       vaultPV,
			Capacity:         vaultTV.Spec.Capacity,
			StorageClassName: vaultTV.Spec.StorageClassName,
			AccessModes:      vaultTV.Spec.AccessModes,
			TrashedAt:        vaultTV.Spec.TrashedAt,
			ExpireAt:         vaultTV.Spec.ExpireAt,
			Restore:          true,
		},
	}
	if err := env.client.Create(ctx, forgedSameName); err != nil {
		t.Fatalf("create forged same-name TV: %v", err)
	}
	eventually(t, 20*time.Second, 250*time.Millisecond, "forged same-name TV rejected as RestoreInvalid", func() error {
		var cur voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsVictim.Name, Name: vaultTV.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
			return fmt.Errorf("phase=%s, want RestoreInvalid", cur.Status.Phase)
		}
		return nil
	})
	waitForEventReason(t, env.clientset, nsVictim.Name, "TrashedVolume", vaultTV.Name, "RestoreInvalid", 15*time.Second)
	assertOrphanReason(t, env, vaultPV, string(trash.OrphanReasonViewMismatch))

	// Clean up forged TV, then recover vaultPV cleanly via recover-orphan and verify data integrity!
	if err := env.client.Delete(ctx, forgedSameName); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext,
		"recover-orphan", vaultPV, "--to-namespace", nsVictim.Name, "--claim-name", "vault-recovered", "--wait", "--timeout", "60s")
	if got := env.runDataPod(nsVictim.Name, "vault-check-1", "vault-recovered", "cat /data/sentinel.txt"); got != sentinel {
		t.Fatalf("ViewMissing recovery data mismatch: got %q, want %q", got, sentinel)
	}

	// 4. Namespace deletion (NamespaceMissing) -> recreate same name / new UID (NamespaceRecreated) -> cross-NS recover-orphan!
	nsDoomed := env.createNamespace("doomed", nil, nil)
	doomedName := nsDoomed.Name
	env.createPVC(doomedName, "doomed-pvc", "", "100Mi", nil)
	_, doomedPV := env.waitPVCBound(doomedName, "doomed-pvc", 60*time.Second)
	env.waitPVManaged(doomedPV, 30*time.Second)
	doomedSentinel := "doomed-ns-sentinel-" + env.runID
	env.runDataPod(doomedName, "doomed-writer", "doomed-pvc", fmt.Sprintf("printf '%%s' '%s' > /data/sentinel.txt && sync", doomedSentinel))

	if err := env.client.Delete(ctx, nsDoomed); err != nil {
		t.Fatalf("delete doomed namespace: %v", err)
	}
	eventually(t, 90*time.Second, 500*time.Millisecond, "doomed namespace fully deleted", func() error {
		var cur corev1.Namespace
		err := env.client.Get(ctx, types.NamespacedName{Name: doomedName}, &cur)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("namespace %s still %s", doomedName, cur.Status.Phase)
	})
	eventually(t, 30*time.Second, 300*time.Millisecond, "doomedPV trashed after namespace deletion", func() error {
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: doomedPV}, &pv); err != nil {
			return err
		}
		if !trash.IsTrashed(pv.Labels) || pv.Status.Phase != corev1.VolumeReleased {
			return fmt.Errorf("phase=%s labels=%v", pv.Status.Phase, pv.Labels)
		}
		return nil
	})
	assertOrphanReason(t, env, doomedPV, string(trash.OrphanReasonNamespaceMissing))

	// Recreate namespace with exact same name (new UID) -> NO TrashedVolume may be created!
	_ = env.createNamespace("doomed", nil, nil)
	consistently(t, 3*time.Second, 300*time.Millisecond, "recreated namespace never gets old TrashedVolume", func() error {
		var list voltrashv1alpha1.TrashedVolumeList
		if err := env.client.List(ctx, &list, client.InNamespace(doomedName)); err != nil {
			return err
		}
		if len(list.Items) != 0 {
			return fmt.Errorf("recreated namespace received %d TrashedVolumes", len(list.Items))
		}
		return nil
	})
	assertOrphanReason(t, env, doomedPV, string(trash.OrphanReasonNamespaceRecreated))

	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext,
		"recover-orphan", doomedPV, "--to-namespace", nsRecovery.Name, "--claim-name", "saved-from-doomed", "--yes", "--wait", "--timeout", "60s")
	if got := env.runDataPod(nsRecovery.Name, "doomed-check", "saved-from-doomed", "cat /data/sentinel.txt"); got != doomedSentinel {
		t.Fatalf("NamespaceRecreated recovery data mismatch: got %q, want %q", got, doomedSentinel)
	}

	// 5. recover-orphan --force takeover on active non-orphan trashed volume cleans up superseded TrashedVolume!
	env.createPVC(nsVictim.Name, "active-pvc", "", "100Mi", nil)
	_, activePV := env.waitPVCBound(nsVictim.Name, "active-pvc", 60*time.Second)
	env.waitPVManaged(activePV, 30*time.Second)
	if err := env.client.Delete(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsVictim.Name, Name: "active-pvc"},
	}); err != nil {
		t.Fatal(err)
	}
	activeTV := env.waitTrashedVolume(nsVictim.Name, activePV, 30*time.Second)

	mustCLI(t, 60*time.Second, env.kubeconfig, env.kubeContext,
		"recover-orphan", activePV, "--to-namespace", nsRecovery.Name, "--claim-name", "forced-takeover",
		"--force", "--yes", "--wait", "--timeout", "60s")

	// Superseded TrashedVolume must be deleted cleanly (zero leaked view!).
	eventually(t, 20*time.Second, 300*time.Millisecond, "superseded TV deleted after --force takeover", func() error {
		var cur voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: nsVictim.Name, Name: activeTV.Name}, &cur); !apierrors.IsNotFound(err) {
			return fmt.Errorf("superseded TV %s still exists", activeTV.Name)
		}
		return nil
	})
}

// TestE2EClusterDeploymentHealthMetricsAndHygiene validates the live deployed operator
// in voltrash-system: Pod readiness, 0 restarts, zero duplicate JSON keys or panics in
// operator logs, secure metrics auth rejection, live VictoriaMetrics scrape series, and
// zero leaked e2e-vt-* resources across the cluster.
func TestE2EClusterDeploymentHealthMetricsAndHygiene(t *testing.T) {
	env := newClusterEnv(t)
	ctx := context.Background()

	// 1. Verify voltrash-system operator Pod Ready with 0 restarts and clean JSON logs.
	pods, err := env.clientset.CoreV1().Pods(operatorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name=voltrash",
	})
	if err != nil {
		t.Fatalf("list operator pods: %v", err)
	}
	if len(pods.Items) == 0 {
		t.Fatalf("no voltrash operator pods found in %s", operatorNamespace)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase != corev1.PodRunning {
			t.Fatalf("operator pod %s phase=%s, want Running", pod.Name, pod.Status.Phase)
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if !cs.Ready {
				t.Fatalf("operator pod %s container %s not ready", pod.Name, cs.Name)
			}
			if cs.RestartCount > 0 {
				t.Fatalf("operator pod %s container %s has %d restarts", pod.Name, cs.Name, cs.RestartCount)
			}
		}

		tailLines := int64(2000)
		stream, err := env.clientset.CoreV1().Pods(operatorNamespace).GetLogs(pod.Name, &corev1.PodLogOptions{
			TailLines: &tailLines,
		}).Stream(ctx)
		if err != nil {
			t.Fatalf("get logs for operator pod %s: %v", pod.Name, err)
		}
		raw, readErr := io.ReadAll(stream)
		_ = stream.Close()
		if readErr != nil {
			t.Fatalf("read operator logs: %v", readErr)
		}
		assertNoDuplicateJSONKeys(t, "cluster-pod/"+pod.Name, string(raw))
	}

	// 2. Verify metrics service enforces authentication on unauthenticated proxy scrape.
	_, proxyErr := env.clientset.CoreV1().Services(operatorNamespace).ProxyGet("https", "voltrash-metrics", "8443", "/metrics", nil).DoRaw(ctx)
	if proxyErr == nil {
		t.Fatalf("expected unauthenticated scrape of voltrash-metrics:8443 to fail")
	}

	// 3. Verify VictoriaMetrics (if installed in namespace mon) is actively scraping voltrash metrics.
	if _, svcErr := env.clientset.CoreV1().Services("mon").Get(ctx, "vmsingle-vmc-vmstack", metav1.GetOptions{}); svcErr == nil {
		for _, query := range []string{"voltrash_managed_volumes", "voltrash_operations_total"} {
			raw, err := env.clientset.CoreV1().Services("mon").ProxyGet(
				"", "vmsingle-vmc-vmstack", "8428", "/api/v1/query", map[string]string{"query": query},
			).DoRaw(ctx)
			if err != nil {
				t.Fatalf("query VictoriaMetrics %s: %v", query, err)
			}
			var vmResp struct {
				Status string `json:"status"`
				Data   struct {
					Result []json.RawMessage `json:"result"`
				} `json:"data"`
			}
			if err := json.Unmarshal(raw, &vmResp); err != nil {
				t.Fatalf("parse VictoriaMetrics response for %s: %v\n%s", query, err, string(raw))
			}
			if vmResp.Status != "success" || len(vmResp.Data.Result) == 0 {
				t.Fatalf("VictoriaMetrics query %s returned status=%q results=%d", query, vmResp.Status, len(vmResp.Data.Result))
			}
		}
	}

	// 4. Verify ZERO leftover e2e-vt-* Namespaces, TrashedVolumes, PVs, or StorageClasses!
	var nsList corev1.NamespaceList
	if err := env.client.List(ctx, &nsList); err != nil {
		t.Fatal(err)
	}
	for i := range nsList.Items {
		if strings.HasPrefix(nsList.Items[i].Name, "e2e-vt-") {
			t.Fatalf("residual E2E namespace found: %s (phase=%s)", nsList.Items[i].Name, nsList.Items[i].Status.Phase)
		}
	}
	var tvList voltrashv1alpha1.TrashedVolumeList
	if err := env.client.List(ctx, &tvList); err != nil {
		t.Fatal(err)
	}
	for i := range tvList.Items {
		if strings.HasPrefix(tvList.Items[i].Namespace, "e2e-vt-") {
			t.Fatalf("residual E2E TrashedVolume found: %s/%s", tvList.Items[i].Namespace, tvList.Items[i].Name)
		}
	}
	var pvList corev1.PersistentVolumeList
	if err := env.client.List(ctx, &pvList); err != nil {
		t.Fatal(err)
	}
	for i := range pvList.Items {
		pv := &pvList.Items[i]
		if pv.Labels[e2eRunLabelKey] != "" || (pv.Spec.ClaimRef != nil && strings.HasPrefix(pv.Spec.ClaimRef.Namespace, "e2e-vt-")) {
			t.Fatalf("residual E2E PersistentVolume found: %s (phase=%s)", pv.Name, pv.Status.Phase)
		}
	}
	var scList storagev1.StorageClassList
	if err := env.client.List(ctx, &scList); err != nil {
		t.Fatal(err)
	}
	for i := range scList.Items {
		if strings.HasPrefix(scList.Items[i].Name, "e2e-vt-") {
			t.Fatalf("residual E2E StorageClass found: %s", scList.Items[i].Name)
		}
	}
}

func resolveClusterStorageClass(t *testing.T, c client.Client) string {
	t.Helper()
	if sc := os.Getenv("E2E_STORAGE_CLASS"); sc != "" {
		return sc
	}
	ctx := context.Background()
	var preferred storagev1.StorageClass
	if err := c.Get(ctx, types.NamespacedName{Name: defaultClusterStorageClass}, &preferred); err == nil {
		return preferred.Name
	}
	var list storagev1.StorageClassList
	if err := c.List(ctx, &list); err == nil {
		for i := range list.Items {
			sc := &list.Items[i]
			if sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" &&
				(sc.ReclaimPolicy == nil || *sc.ReclaimPolicy == corev1.PersistentVolumeReclaimDelete) {
				return sc.Name
			}
		}
	}
	return defaultClusterStorageClass
}

func assertDurationClose(t *testing.T, label string, got, want, tol time.Duration) {
	t.Helper()
	diff := got - want
	if diff < 0 {
		diff = -diff
	}
	if diff > tol {
		t.Fatalf("%s = %s, want %s (±%s)", label, got, want, tol)
	}
}

func assertOrphanReason(t *testing.T, env *clusterEnv, pvName, wantReason string) {
	t.Helper()
	eventually(t, 20*time.Second, 500*time.Millisecond, fmt.Sprintf("orphan %s classified as %s", pvName, wantReason), func() error {
		out := mustCLI(t, 20*time.Second, env.kubeconfig, env.kubeContext, "list", "--orphans", "-o", "json")
		var list struct {
			Items []struct {
				PV     string `json:"pv"`
				Reason string `json:"reason"`
			} `json:"items"`
		}
		if err := json.Unmarshal([]byte(out), &list); err != nil {
			return fmt.Errorf("parse orphans json: %w\n%s", err, out)
		}
		for _, item := range list.Items {
			if item.PV == pvName {
				if item.Reason != wantReason {
					return fmt.Errorf("orphan %s reason=%q, want %q", pvName, item.Reason, wantReason)
				}
				return nil
			}
		}
		return fmt.Errorf("pv %s not yet listed in --orphans output", pvName)
	})
}
