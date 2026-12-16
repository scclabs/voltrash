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
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

type processEnv struct {
	t          *testing.T
	env        *envtest.Environment
	client     client.Client
	clientset  kubernetes.Interface
	proxy      *faultProxy
	kubeconfig string
}

func newProcessEnv(t *testing.T) *processEnv {
	t.Helper()
	crdDir := filepath.Join(e2eRepoRoot, "config", "crd", "bases")
	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{crdDir},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("start envtest environment: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := testEnv.Stop(); stopErr != nil {
			t.Errorf("stop envtest environment: %v", stopErr)
		}
	})

	cli, err := client.New(cfg, client.Options{Scheme: e2eScheme})
	if err != nil {
		t.Fatalf("create controller-runtime client: %v", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("create clientset: %v", err)
	}

	proxy := newFaultProxy(t, cfg)
	kc := proxy.WriteKubeconfig(t, t.TempDir())

	return &processEnv{
		t:          t,
		env:        testEnv,
		client:     cli,
		clientset:  cs,
		proxy:      proxy,
		kubeconfig: kc,
	}
}

func (e *processEnv) createNamespace(name string, labels, annotations map[string]string) *corev1.Namespace {
	e.t.Helper()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      labels,
			Annotations: annotations,
		},
	}
	if err := e.client.Create(context.Background(), ns); err != nil {
		e.t.Fatalf("create namespace %s: %v", name, err)
	}
	return ns
}

func (e *processEnv) createStorageClass(name string, annotations, labels map[string]string) {
	e.t.Helper()
	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      labels,
			Annotations: annotations,
		},
		Provisioner: "e2e.voltrash.scclabs.dev/mock",
	}
	if err := e.client.Create(context.Background(), sc); err != nil {
		e.t.Fatalf("create storageclass %s: %v", name, err)
	}
}

// createBoundPair creates a bound PVC + Delete-policy PV pair in envtest.
func (e *processEnv) createBoundPair(ns, pvcName, pvName, scName, size string, pvcLabels map[string]string) (*corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	e.t.Helper()
	ctx := context.Background()
	qty := resource.MustParse(size)
	scCopy := scName
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ns,
			Labels:    pvcLabels,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &scCopy,
			VolumeName:       pvName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: qty},
			},
		},
	}
	if err := e.client.Create(ctx, pvc); err != nil {
		e.t.Fatalf("create pvc %s/%s: %v", ns, pvcName, err)
	}
	pvc.Status.Phase = corev1.ClaimBound
	pvc.Status.AccessModes = pvc.Spec.AccessModes
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: qty}
	if err := e.client.Status().Update(ctx, pvc); err != nil {
		e.t.Fatalf("bind pvc %s/%s status: %v", ns, pvcName, err)
	}

	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: qty},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName:              scName,
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  ns,
				Name:       pvcName,
				UID:        pvc.UID,
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/voltrash-e2e/" + pvName},
			},
		},
	}
	if err := e.client.Create(ctx, pv); err != nil {
		e.t.Fatalf("create pv %s: %v", pvName, err)
	}
	pv.Status.Phase = corev1.VolumeBound
	if err := e.client.Status().Update(ctx, pv); err != nil {
		e.t.Fatalf("bind pv %s status: %v", pvName, err)
	}
	return pvc, pv
}

// releasePair deletes the PVC (clearing pvc-protection finalizer because envtest
// has no kube-controller-manager) and transitions the PV to Released.
func (e *processEnv) releasePair(ns, pvcName, pvName string) error {
	ctx := context.Background()
	var pvc corev1.PersistentVolumeClaim
	err := e.client.Get(ctx, types.NamespacedName{Name: pvcName, Namespace: ns}, &pvc)
	if err == nil {
		if err := e.client.Delete(ctx, &pvc); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete pvc %s/%s: %w", ns, pvcName, err)
		}
		if err := e.client.Get(ctx, types.NamespacedName{Name: pvcName, Namespace: ns}, &pvc); err == nil && len(pvc.Finalizers) > 0 {
			pvc.Finalizers = nil
			if err := e.client.Update(ctx, &pvc); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("clear finalizers on pvc %s/%s: %w", ns, pvcName, err)
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get pvc %s/%s: %w", ns, pvcName, err)
	}
	var pv corev1.PersistentVolume
	if err := e.client.Get(ctx, types.NamespacedName{Name: pvName}, &pv); err != nil {
		return fmt.Errorf("get pv %s: %w", pvName, err)
	}
	pv.Status.Phase = corev1.VolumeReleased
	if err := e.client.Status().Update(ctx, &pv); err != nil {
		return fmt.Errorf("release pv %s: %w", pvName, err)
	}
	return nil
}

// bindRestoredPair simulates kube-controller-manager binding a recreated PVC to pvName.
func (e *processEnv) bindRestoredPair(ns, pvcName, pvName string) {
	e.t.Helper()
	ctx := context.Background()
	eventually(e.t, 15*time.Second, 150*time.Millisecond, fmt.Sprintf("bind restored %s/%s <-> %s", ns, pvcName, pvName), func() error {
		var pvc corev1.PersistentVolumeClaim
		if err := e.client.Get(ctx, types.NamespacedName{Name: pvcName, Namespace: ns}, &pvc); err != nil {
			return err
		}
		var pv corev1.PersistentVolume
		if err := e.client.Get(ctx, types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID {
			return fmt.Errorf("pv %s claimRef UID not yet aligned to pvc %s UID %s", pvName, pvcName, pvc.UID)
		}
		pvc.Status.Phase = corev1.ClaimBound
		pvc.Status.AccessModes = pv.Spec.AccessModes
		pvc.Status.Capacity = pv.Spec.Capacity
		if err := e.client.Status().Update(ctx, &pvc); err != nil {
			return err
		}
		pv.Status.Phase = corev1.VolumeBound
		return e.client.Status().Update(ctx, &pv)
	})
}

func (e *processEnv) waitPVManaged(pvName string, timeout time.Duration) {
	e.t.Helper()
	eventually(e.t, timeout, 150*time.Millisecond, "pv "+pvName+" managed", func() error {
		var pv corev1.PersistentVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if !trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			return fmt.Errorf("pv %s managed=%v policy=%s", pvName, trash.IsManaged(pv.Labels), pv.Spec.PersistentVolumeReclaimPolicy)
		}
		return nil
	})
}

func (e *processEnv) waitPVRevertedDelete(pvName string, timeout time.Duration) {
	e.t.Helper()
	eventually(e.t, timeout, 150*time.Millisecond, "pv "+pvName+" reverted to Delete", func() error {
		var pv corev1.PersistentVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			return fmt.Errorf("pv %s reclaimPolicy=%s, want Delete", pvName, pv.Spec.PersistentVolumeReclaimPolicy)
		}
		if trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) {
			return fmt.Errorf("pv %s still has voltrash labels: %v", pvName, pv.Labels)
		}
		if pv.Annotations[trash.AnnotationPurging] != "" || pv.Annotations[trash.AnnotationTrashedVolume] != "" {
			return fmt.Errorf("pv %s still has voltrash annotations: %v", pvName, pv.Annotations)
		}
		return nil
	})
}

func (e *processEnv) waitTrashedVolume(ns, pvName string, timeout time.Duration) *voltrashv1alpha1.TrashedVolume {
	e.t.Helper()
	var found *voltrashv1alpha1.TrashedVolume
	eventually(e.t, timeout, 150*time.Millisecond, fmt.Sprintf("TrashedVolume for pv %s in %s", pvName, ns), func() error {
		var pv corev1.PersistentVolume
		if err := e.client.Get(context.Background(), types.NamespacedName{Name: pvName}, &pv); err != nil {
			return err
		}
		if !trash.IsTrashed(pv.Labels) {
			return fmt.Errorf("pv %s not yet trashed", pvName)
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

// TestE2EProcessCrashRestartAndGracefulShutdown verifies invalid CLI/flag rejection,
// abrupt SIGKILL mid-restore recovery, downtime PV release intake, graceful SIGTERM
// exit code 0 with immediate Lease release, and zero duplicate JSON log keys.
func TestE2EProcessCrashRestartAndGracefulShutdown(t *testing.T) {
	env := newProcessEnv(t)
	ctx := context.Background()

	// 1. Invalid manager flags fail fast with non-zero exit.
	for _, badArgs := range [][]string{
		{"--default-retention=0h"},
		{"--leader-election-namespace=Bad_NS"},
		{"--quota-exceeded-policy=invalid"},
	} {
		cmd := exec.Command(e2eManagerBin, badArgs...)
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected manager %v to fail, got exit 0:\n%s", badArgs, string(out))
		}
	}

	env.createStorageClass("fast", nil, nil)
	env.createNamespace("app-crash", nil, nil)
	env.createNamespace("lease-ns", nil, nil)

	// 2. Start real manager process and verify probes.
	mgr1 := startManagerProcess(t, managerStartOpts{
		Name:       "mgr-crash-1",
		Kubeconfig: env.kubeconfig,
		ExtraArgs:  []string{"--default-retention=1h"},
	})
	mgr1.WaitReady(20 * time.Second)

	_, _ = env.createBoundPair("app-crash", "pvc-restore", "pv-restore", "fast", "1Gi", nil)
	_, _ = env.createBoundPair("app-crash", "pvc-downtime", "pv-downtime", "fast", "1Gi", nil)
	env.waitPVManaged("pv-restore", 15*time.Second)
	env.waitPVManaged("pv-downtime", 15*time.Second)

	// Release first PVC -> enters trash -> start restore (non-blocking) until Restoring.
	if err := env.releasePair("app-crash", "pvc-restore", "pv-restore"); err != nil {
		t.Fatal(err)
	}
	tv1 := env.waitTrashedVolume("app-crash", "pv-restore", 15*time.Second)

	mustCLI(t, 15*time.Second, env.kubeconfig, "", "restore", "-n", "app-crash", tv1.Name)
	eventually(t, 15*time.Second, 150*time.Millisecond, "restore in-flight before SIGKILL", func() error {
		var tv voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "app-crash", Name: tv1.Name}, &tv); err != nil {
			return err
		}
		if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoring {
			return fmt.Errorf("phase=%s, want Restoring", tv.Status.Phase)
		}
		var pvc corev1.PersistentVolumeClaim
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "app-crash", Name: "pvc-restore"}, &pvc); err != nil {
			return err
		}
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-restore"}, &pv); err != nil {
			return err
		}
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID {
			return fmt.Errorf("pv claimRef UID not yet aligned to restored PVC")
		}
		return nil
	})

	// 3. Abrupt SIGKILL mid-restore!
	mgr1.Kill()
	assertNoDuplicateJSONKeys(t, "mgr-crash-1", mgr1.Logs())

	// While operator is dead: PV stays Retain, and release second PVC during downtime.
	var pvCheck corev1.PersistentVolume
	if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-restore"}, &pvCheck); err != nil {
		t.Fatal(err)
	}
	if pvCheck.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("pv-restore reclaimPolicy=%s during outage, want Retain", pvCheck.Spec.PersistentVolumeReclaimPolicy)
	}
	if err := env.releasePair("app-crash", "pvc-downtime", "pv-downtime"); err != nil {
		t.Fatal(err)
	}

	// 4. Restart manager with leader election enabled to also test graceful SIGTERM Lease release.
	mgr2 := startManagerProcess(t, managerStartOpts{
		Name:       "mgr-crash-2",
		Kubeconfig: env.kubeconfig,
		ExtraArgs: []string{
			"--default-retention=1h",
			"--leader-elect=true",
			"--leader-election-namespace=lease-ns",
		},
	})
	mgr2.WaitReady(20 * time.Second)

	// Bind restored PVC -> restarted manager must finalize restoration & clean up TrashedVolume.
	env.bindRestoredPair("app-crash", "pvc-restore", "pv-restore")
	eventually(t, 15*time.Second, 150*time.Millisecond, "restored TV deleted after restart", func() error {
		var tv voltrashv1alpha1.TrashedVolume
		err := env.client.Get(ctx, types.NamespacedName{Namespace: "app-crash", Name: tv1.Name}, &tv)
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("tv still exists: %v", err)
		}
		var pv corev1.PersistentVolume
		if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-restore"}, &pv); err != nil {
			return err
		}
		if !trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			return fmt.Errorf("unexpected restored PV state: labels=%v policy=%s", pv.Labels, pv.Spec.PersistentVolumeReclaimPolicy)
		}
		return nil
	})

	// Downtime-released PVC must be picked up and trashed after restart.
	tv2 := env.waitTrashedVolume("app-crash", "pv-downtime", 15*time.Second)
	if tv2.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed {
		t.Fatalf("downtime TV phase=%s, want Trashed", tv2.Status.Phase)
	}

	// Verify Lease is held before SIGTERM, then verify exit 0 and Lease release.
	eventually(t, 10*time.Second, 150*time.Millisecond, "lease held by mgr2", func() error {
		var lease coordinationv1.Lease
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "lease-ns", Name: "voltrash.scclabs.dev"}, &lease); err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
			return fmt.Errorf("lease holder empty")
		}
		return nil
	})

	if err := mgr2.StopGraceful(15 * time.Second); err != nil {
		t.Fatalf("graceful SIGTERM failed: %v\nlogs:\n%s", err, mgr2.Logs())
	}
	assertNoDuplicateJSONKeys(t, "mgr-crash-2", mgr2.Logs())

	var leaseAfter coordinationv1.Lease
	if err := env.client.Get(ctx, types.NamespacedName{Namespace: "lease-ns", Name: "voltrash.scclabs.dev"}, &leaseAfter); err != nil {
		t.Fatalf("get lease after graceful stop: %v", err)
	}
	if leaseAfter.Spec.HolderIdentity != nil && *leaseAfter.Spec.HolderIdentity != "" {
		t.Fatalf("expected Lease holderIdentity cleared on graceful shutdown, got %q", *leaseAfter.Spec.HolderIdentity)
	}
}

// TestE2EProcessAPIDisconnectTimeoutAndConflictRecovery verifies full API outage + Watch
// stream teardown recovery, transient 409/500 PATCH retries without false AbandonedUID,
// CLI Watch reconnection, CLI timeout handling, and recover-orphan PVC rollback on conflict.
func TestE2EProcessAPIDisconnectTimeoutAndConflictRecovery(t *testing.T) {
	env := newProcessEnv(t)
	ctx := context.Background()

	env.createStorageClass("std", nil, nil)
	env.createNamespace("fault-ns", nil, nil)

	mgr := startManagerProcess(t, managerStartOpts{
		Name:       "mgr-fault",
		Kubeconfig: env.kubeconfig,
		ExtraArgs:  []string{"--default-retention=1h"},
	})
	mgr.WaitReady(20 * time.Second)

	// 1. API outage + forced TCP/Watch disconnect while PV is released upstream.
	_, _ = env.createBoundPair("fault-ns", "pvc-outage", "pv-outage", "std", "1Gi", nil)
	env.waitPVManaged("pv-outage", 15*time.Second)

	env.proxy.SetOutage(true)
	env.proxy.DropActiveConnections()
	if err := env.releasePair("fault-ns", "pvc-outage", "pv-outage"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond)
	env.proxy.SetOutage(false)

	tvOutage := env.waitTrashedVolume("fault-ns", "pv-outage", 20*time.Second)
	if tvOutage.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed {
		t.Fatalf("pv-outage phase=%s, want Trashed", tvOutage.Status.Phase)
	}

	// 2. Transient 409 Conflict + 500 InternalError on PV PATCH during trash intake.
	_, _ = env.createBoundPair("fault-ns", "pvc-conflict", "pv-conflict", "std", "1Gi", nil)
	env.waitPVManaged("pv-conflict", 15*time.Second)

	r409 := &faultRule{
		Method:       "PATCH",
		PathContains: "/api/v1/persistentvolumes/pv-conflict",
		StatusCode:   409,
		Reason:       metav1.StatusReasonConflict,
		Message:      "injected optimistic lock conflict",
		Remaining:    2,
	}
	r500 := &faultRule{
		Method:       "PATCH",
		PathContains: "/api/v1/persistentvolumes/pv-conflict",
		StatusCode:   500,
		Reason:       metav1.StatusReasonInternalError,
		Message:      "injected transient apiserver 500",
		Remaining:    1,
	}
	env.proxy.AddRule(r409)
	env.proxy.AddRule(r500)

	if err := env.releasePair("fault-ns", "pvc-conflict", "pv-conflict"); err != nil {
		t.Fatal(err)
	}
	tvConflict := env.waitTrashedVolume("fault-ns", "pv-conflict", 20*time.Second)
	var pvConflict corev1.PersistentVolume
	if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-conflict"}, &pvConflict); err != nil {
		t.Fatal(err)
	}
	if pvConflict.Annotations[trash.AnnotationTrashedVolumeUID] == trash.AbandonedTrashedVolumeUID {
		t.Fatalf("transient 409/500 falsely marked pv-conflict as AbandonedUID")
	}
	if r409.Hits != 2 || r500.Hits != 1 {
		t.Fatalf("expected fault hits 409=2, 500=1; got %d, %d", r409.Hits, r500.Hits)
	}
	env.proxy.ClearRules()

	// 3. Transient 409 on PV PATCH during PVC trash=skip unprotection.
	_, _ = env.createBoundPair("fault-ns", "pvc-skip-retry", "pv-skip-retry", "std", "1Gi", nil)
	env.waitPVManaged("pv-skip-retry", 15*time.Second)

	skip409 := &faultRule{
		Method:       "PATCH",
		PathContains: "/api/v1/persistentvolumes/pv-skip-retry",
		StatusCode:   409,
		Reason:       metav1.StatusReasonConflict,
		Message:      "injected skip conflict",
		Remaining:    2,
	}
	env.proxy.AddRule(skip409)
	if err := patchObjectJSON(ctx, env.client, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-skip-retry", Namespace: "fault-ns"},
	}, map[string]any{
		"metadata": map[string]any{"labels": map[string]string{trash.LabelTrash: trash.ValueSkip}},
	}); err != nil {
		t.Fatal(err)
	}
	env.waitPVRevertedDelete("pv-skip-retry", 20*time.Second)
	if skip409.Hits != 2 {
		t.Fatalf("expected skip 409 hits=2, got %d", skip409.Hits)
	}
	env.proxy.ClearRules()

	// 4. CLI Watch disconnect resilience during `restore --wait`.
	restoreDone := make(chan cliResult, 1)
	go func() {
		restoreDone <- runCLI(t, 25*time.Second, env.kubeconfig, "",
			"restore", "-n", "fault-ns", tvOutage.Name, "--wait", "--timeout", "20s")
	}()
	eventually(t, 15*time.Second, 150*time.Millisecond, "restored pvc-outage created", func() error {
		var pvc corev1.PersistentVolumeClaim
		return env.client.Get(ctx, types.NamespacedName{Namespace: "fault-ns", Name: "pvc-outage"}, &pvc)
	})
	// Sever CLI's Watch connection mid-wait, then bind the PVC+PV.
	env.proxy.DropActiveConnections()
	time.Sleep(300 * time.Millisecond)
	env.bindRestoredPair("fault-ns", "pvc-outage", "pv-outage")

	resRestore := <-restoreDone
	if resRestore.Err != nil {
		t.Fatalf("restore --wait failed after Watch disconnect: %v\nstdout:\n%s\nstderr:\n%s",
			resRestore.Err, resRestore.Stdout, resRestore.Stderr)
	}

	// 5. CLI short timeout exits cleanly when restore never binds.
	startTimeout := time.Now()
	resTimeout := runCLI(t, 15*time.Second, env.kubeconfig, "",
		"restore", "-n", "fault-ns", tvConflict.Name, "--wait", "--timeout", "1s")
	if resTimeout.Err == nil {
		t.Fatalf("expected restore --wait --timeout 1s to fail when PVC stays Pending")
	}
	if elapsed := time.Since(startTimeout); elapsed > 8*time.Second {
		t.Fatalf("restore --wait --timeout 1s took too long: %s", elapsed)
	}
	// Cleanly finish binding tvConflict so no pending restore lingers.
	env.bindRestoredPair("fault-ns", "pvc-conflict", "pv-conflict")
	eventually(t, 15*time.Second, 150*time.Millisecond, "tvConflict deleted after bind", func() error {
		var tv voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "fault-ns", Name: tvConflict.Name}, &tv); !apierrors.IsNotFound(err) {
			return fmt.Errorf("still exists: %v", err)
		}
		return nil
	})

	// 6. recover-orphan PV PATCH 409 conflict rolls back newly created unbound PVC (zero orphan leak).
	_, _ = env.createBoundPair("fault-ns", "pvc-orphan", "pv-orphan", "std", "1Gi", nil)
	env.waitPVManaged("pv-orphan", 15*time.Second)
	if err := env.releasePair("fault-ns", "pvc-orphan", "pv-orphan"); err != nil {
		t.Fatal(err)
	}
	tvOrphan := env.waitTrashedVolume("fault-ns", "pv-orphan", 15*time.Second)
	if err := env.client.Delete(ctx, tvOrphan); err != nil {
		t.Fatalf("delete tvOrphan to create ViewMissing orphan: %v", err)
	}
	eventually(t, 10*time.Second, 150*time.Millisecond, "tvOrphan deleted", func() error {
		var tv voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "fault-ns", Name: tvOrphan.Name}, &tv); !apierrors.IsNotFound(err) {
			return fmt.Errorf("still exists")
		}
		return nil
	})

	env.proxy.AddRule(&faultRule{
		Method:       "PATCH",
		PathContains: "/api/v1/persistentvolumes/pv-orphan",
		StatusCode:   409,
		Reason:       metav1.StatusReasonConflict,
		Message:      "persistent conflict to force recover-orphan PVC rollback",
		Remaining:    -1,
	})
	resRollback := runCLI(t, 15*time.Second, env.kubeconfig, "",
		"recover-orphan", "pv-orphan", "--to-namespace", "fault-ns", "--claim-name", "rollback-pvc", "--yes")
	if resRollback.Err == nil {
		t.Fatalf("expected recover-orphan to fail under persistent PV 409 conflict")
	}
	if strings.Contains(resRollback.Stderr, "failed to roll back") {
		t.Fatalf("recover-orphan reported rollback failure: %s", resRollback.Stderr)
	}
	var leakedPVC corev1.PersistentVolumeClaim
	err := env.client.Get(ctx, types.NamespacedName{Namespace: "fault-ns", Name: "rollback-pvc"}, &leakedPVC)
	if err == nil {
		// In envtest (no kube-controller-manager), pvc-protection finalizer keeps deleted PVCs
		// in Terminating state until cleared; a non-zero DeletionTimestamp proves rollback succeeded.
		if leakedPVC.DeletionTimestamp.IsZero() {
			t.Fatalf("recover-orphan leaked live unbound PVC on PV PATCH conflict (DeletionTimestamp is zero)")
		}
		leakedPVC.Finalizers = nil
		_ = env.client.Update(ctx, &leakedPVC)
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("check rollback-pvc: %v", err)
	}

	// Clear fault -> recover-orphan now succeeds cleanly.
	env.proxy.ClearRules()
	mustCLI(t, 15*time.Second, env.kubeconfig, "",
		"recover-orphan", "pv-orphan", "--to-namespace", "fault-ns", "--claim-name", "recovered-pvc", "--yes")
	env.bindRestoredPair("fault-ns", "recovered-pvc", "pv-orphan")

	if err := mgr.StopGraceful(15 * time.Second); err != nil {
		t.Fatalf("stop mgr-fault: %v", err)
	}
	assertNoDuplicateJSONKeys(t, "mgr-fault", mgr.Logs())
}

// TestE2EProcessLeaderElectionFailoverAndMetrics runs two real manager processes with
// leader election, verifies leader vs standby Prometheus metrics, SIGKILL failover,
// and TLS 1.2 + authz enforcement on --metrics-secure=true.
func TestE2EProcessLeaderElectionFailoverAndMetrics(t *testing.T) {
	env := newProcessEnv(t)
	ctx := context.Background()

	env.createStorageClass("ha-sc", nil, nil)
	env.createNamespace("ha-lease", nil, nil)
	env.createNamespace("ha-app", nil, nil)

	mgrA := startManagerProcess(t, managerStartOpts{
		Name:          "mgr-ha-a",
		Kubeconfig:    env.kubeconfig,
		EnableMetrics: true,
		SecureMetrics: false,
		ExtraArgs: []string{
			"--default-retention=1h",
			"--leader-elect=true",
			"--leader-election-namespace=ha-lease",
		},
	})
	mgrB := startManagerProcess(t, managerStartOpts{
		Name:          "mgr-ha-b",
		Kubeconfig:    env.kubeconfig,
		EnableMetrics: true,
		SecureMetrics: false,
		ExtraArgs: []string{
			"--default-retention=1h",
			"--leader-elect=true",
			"--leader-election-namespace=ha-lease",
		},
	})
	mgrA.WaitReady(20 * time.Second)
	mgrB.WaitReady(20 * time.Second)

	// Determine leader vs standby via /metrics (only leader exposes voltrash_expiry_paused) + Lease.
	var leader, standby *managerProcess
	var initialHolder string
	eventually(t, 20*time.Second, 250*time.Millisecond, "leader election established", func() error {
		var lease coordinationv1.Lease
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "ha-lease", Name: "voltrash.scclabs.dev"}, &lease); err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
			return fmt.Errorf("lease holder empty")
		}
		mA, errA := mgrA.ScrapeMetrics()
		mB, errB := mgrB.ScrapeMetrics()
		if errA != nil || errB != nil {
			return fmt.Errorf("scrape errors: A=%v B=%v", errA, errB)
		}
		_, aLeads := parsePromMetric(mA, "voltrash_expiry_paused")
		_, bLeads := parsePromMetric(mB, "voltrash_expiry_paused")
		if aLeads == bLeads {
			return fmt.Errorf("expected exactly one leader exporting gauges, got a=%v b=%v", aLeads, bLeads)
		}
		initialHolder = *lease.Spec.HolderIdentity
		if aLeads {
			leader, standby = mgrA, mgrB
		} else {
			leader, standby = mgrB, mgrA
		}
		return nil
	})

	// Verify leader exposes all 19 pre-initialized voltrash_operations_total series.
	leaderBody, err := leader.ScrapeMetrics()
	if err != nil {
		t.Fatalf("scrape leader metrics: %v", err)
	}
	if n := countPromMetricLines(leaderBody, "voltrash_operations_total"); n != 19 {
		t.Fatalf("expected 19 pre-initialized voltrash_operations_total series, got %d", n)
	}
	standbyBody, err := standby.ScrapeMetrics()
	if err != nil {
		t.Fatalf("scrape standby metrics: %v", err)
	}
	if _, ok := parsePromMetric(standbyBody, "voltrash_managed_volumes"); ok {
		t.Fatalf("standby unexpectedly exported leader-only gauge voltrash_managed_volumes")
	}

	// Protect + trash a volume while initial leader holds the lease.
	_, _ = env.createBoundPair("ha-app", "pvc-ha-1", "pv-ha-1", "ha-sc", "2Gi", nil)
	env.waitPVManaged("pv-ha-1", 15*time.Second)
	if err := env.releasePair("ha-app", "pvc-ha-1", "pv-ha-1"); err != nil {
		t.Fatal(err)
	}
	tv1 := env.waitTrashedVolume("ha-app", "pv-ha-1", 15*time.Second)

	eventually(t, 10*time.Second, 200*time.Millisecond, "leader metrics reflect trashed volume", func() error {
		body, err := leader.ScrapeMetrics()
		if err != nil {
			return err
		}
		v, ok := parsePromMetric(body, "voltrash_trashed_volumes", `namespace="ha-app"`, `storageclass="ha-sc"`)
		if !ok || v != 1 {
			return fmt.Errorf("voltrash_trashed_volumes=%v (ok=%v), want 1", v, ok)
		}
		p, ok := parsePromMetric(body, "voltrash_operations_total", `operation="protect"`, `result="success"`)
		if !ok || p < 1 {
			return fmt.Errorf("protect counter=%v (ok=%v)", p, ok)
		}
		tr, ok := parsePromMetric(body, "voltrash_operations_total", `operation="trash"`, `result="success"`)
		if !ok || tr < 1 {
			return fmt.Errorf("trash counter=%v (ok=%v)", tr, ok)
		}
		return nil
	})

	// SIGKILL leader -> standby must take over Lease & export gauges & reconcile!
	leader.Kill()
	assertNoDuplicateJSONKeys(t, leader.name, leader.Logs())

	eventually(t, 35*time.Second, 500*time.Millisecond, "standby acquires lease after leader SIGKILL", func() error {
		var lease coordinationv1.Lease
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "ha-lease", Name: "voltrash.scclabs.dev"}, &lease); err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" || *lease.Spec.HolderIdentity == initialHolder {
			return fmt.Errorf("lease holder still %v", lease.Spec.HolderIdentity)
		}
		body, err := standby.ScrapeMetrics()
		if err != nil {
			return err
		}
		v, ok := parsePromMetric(body, "voltrash_trashed_volumes", `namespace="ha-app"`, `storageclass="ha-sc"`)
		if !ok || v != 1 {
			return fmt.Errorf("promoted standby voltrash_trashed_volumes=%v (ok=%v), want 1", v, ok)
		}
		return nil
	})

	// Promoted standby must handle both purge of existing TV and new PV lifecycle.
	mustCLI(t, 20*time.Second, env.kubeconfig, "", "purge", "-n", "ha-app", tv1.Name, "--yes", "--wait")
	env.waitPVRevertedDelete("pv-ha-1", 15*time.Second)

	_, _ = env.createBoundPair("ha-app", "pvc-ha-2", "pv-ha-2", "ha-sc", "1Gi", nil)
	env.waitPVManaged("pv-ha-2", 15*time.Second)
	if err := env.releasePair("ha-app", "pvc-ha-2", "pv-ha-2"); err != nil {
		t.Fatal(err)
	}
	_ = env.waitTrashedVolume("ha-app", "pv-ha-2", 15*time.Second)

	if err := standby.StopGraceful(15 * time.Second); err != nil {
		t.Fatalf("stop promoted standby: %v", err)
	}
	assertNoDuplicateJSONKeys(t, standby.name, standby.Logs())

	// Also verify --metrics-secure=true enforces TLS >= 1.2 and rejects unauthenticated scrapes.
	mgrSecure := startManagerProcess(t, managerStartOpts{
		Name:          "mgr-secure-metrics",
		Kubeconfig:    env.kubeconfig,
		EnableMetrics: true,
		SecureMetrics: true,
		ExtraArgs:     []string{"--default-retention=1h"},
	})
	mgrSecure.WaitReady(20 * time.Second)
	eventually(t, 10*time.Second, 200*time.Millisecond, "secure metrics TLS 1.2 + authz rejection", func() error {
		return mgrSecure.VerifySecureMetricsTLS12AndAuthRejection()
	})
	if err := mgrSecure.StopGraceful(15 * time.Second); err != nil {
		t.Fatalf("stop mgr-secure-metrics: %v", err)
	}
	assertNoDuplicateJSONKeys(t, mgrSecure.name, mgrSecure.Logs())
}

// TestE2EProcessPolicyMatrixExpiryEvictionAndPause exercises real automatic expiration +
// ExpiringSoon metrics/events, --pause-expiry with crash-safe interrupted purge recovery,
// --quota-exceeded-policy=evict-oldest (preserving restoring volumes + concurrent intake storm),
// and protection scope flags + global --allow-purge=false.
func TestE2EProcessPolicyMatrixExpiryEvictionAndPause(t *testing.T) {
	t.Run("AutoExpiryAndExpiringSoon", func(t *testing.T) {
		env := newProcessEnv(t)
		ctx := context.Background()
		env.createStorageClass("exp-sc", nil, nil)
		env.createNamespace("exp-ns", nil, nil)

		mgr := startManagerProcess(t, managerStartOpts{
			Name:          "mgr-expiry",
			Kubeconfig:    env.kubeconfig,
			EnableMetrics: true,
			SecureMetrics: false,
			ExtraArgs: []string{
				"--default-retention=5s",
				"--expiring-soon-threshold=4s",
			},
		})
		mgr.WaitReady(20 * time.Second)

		_, _ = env.createBoundPair("exp-ns", "pvc-exp", "pv-exp", "exp-sc", "1Gi", nil)
		env.waitPVManaged("pv-exp", 15*time.Second)
		if err := env.releasePair("exp-ns", "pvc-exp", "pv-exp"); err != nil {
			t.Fatal(err)
		}
		tv := env.waitTrashedVolume("exp-ns", "pv-exp", 15*time.Second)

		// Must observe ExpiringSoon condition & gauge before expiry.
		eventually(t, 10*time.Second, 150*time.Millisecond, "ExpiringSoon condition and gauge", func() error {
			var cur voltrashv1alpha1.TrashedVolume
			if err := env.client.Get(ctx, types.NamespacedName{Namespace: "exp-ns", Name: tv.Name}, &cur); err != nil {
				return err
			}
			cond := findCondition(cur.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiringSoon)
			if cond == nil || cond.Status != metav1.ConditionTrue {
				return fmt.Errorf("ExpiringSoon condition not True yet")
			}
			body, err := mgr.ScrapeMetrics()
			if err != nil {
				return err
			}
			v, ok := parsePromMetric(body, "voltrash_expiring_soon_volumes", `storageclass="exp-sc"`)
			if !ok || v < 1 {
				return fmt.Errorf("voltrash_expiring_soon_volumes=%v (ok=%v)", v, ok)
			}
			return nil
		})
		waitForEventReason(t, env.clientset, "exp-ns", "TrashedVolume", tv.Name, "ExpiringSoon", 10*time.Second)

		// Automatic expiry reclaims PV, deletes TrashedVolume, records Expired event & metric.
		env.waitPVRevertedDelete("pv-exp", 20*time.Second)
		eventually(t, 10*time.Second, 150*time.Millisecond, "expired TV deleted and metric incremented", func() error {
			var cur voltrashv1alpha1.TrashedVolume
			if err := env.client.Get(ctx, types.NamespacedName{Namespace: "exp-ns", Name: tv.Name}, &cur); !apierrors.IsNotFound(err) {
				return fmt.Errorf("tv still exists")
			}
			body, err := mgr.ScrapeMetrics()
			if err != nil {
				return err
			}
			v, ok := parsePromMetric(body, "voltrash_operations_total", `operation="expire"`, `result="success"`)
			if !ok || v < 1 {
				return fmt.Errorf("expire counter=%v (ok=%v)", v, ok)
			}
			return nil
		})
		waitForEventReason(t, env.clientset, metav1.NamespaceAll, "PersistentVolume", "pv-exp", "Expired", 10*time.Second)

		if err := mgr.StopGraceful(15 * time.Second); err != nil {
			t.Fatalf("stop mgr-expiry: %v", err)
		}
		assertNoDuplicateJSONKeys(t, mgr.name, mgr.Logs())
	})

	t.Run("PauseExpiryAndCrashSafePurge", func(t *testing.T) {
		env := newProcessEnv(t)
		ctx := context.Background()
		env.createStorageClass("pause-sc", nil, nil)
		env.createNamespace("pause-ns", nil, nil)

		mgrPaused1 := startManagerProcess(t, managerStartOpts{
			Name:          "mgr-paused-1",
			Kubeconfig:    env.kubeconfig,
			EnableMetrics: true,
			SecureMetrics: false,
			ExtraArgs: []string{
				"--default-retention=2s",
				"--pause-expiry=true",
			},
		})
		mgrPaused1.WaitReady(20 * time.Second)

		_, _ = env.createBoundPair("pause-ns", "pvc-overdue", "pv-overdue", "pause-sc", "1Gi", nil)
		_, _ = env.createBoundPair("pause-ns", "pvc-purge-crash", "pv-purge-crash", "pause-sc", "1Gi", nil)
		env.waitPVManaged("pv-overdue", 15*time.Second)
		env.waitPVManaged("pv-purge-crash", 15*time.Second)

		if err := env.releasePair("pause-ns", "pvc-overdue", "pv-overdue"); err != nil {
			t.Fatal(err)
		}
		if err := env.releasePair("pause-ns", "pvc-purge-crash", "pv-purge-crash"); err != nil {
			t.Fatal(err)
		}
		tvOverdue := env.waitTrashedVolume("pause-ns", "pv-overdue", 15*time.Second)
		tvPurge := env.waitTrashedVolume("pause-ns", "pv-purge-crash", 15*time.Second)

		// Wait until past expiry and verify paused condition + overdue metrics + retention preserved.
		eventually(t, 12*time.Second, 200*time.Millisecond, "ExpiryPaused condition and overdue metrics", func() error {
			var tv voltrashv1alpha1.TrashedVolume
			if err := env.client.Get(ctx, types.NamespacedName{Namespace: "pause-ns", Name: tvOverdue.Name}, &tv); err != nil {
				return err
			}
			cond := findCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeExpiryPaused)
			if cond == nil || cond.Status != metav1.ConditionTrue {
				return fmt.Errorf("ExpiryPaused condition not True")
			}
			body, err := mgrPaused1.ScrapeMetrics()
			if err != nil {
				return err
			}
			pausedVal, ok := parsePromMetric(body, "voltrash_expiry_paused")
			if !ok || pausedVal != 1 {
				return fmt.Errorf("voltrash_expiry_paused=%v (ok=%v)", pausedVal, ok)
			}
			overdueVal, ok := parsePromMetric(body, "voltrash_overdue_trashed_volumes", `storageclass="pause-sc"`)
			if !ok || overdueVal < 2 {
				return fmt.Errorf("voltrash_overdue_trashed_volumes=%v (ok=%v), want >= 2", overdueVal, ok)
			}
			return nil
		})

		consistently(t, 2*time.Second, 250*time.Millisecond, "paused overdue PV stays Retain", func() error {
			var pv corev1.PersistentVolume
			if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-overdue"}, &pv); err != nil {
				return err
			}
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return fmt.Errorf("pv-overdue reverted while paused")
			}
			return nil
		})

		// Inject fault blocking ONLY PV reclaim-policy revert to Delete on pv-purge-crash,
		// so spec.purge=true stamps purging=true and deletes TV, then fails before PV revert!
		env.proxy.AddRule(&faultRule{
			Method:       "PATCH",
			PathContains: "/api/v1/persistentvolumes/pv-purge-crash",
			BodyContains: `"Delete"`,
			StatusCode:   500,
			Reason:       metav1.StatusReasonInternalError,
			Message:      "block PV revert to simulate mid-purge crash",
			Remaining:    -1,
		})
		if err := patchObjectJSON(ctx, env.client, &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Namespace: "pause-ns", Name: tvPurge.Name},
		}, map[string]any{"spec": map[string]any{"purge": true}}); err != nil {
			t.Fatal(err)
		}
		eventually(t, 15*time.Second, 150*time.Millisecond, "purging=true stamped and TV deleted before crash", func() error {
			var pv corev1.PersistentVolume
			if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-purge-crash"}, &pv); err != nil {
				return err
			}
			if pv.Annotations[trash.AnnotationPurging] != trash.ValueTrue {
				return fmt.Errorf("purging annotation not stamped yet")
			}
			var tv voltrashv1alpha1.TrashedVolume
			if err := env.client.Get(ctx, types.NamespacedName{Namespace: "pause-ns", Name: tvPurge.Name}, &tv); !apierrors.IsNotFound(err) {
				return fmt.Errorf("tvPurge not yet deleted")
			}
			return nil
		})

		// SIGKILL mid-purge and clear fault.
		mgrPaused1.Kill()
		assertNoDuplicateJSONKeys(t, mgrPaused1.name, mgrPaused1.Logs())
		env.proxy.ClearRules()

		// Restart STILL with --pause-expiry=true: pv-purge-crash MUST finish reclamation via purging=true,
		// while pv-overdue MUST stay paused and retained!
		mgrPaused2 := startManagerProcess(t, managerStartOpts{
			Name:       "mgr-paused-2",
			Kubeconfig: env.kubeconfig,
			ExtraArgs: []string{
				"--default-retention=2s",
				"--pause-expiry=true",
			},
		})
		mgrPaused2.WaitReady(20 * time.Second)
		env.waitPVRevertedDelete("pv-purge-crash", 15*time.Second)

		consistently(t, 1500*time.Millisecond, 250*time.Millisecond, "pv-overdue remains paused after restart", func() error {
			var pv corev1.PersistentVolume
			if err := env.client.Get(ctx, types.NamespacedName{Name: "pv-overdue"}, &pv); err != nil {
				return err
			}
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return fmt.Errorf("pv-overdue reverted while pause-expiry=true")
			}
			return nil
		})
		if err := mgrPaused2.StopGraceful(15 * time.Second); err != nil {
			t.Fatalf("stop mgr-paused-2: %v", err)
		}
		assertNoDuplicateJSONKeys(t, mgrPaused2.name, mgrPaused2.Logs())

		// Restart with --pause-expiry=false -> pv-overdue is immediately expired & reclaimed.
		mgrResume := startManagerProcess(t, managerStartOpts{
			Name:       "mgr-resume",
			Kubeconfig: env.kubeconfig,
			ExtraArgs: []string{
				"--default-retention=2s",
				"--pause-expiry=false",
			},
		})
		mgrResume.WaitReady(20 * time.Second)
		env.waitPVRevertedDelete("pv-overdue", 15*time.Second)

		if err := mgrResume.StopGraceful(15 * time.Second); err != nil {
			t.Fatalf("stop mgr-resume: %v", err)
		}
		assertNoDuplicateJSONKeys(t, mgrResume.name, mgrResume.Logs())
	})

	t.Run("EvictOldestByteQuotaAndConcurrencyStorm", func(t *testing.T) {
		env := newProcessEnv(t)
		ctx := context.Background()
		env.createStorageClass("quota-sc", nil, nil)
		env.createNamespace("evict-ns", nil, nil)
		env.createNamespace("byte-ns", nil, map[string]string{
			trash.AnnotationMaxTrashedBytes: "3Gi",
		})
		env.createNamespace("storm-ns", nil, nil)

		mgr := startManagerProcess(t, managerStartOpts{
			Name:          "mgr-quota",
			Kubeconfig:    env.kubeconfig,
			EnableMetrics: true,
			SecureMetrics: false,
			ExtraArgs: []string{
				"--default-retention=1h",
				"--max-trashed-volumes-per-namespace=2",
				"--quota-exceeded-policy=evict-oldest",
				"--max-concurrent-reconciles=8",
			},
		})
		mgr.WaitReady(20 * time.Second)

		// 1. Evict-oldest skips Restoring PV even when it is oldest, evicts oldest idle PV instead.
		_, _ = env.createBoundPair("evict-ns", "pvc-r1", "pv-r1", "quota-sc", "1Gi", nil)
		_, _ = env.createBoundPair("evict-ns", "pvc-idle", "pv-idle", "quota-sc", "1Gi", nil)
		_, _ = env.createBoundPair("evict-ns", "pvc-new", "pv-new", "quota-sc", "1Gi", nil)
		for _, pvName := range []string{"pv-r1", "pv-idle", "pv-new"} {
			env.waitPVManaged(pvName, 15*time.Second)
		}

		if err := env.releasePair("evict-ns", "pvc-r1", "pv-r1"); err != nil {
			t.Fatal(err)
		}
		tvR1 := env.waitTrashedVolume("evict-ns", "pv-r1", 15*time.Second)
		// Start restore on pv-r1 so it enters Restoring (must never be evicted).
		mustCLI(t, 15*time.Second, env.kubeconfig, "", "restore", "-n", "evict-ns", tvR1.Name)
		eventually(t, 15*time.Second, 150*time.Millisecond, "tvR1 Restoring", func() error {
			var cur voltrashv1alpha1.TrashedVolume
			if err := env.client.Get(ctx, types.NamespacedName{Namespace: "evict-ns", Name: tvR1.Name}, &cur); err != nil {
				return err
			}
			if cur.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoring {
				return fmt.Errorf("phase=%s", cur.Status.Phase)
			}
			return nil
		})

		time.Sleep(1100 * time.Millisecond) // ensure strictly newer expireAt for pv-idle & pv-new
		if err := env.releasePair("evict-ns", "pvc-idle", "pv-idle"); err != nil {
			t.Fatal(err)
		}
		_ = env.waitTrashedVolume("evict-ns", "pv-idle", 15*time.Second)

		time.Sleep(1100 * time.Millisecond)
		if err := env.releasePair("evict-ns", "pvc-new", "pv-new"); err != nil {
			t.Fatal(err)
		}
		_ = env.waitTrashedVolume("evict-ns", "pv-new", 15*time.Second)

		// pv-idle must be evicted while pv-r1 stays Restoring.
		env.waitPVRevertedDelete("pv-idle", 15*time.Second)
		waitForEventReason(t, env.clientset, metav1.NamespaceAll, "PersistentVolume", "pv-idle", "TrashQuotaEvicted", 10*time.Second)
		var curR1 voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "evict-ns", Name: tvR1.Name}, &curR1); err != nil {
			t.Fatalf("restoring TV was unexpectedly evicted: %v", err)
		}
		if curR1.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoring {
			t.Fatalf("restoring TV phase=%s, want Restoring", curR1.Status.Phase)
		}

		// 2. Byte quota (3Gi) with 2Gi PVs evicts first PV when second enters trash.
		_, _ = env.createBoundPair("byte-ns", "pvc-b1", "pv-b1", "quota-sc", "2Gi", nil)
		_, _ = env.createBoundPair("byte-ns", "pvc-b2", "pv-b2", "quota-sc", "2Gi", nil)
		env.waitPVManaged("pv-b1", 15*time.Second)
		env.waitPVManaged("pv-b2", 15*time.Second)
		if err := env.releasePair("byte-ns", "pvc-b1", "pv-b1"); err != nil {
			t.Fatal(err)
		}
		_ = env.waitTrashedVolume("byte-ns", "pv-b1", 15*time.Second)
		time.Sleep(1100 * time.Millisecond)
		if err := env.releasePair("byte-ns", "pvc-b2", "pv-b2"); err != nil {
			t.Fatal(err)
		}
		_ = env.waitTrashedVolume("byte-ns", "pv-b2", 15*time.Second)
		env.waitPVRevertedDelete("pv-b1", 15*time.Second)

		// 3. Concurrent intake storm: 6 PVs released simultaneously under quota=2 (evict-oldest).
		const stormCount = 6
		for i := range stormCount {
			pvcName := fmt.Sprintf("pvc-s-%d", i)
			pvName := fmt.Sprintf("pv-s-%d", i)
			_, _ = env.createBoundPair("storm-ns", pvcName, pvName, "quota-sc", "1Gi", nil)
			env.waitPVManaged(pvName, 15*time.Second)
		}
		var wg sync.WaitGroup
		errCh := make(chan error, stormCount)
		for i := range stormCount {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errCh <- env.releasePair("storm-ns", fmt.Sprintf("pvc-s-%d", idx), fmt.Sprintf("pv-s-%d", idx))
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatalf("storm release error: %v", err)
			}
		}

		// Must converge cleanly to <= 2 trashed PVs, remaining reverted to Delete, TV count matches.
		eventually(t, 25*time.Second, 250*time.Millisecond, "concurrent intake storm converges under quota=2", func() error {
			trashedCount := 0
			revertedCount := 0
			for i := range stormCount {
				var pv corev1.PersistentVolume
				if err := env.client.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("pv-s-%d", i)}, &pv); err != nil {
					return err
				}
				if trash.IsTrashed(pv.Labels) {
					trashedCount++
				} else if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete && !trash.IsManaged(pv.Labels) {
					revertedCount++
				} else {
					return fmt.Errorf("pv-s-%d still in transitional state: labels=%v policy=%s",
						i, pv.Labels, pv.Spec.PersistentVolumeReclaimPolicy)
				}
			}
			if trashedCount == 0 || trashedCount > 2 || trashedCount+revertedCount != stormCount {
				return fmt.Errorf("trashed=%d reverted=%d total=%d", trashedCount, revertedCount, stormCount)
			}
			var tvList voltrashv1alpha1.TrashedVolumeList
			if err := env.client.List(ctx, &tvList, client.InNamespace("storm-ns")); err != nil {
				return err
			}
			if len(tvList.Items) != trashedCount {
				return fmt.Errorf("tv count=%d != trashed pv count=%d", len(tvList.Items), trashedCount)
			}
			return nil
		})

		if err := mgr.StopGraceful(15 * time.Second); err != nil {
			t.Fatalf("stop mgr-quota: %v", err)
		}
		assertNoDuplicateJSONKeys(t, mgr.name, mgr.Logs())
	})

	t.Run("ProtectionScopeAndGlobalAllowPurgeFalse", func(t *testing.T) {
		env := newProcessEnv(t)
		ctx := context.Background()

		env.createStorageClass("sc-inc", nil, nil)
		env.createStorageClass("sc-both", nil, nil)
		env.createStorageClass("sc-other", nil, nil)

		env.createNamespace("ns-ok", map[string]string{"e2e-protect": "yes"}, nil)
		env.createNamespace("ns-excl", map[string]string{"e2e-protect": "yes"}, nil)
		env.createNamespace("ns-unlabeled", nil, nil)

		mgr := startManagerProcess(t, managerStartOpts{
			Name:       "mgr-scope",
			Kubeconfig: env.kubeconfig,
			ExtraArgs: []string{
				"--default-retention=1h",
				"--max-retention=24h",
				"--include-storage-classes=sc-inc,sc-both",
				"--exclude-storage-classes=sc-both",
				"--exclude-namespaces=ns-excl",
				"--namespace-selector=e2e-protect=yes",
				"--allow-purge=false",
			},
		})
		mgr.WaitReady(20 * time.Second)

		_, _ = env.createBoundPair("ns-ok", "pvc-inc", "pv-inc", "sc-inc", "1Gi", nil)
		_, _ = env.createBoundPair("ns-ok", "pvc-both", "pv-both", "sc-both", "1Gi", nil)
		_, _ = env.createBoundPair("ns-ok", "pvc-other", "pv-other", "sc-other", "1Gi", nil)
		_, _ = env.createBoundPair("ns-excl", "pvc-excl", "pv-excl", "sc-inc", "1Gi", nil)
		_, _ = env.createBoundPair("ns-unlabeled", "pvc-unlab", "pv-unlab", "sc-inc", "1Gi", nil)

		env.waitPVManaged("pv-inc", 15*time.Second)

		consistently(t, 2*time.Second, 250*time.Millisecond, "out-of-scope PVs stay unmanaged", func() error {
			for _, pvName := range []string{"pv-both", "pv-other", "pv-excl", "pv-unlab"} {
				var pv corev1.PersistentVolume
				if err := env.client.Get(ctx, types.NamespacedName{Name: pvName}, &pv); err != nil {
					return err
				}
				if trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
					return fmt.Errorf("out-of-scope pv %s unexpectedly managed", pvName)
				}
			}
			return nil
		})

		// Dynamically labeling ns-unlabeled with e2e-protect=yes brings pv-unlab into protection!
		if err := patchObjectJSON(ctx, env.client, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "ns-unlabeled"},
		}, map[string]any{
			"metadata": map[string]any{"labels": map[string]string{"e2e-protect": "yes"}},
		}); err != nil {
			t.Fatal(err)
		}
		env.waitPVManaged("pv-unlab", 15*time.Second)

		// Global --allow-purge=false rejects purge (PurgeDisabled) while still allowing extend!
		if err := env.releasePair("ns-ok", "pvc-inc", "pv-inc"); err != nil {
			t.Fatal(err)
		}
		tv := env.waitTrashedVolume("ns-ok", "pv-inc", 15*time.Second)
		resPurge := runCLI(t, 15*time.Second, env.kubeconfig, "", "purge", "-n", "ns-ok", tv.Name, "--yes", "--wait", "--timeout", "10s")
		if resPurge.Err == nil || !strings.Contains(strings.ToLower(resPurge.Stderr+resPurge.Stdout+resPurge.Err.Error()), "disabled") {
			t.Fatalf("expected purge --wait to report disabled, got err=%v stdout=%q stderr=%q",
				resPurge.Err, resPurge.Stdout, resPurge.Stderr)
		}
		var curTV voltrashv1alpha1.TrashedVolume
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "ns-ok", Name: tv.Name}, &curTV); err != nil {
			t.Fatal(err)
		}
		if curTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
			t.Fatalf("phase=%s, want PurgeDisabled", curTV.Status.Phase)
		}
		waitForEventReason(t, env.clientset, "ns-ok", "TrashedVolume", tv.Name, "PurgeDisabled", 10*time.Second)

		// Extend must still succeed while in PurgeDisabled phase.
		mustCLI(t, 15*time.Second, env.kubeconfig, "", "extend", "-n", "ns-ok", tv.Name, "--by", "2h", "--wait")
		if err := env.client.Get(ctx, types.NamespacedName{Namespace: "ns-ok", Name: tv.Name}, &curTV); err != nil {
			t.Fatal(err)
		}
		extCond := findCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
		if extCond == nil || extCond.Status != metav1.ConditionTrue {
			t.Fatalf("expected RetentionExtended=True in PurgeDisabled phase, got %+v", extCond)
		}

		if err := mgr.StopGraceful(15 * time.Second); err != nil {
			t.Fatalf("stop mgr-scope: %v", err)
		}
		assertNoDuplicateJSONKeys(t, mgr.name, mgr.Logs())
	})
}
