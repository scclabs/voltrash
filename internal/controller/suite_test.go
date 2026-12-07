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

package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	testDefaultRetention = 24 * time.Hour
	testMaxRetention     = 72 * time.Hour
)

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	testEnv     *envtest.Environment
	cfg         *rest.Config
	k8sClient   client.Client
	envtestErr  error
)

func TestMain(m *testing.M) {
	// Skip spinning up envtest when running benchmarks only (-test.run=^$) or -short.
	runOnlyBench := false
	for _, arg := range os.Args[1:] {
		if arg == "-test.run=^$" || arg == "-test.short=true" {
			runOnlyBench = true
			break
		}
	}

	if !runOnlyBench {
		if err := setupEnvTest(); err != nil {
			envtestErr = err
		}
	}

	code := m.Run()

	if suiteCancel != nil {
		suiteCancel()
	}
	if testEnv != nil {
		if err := testEnv.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "failed to stop envtest: %v\n", err)
			if code == 0 {
				code = 1
			}
		}
	}
	os.Exit(code)
}

func setupEnvTest() error {
	logf.SetLogger(zap.New(zap.UseDevMode(true)))
	suiteCtx, suiteCancel = context.WithCancel(context.Background())

	for _, add := range []func(*k8sruntime.Scheme) error{
		corev1.AddToScheme,
		eventsv1.AddToScheme,
		storagev1.AddToScheme,
		voltrashv1alpha1.AddToScheme,
	} {
		if err := add(scheme.Scheme); err != nil {
			return err
		}
	}

	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
		},
		ErrorIfCRDPathMissing: true,
	}
	if dir := getFirstFoundEnvTestBinaryDir(); dir != "" {
		testEnv.BinaryAssetsDirectory = dir
	}

	var err error
	cfg, err = testEnv.Start()
	if err != nil {
		return err
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		return err
	}

	// Two test namespaces: one overriding retention to 1h via annotation, and
	// one without annotation (falls back to testDefaultRetention = 24h).
	if err := k8sClient.Create(suiteCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "ns-custom",
		Annotations: map[string]string{trash.AnnotationRetention: "1h"},
	}}); err != nil {
		return err
	}
	if err := k8sClient.Create(suiteCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-plain"}}); err != nil {
		return err
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme.Scheme,
		Cache:   CacheOptions(),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		return err
	}

	if err := (&ProtectReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Recorder:                mgr.GetEventRecorder("voltrash.scclabs.dev/protect"),
		MaxConcurrentReconciles: 4,
	}).SetupWithManager(mgr); err != nil {
		return err
	}
	if err := (&TrashReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		DefaultRetention:        testDefaultRetention,
		MaxRetention:            testMaxRetention,
		AllowPurge:              true,
		Recorder:                mgr.GetEventRecorder("voltrash.scclabs.dev/trash"),
		MaxConcurrentReconciles: 4,
	}).SetupWithManager(mgr); err != nil {
		return err
	}

	testCollector := metrics.NewCollector(mgr.Elected())
	if err := testCollector.SetupWithCache(suiteCtx, mgr.GetCache()); err != nil {
		return err
	}

	go func() {
		if err := mgr.Start(suiteCtx); err != nil {
			fmt.Fprintf(os.Stderr, "manager exited with error: %v\n", err)
		}
	}()

	syncCtx, syncCancel := context.WithTimeout(suiteCtx, 15*time.Second)
	defer syncCancel()
	if !mgr.GetCache().WaitForCacheSync(syncCtx) {
		return fmt.Errorf("timed out waiting for manager caches to sync")
	}
	return nil
}

func requireEnvTest(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping envtest integration test in -short mode")
	}
	if envtestErr != nil {
		t.Fatalf("envtest setup failed: %v", envtestErr)
	}
	if k8sClient == nil {
		t.Fatal("envtest client not initialized")
	}
}

func getFirstFoundEnvTestBinaryDir() string {
	basePath := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}
