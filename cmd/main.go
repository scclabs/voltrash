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

// Command manager runs the volume trash operator: it protects Bound
// PersistentVolumes with Retain and manages trashed volumes until restoration
// or expiry.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"math"
	"os"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/controller"
	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(eventsv1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(voltrashv1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var defaultRetentionRaw string
	var maxRetentionRaw string
	var allowPurge bool
	var enableLeaderElection bool
	var secureMetrics bool
	var enableHTTP2 bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var maxConcurrentReconciles int
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&defaultRetentionRaw, "default-retention", "168h",
		"Default retention duration for trashed volumes when not overridden by Namespace annotation "+
			trash.AnnotationRetention+" (e.g. 168h, 7d).")
	flag.StringVar(&maxRetentionRaw, "max-retention", "720h",
		"Maximum total retention duration from trashedAt allowed via TrashedVolume.spec.extendUntil "+
			"(e.g. 720h, 30d; set to 0 to disable the limit).")
	flag.BoolVar(&allowPurge, "allow-purge", true,
		"Allow immediate reclamation of trashed volumes when TrashedVolume.spec.purge is set to true.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 50,
		"Maximum sustained QPS to the Kubernetes API server from the controller client.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 100,
		"Maximum burst for throttle to the Kubernetes API server from the controller client.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8,
		"Maximum number of concurrent reconciles per controller.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	defaultRetention, err := trash.ParseDuration(defaultRetentionRaw)
	if err != nil {
		setupLog.Error(err, "Invalid --default-retention value", "value", defaultRetentionRaw)
		os.Exit(1)
	}
	maxRetention, err := trash.ParseNonNegativeDuration(maxRetentionRaw)
	if err != nil {
		setupLog.Error(err, "Invalid --max-retention value", "value", maxRetentionRaw)
		os.Exit(1)
	}
	if maxRetention > 0 && defaultRetention > maxRetention {
		setupLog.Info("Raised effective max retention to match default retention",
			"maxRetention", maxRetention.String(), "defaultRetention", defaultRetention.String())
	}
	if math.IsNaN(kubeAPIQPS) || math.IsInf(kubeAPIQPS, 0) || kubeAPIQPS <= 0 {
		setupLog.Error(nil, "Invalid --kube-api-qps value; must be positive and finite", "value", kubeAPIQPS)
		os.Exit(1)
	}
	if kubeAPIBurst <= 0 {
		setupLog.Error(nil, "Invalid --kube-api-burst value; must be positive", "value", kubeAPIBurst)
		os.Exit(1)
	}
	if maxConcurrentReconciles < 1 {
		setupLog.Error(nil, "Invalid --max-concurrent-reconciles value; must be at least 1", "value", maxConcurrentReconciles)
		os.Exit(1)
	}

	// HTTP/2 is disabled unless asked for, to be safe from the HTTP/2 Stream
	// Cancellation and Rapid Reset CVEs. See:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		// Protects the metrics endpoint with authn/authz; see
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics/filters
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(kubeAPIQPS)
	restCfg.Burst = kubeAPIBurst

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  controller.CacheOptions(),
		Metrics:                metricsServerOptions,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "voltrash.scclabs.dev",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := (&controller.ProtectReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Recorder:                mgr.GetEventRecorder("voltrash.scclabs.dev/protect"),
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "voltrash-protect")
		os.Exit(1)
	}
	if err := (&controller.TrashReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		DefaultRetention:        defaultRetention,
		MaxRetention:            maxRetention,
		AllowPurge:              allowPurge,
		Recorder:                mgr.GetEventRecorder("voltrash.scclabs.dev/trash"),
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "voltrash-trash")
		os.Exit(1)
	}

	collector := metrics.NewCollector(mgr.Elected())
	if err := collector.SetupWithCache(context.Background(), mgr.GetCache()); err != nil {
		setupLog.Error(err, "Failed to set up metrics collector")
		os.Exit(1)
	}
	ctrlmetrics.Registry.MustRegister(collector)

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
