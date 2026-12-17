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
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/controller"
	"github.com/scclabs/voltrash/internal/metrics"
	"github.com/scclabs/voltrash/internal/trash"
)

const defaultExpiryJitter = 2 * time.Minute

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(eventsv1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(storagev1.AddToScheme(scheme))
	utilruntime.Must(voltrashv1alpha1.AddToScheme(scheme))
}

type managerFlags struct {
	metricsAddr              string
	metricsCertPath          string
	metricsCertName          string
	metricsCertKey           string
	probeAddr                string
	defaultRetentionRaw      string
	maxRetentionRaw          string
	allowPurge               bool
	pauseExpiry              bool
	expiringSoonThresholdRaw string
	includeStorageClassesRaw string
	excludeStorageClassesRaw string
	excludeNamespacesRaw     string
	namespaceSelectorRaw     string
	maxTrashedVolumesPerNS   int
	maxTrashedBytesPerNSRaw  string
	quotaExceededPolicyRaw   string
	enableLeaderElection     bool
	leaderElectionNamespace  string
	secureMetrics            bool
	enableHTTP2              bool
	kubeAPIQPS               float64
	kubeAPIBurst             int
	maxConcurrentReconciles  int
}

type parsedConfig struct {
	defaultRetention        time.Duration
	maxRetention            time.Duration
	expiringSoonThreshold   time.Duration
	includeStorageClasses   map[string]struct{}
	excludeStorageClasses   map[string]struct{}
	excludeNamespaces       map[string]struct{}
	namespaceSelector       labels.Selector
	maxTrashedVolumesPerNS  int
	maxTrashedBytesPerNS    int64
	quotaExceededPolicy     string
	leaderElectionNamespace string
}

// bindFlags registers the manager flags on fs. It takes an explicit FlagSet so
// the registered defaults (notably the deny-by-default --allow-purge) can be
// asserted in tests without mutating the global flag.CommandLine.
func bindFlags(fs *flag.FlagSet, f *managerFlags) {
	fs.StringVar(&f.metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to. "+
			"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	fs.StringVar(&f.metricsCertPath, "metrics-cert-path", "",
		"The directory containing the metrics server TLS certificate and key (optional; uses self-signed cert when empty).")
	fs.StringVar(&f.metricsCertName, "metrics-cert-name", "tls.crt",
		"The name of the metrics server TLS certificate file inside --metrics-cert-path.")
	fs.StringVar(&f.metricsCertKey, "metrics-cert-key", "tls.key",
		"The name of the metrics server TLS key file inside --metrics-cert-path.")
	fs.StringVar(&f.probeAddr, "health-probe-bind-address", ":8081",
		"The address the probe endpoint binds to.")
	fs.StringVar(&f.defaultRetentionRaw, "default-retention", "168h",
		"Default retention duration for trashed volumes when not overridden by Namespace or StorageClass "+
			"annotation "+trash.AnnotationRetention+" (e.g. 168h, 7d).")
	fs.StringVar(&f.maxRetentionRaw, "max-retention", "720h",
		"Maximum total retention duration from trashedAt allowed via annotations or "+
			"TrashedVolume.spec.extendUntil (e.g. 720h, 30d; must be positive; 0 does not disable "+
			"the limit, set an explicit large value such as 87600h for effectively unbounded retention).")
	fs.BoolVar(&f.allowPurge, "allow-purge", false,
		"Deny immediate reclamation of trashed volumes by default. Set to true to allow immediate "+
			"reclamation when TrashedVolume.spec.purge is set to true.")
	fs.BoolVar(&f.pauseExpiry, "pause-expiry", false,
		"Pause automatic expiration reclamation while keeping protection, intake, restore, extend, and purge active.")
	fs.StringVar(&f.expiringSoonThresholdRaw, "expiring-soon-threshold", "24h",
		"Lead time before expiration to emit ExpiringSoon warnings and metrics (e.g. 24h, 2d; 0 disables).")
	fs.StringVar(&f.includeStorageClassesRaw, "include-storage-classes", "",
		"Comma-separated list of StorageClass names to protect (empty protects all unless excluded).")
	fs.StringVar(&f.excludeStorageClassesRaw, "exclude-storage-classes", "",
		"Comma-separated list of StorageClass names excluded from protection (takes precedence over include).")
	fs.StringVar(&f.excludeNamespacesRaw, "exclude-namespaces", "",
		"Comma-separated list of Namespace names excluded from protection.")
	fs.StringVar(&f.namespaceSelectorRaw, "namespace-selector", "",
		"Kubernetes label selector matching Namespaces eligible for protection "+
			"(e.g. voltrash.scclabs.dev/enabled=true).")
	fs.IntVar(&f.maxTrashedVolumesPerNS, "max-trashed-volumes-per-namespace", 0,
		"Maximum number of trashed volumes allowed per Namespace (0 disables the limit).")
	fs.StringVar(&f.maxTrashedBytesPerNSRaw, "max-trashed-bytes-per-namespace", "0",
		"Maximum total storage capacity of trashed volumes per Namespace as a Kubernetes Quantity "+
			"(e.g. 500Gi; 0 disables).")
	fs.StringVar(&f.quotaExceededPolicyRaw, "quota-exceeded-policy", trash.QuotaPolicySkip,
		"Action when a Namespace trash quota would be exceeded on intake: skip or evict-oldest.")
	fs.BoolVar(&f.enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	fs.StringVar(&f.leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace used for the leader election Lease (defaults to the in-cluster Pod namespace when empty).")
	fs.BoolVar(&f.secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. "+
			"Use --metrics-secure=false to use HTTP instead.")
	fs.BoolVar(&f.enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server.")
	fs.Float64Var(&f.kubeAPIQPS, "kube-api-qps", 50,
		"Maximum sustained QPS to the Kubernetes API server from the controller client.")
	fs.IntVar(&f.kubeAPIBurst, "kube-api-burst", 100,
		"Maximum burst for throttle to the Kubernetes API server from the controller client.")
	fs.IntVar(&f.maxConcurrentReconciles, "max-concurrent-reconciles", 8,
		"Maximum number of concurrent reconciles per controller.")
}

func validateFlags(f *managerFlags) (parsedConfig, error) {
	var cfg parsedConfig
	var err error

	cfg.defaultRetention, err = trash.ParseDuration(f.defaultRetentionRaw)
	if err != nil {
		return cfg, fmt.Errorf("invalid --default-retention %q: %w", f.defaultRetentionRaw, err)
	}
	// --max-retention must be strictly positive. The former "0 disables the
	// limit" sentinel silently turned the retention cap into a fail-open policy
	// (tenants could extend spec.extendUntil without bound), so it is rejected
	// with guidance instead of being accepted.
	cfg.maxRetention, err = trash.ParseDuration(f.maxRetentionRaw)
	if err != nil {
		return cfg, fmt.Errorf(
			"invalid --max-retention %q: %w; --max-retention must be a positive duration and 0 no "+
				"longer disables the limit (for effectively unbounded retention set an explicit "+
				"large value such as 87600h for 10 years)",
			f.maxRetentionRaw, err,
		)
	}
	cfg.expiringSoonThreshold, err = trash.ParseNonNegativeDuration(f.expiringSoonThresholdRaw)
	if err != nil {
		return cfg, fmt.Errorf("invalid --expiring-soon-threshold %q: %w", f.expiringSoonThresholdRaw, err)
	}
	if selRaw := strings.TrimSpace(f.namespaceSelectorRaw); selRaw != "" {
		cfg.namespaceSelector, err = labels.Parse(selRaw)
		if err != nil {
			return cfg, fmt.Errorf("invalid --namespace-selector %q: %w", f.namespaceSelectorRaw, err)
		}
	}
	if f.maxTrashedVolumesPerNS < 0 {
		return cfg, fmt.Errorf("invalid --max-trashed-volumes-per-namespace %d: must be non-negative",
			f.maxTrashedVolumesPerNS)
	}
	cfg.maxTrashedVolumesPerNS = f.maxTrashedVolumesPerNS

	cfg.maxTrashedBytesPerNS, err = trash.ParseMaxTrashedBytes(f.maxTrashedBytesPerNSRaw)
	if err != nil {
		return cfg, fmt.Errorf("invalid --max-trashed-bytes-per-namespace %q: %w",
			f.maxTrashedBytesPerNSRaw, err)
	}
	cfg.quotaExceededPolicy, err = trash.ParseQuotaExceededPolicy(f.quotaExceededPolicyRaw)
	if err != nil {
		return cfg, fmt.Errorf("invalid --quota-exceeded-policy %q: %w", f.quotaExceededPolicyRaw, err)
	}
	if math.IsNaN(f.kubeAPIQPS) || math.IsInf(f.kubeAPIQPS, 0) || f.kubeAPIQPS <= 0 || f.kubeAPIQPS > math.MaxFloat32 {
		return cfg, fmt.Errorf("invalid --kube-api-qps %v: must be positive and finite", f.kubeAPIQPS)
	}
	if f.kubeAPIBurst <= 0 {
		return cfg, fmt.Errorf("invalid --kube-api-burst %d: must be positive", f.kubeAPIBurst)
	}
	if f.maxConcurrentReconciles < 1 {
		return cfg, fmt.Errorf("invalid --max-concurrent-reconciles %d: must be at least 1",
			f.maxConcurrentReconciles)
	}
	if f.metricsCertPath != "" &&
		(strings.TrimSpace(f.metricsCertName) == "" || strings.TrimSpace(f.metricsCertKey) == "") {
		return cfg, fmt.Errorf(
			"invalid metrics TLS cert configuration: --metrics-cert-name and --metrics-cert-key " +
				"must be non-empty when --metrics-cert-path is set",
		)
	}

	cfg.leaderElectionNamespace = strings.TrimSpace(f.leaderElectionNamespace)
	if cfg.leaderElectionNamespace != "" {
		if errs := validation.IsDNS1123Label(cfg.leaderElectionNamespace); len(errs) > 0 {
			return cfg, fmt.Errorf("invalid --leader-election-namespace %q: %s",
				f.leaderElectionNamespace, strings.Join(errs, "; "))
		}
	}

	cfg.includeStorageClasses = trash.ParseCSVSet(f.includeStorageClassesRaw)
	cfg.excludeStorageClasses = trash.ParseCSVSet(f.excludeStorageClassesRaw)
	cfg.excludeNamespaces = trash.ParseCSVSet(f.excludeNamespacesRaw)
	return cfg, nil
}

type cacheSyncReadiness struct {
	waitForSync func(context.Context) bool
	synced      atomic.Bool
}

func (c *cacheSyncReadiness) Start(ctx context.Context) error {
	if c.waitForSync(ctx) {
		c.synced.Store(true)
	}
	<-ctx.Done()
	return nil
}

func (c *cacheSyncReadiness) NeedLeaderElection() bool {
	return false
}

func (c *cacheSyncReadiness) Check(_ *http.Request) error {
	if !c.synced.Load() {
		return errors.New("informer caches not synced yet")
	}
	return nil
}

var _ manager.LeaderElectionRunnable = (*cacheSyncReadiness)(nil)

func main() {
	var f managerFlags
	bindFlags(flag.CommandLine, &f)
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	cfg, err := validateFlags(&f)
	if err != nil {
		setupLog.Error(err, "Invalid manager flag configuration")
		os.Exit(1)
	}
	if cfg.defaultRetention > cfg.maxRetention {
		setupLog.Info("Raised effective max retention to match default retention",
			"maxRetention", cfg.maxRetention.String(),
			"defaultRetention", cfg.defaultRetention.String())
	}
	if f.pauseExpiry {
		setupLog.Info("Automatic expiration reclamation is paused by operator configuration")
	}

	tlsOpts := []func(*tls.Config){
		func(c *tls.Config) {
			c.MinVersion = tls.VersionTLS12
		},
	}
	// HTTP/2 is disabled unless asked for, to be safe from the HTTP/2 Stream
	// Cancellation and Rapid Reset CVEs. See:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	if !f.enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   f.metricsAddr,
		SecureServing: f.secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if f.metricsCertPath != "" {
		metricsServerOptions.CertDir = f.metricsCertPath
		metricsServerOptions.CertName = f.metricsCertName
		metricsServerOptions.KeyName = f.metricsCertKey
	}
	if f.secureMetrics {
		// Protects the metrics endpoint with authn/authz; see
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics/filters
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(f.kubeAPIQPS)
	restCfg.Burst = f.kubeAPIBurst

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme: scheme,
		Cache: controller.CacheOptions(
			controller.WithNamespaceSelector(cfg.namespaceSelector),
			controller.WithProtectionScope(cfg.includeStorageClasses, cfg.excludeStorageClasses, cfg.excludeNamespaces),
		),
		Metrics:                       metricsServerOptions,
		HealthProbeBindAddress:        f.probeAddr,
		LeaderElection:                f.enableLeaderElection,
		LeaderElectionID:              "voltrash.scclabs.dev",
		LeaderElectionNamespace:       cfg.leaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := (&controller.ProtectReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Recorder:                mgr.GetEventRecorder("voltrash.scclabs.dev/protect"),
		MaxConcurrentReconciles: f.maxConcurrentReconciles,
		IncludeStorageClasses:   cfg.includeStorageClasses,
		ExcludeStorageClasses:   cfg.excludeStorageClasses,
		ExcludeNamespaces:       cfg.excludeNamespaces,
		NamespaceSelector:       cfg.namespaceSelector,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "voltrash-protect")
		os.Exit(1)
	}
	if err := (&controller.TrashReconciler{
		Client:                        mgr.GetClient(),
		APIReader:                     mgr.GetAPIReader(),
		DefaultRetention:              cfg.defaultRetention,
		MaxRetention:                  cfg.maxRetention,
		AllowPurge:                    f.allowPurge,
		PauseExpiry:                   f.pauseExpiry,
		ExpiringSoonThreshold:         cfg.expiringSoonThreshold,
		ExpiryJitter:                  defaultExpiryJitter,
		MaxTrashedVolumesPerNamespace: cfg.maxTrashedVolumesPerNS,
		MaxTrashedBytesPerNamespace:   cfg.maxTrashedBytesPerNS,
		QuotaExceededPolicy:           cfg.quotaExceededPolicy,
		Recorder:                      mgr.GetEventRecorder("voltrash.scclabs.dev/trash"),
		MaxConcurrentReconciles:       f.maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "voltrash-trash")
		os.Exit(1)
	}

	collector := metrics.NewCollector(
		mgr.Elected(),
		metrics.WithExpiryPaused(f.pauseExpiry),
		metrics.WithExpiringSoonThreshold(cfg.expiringSoonThreshold),
	)
	if err := collector.SetupWithCache(context.Background(), mgr.GetCache()); err != nil {
		setupLog.Error(err, "Failed to set up metrics collector")
		os.Exit(1)
	}
	metrics.Register(ctrlmetrics.Registry, collector)

	readiness := &cacheSyncReadiness{
		waitForSync: mgr.GetCache().WaitForCacheSync,
	}
	if err := mgr.Add(readiness); err != nil {
		setupLog.Error(err, "Failed to add cache sync readiness runnable")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", readiness.Check); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
