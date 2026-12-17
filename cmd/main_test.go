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

package main

import (
	"flag"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/scclabs/voltrash/internal/trash"
)

func defaultTestFlags() managerFlags {
	return managerFlags{
		defaultRetentionRaw:      "168h",
		maxRetentionRaw:          "720h",
		metricsCertName:          "tls.crt",
		metricsCertKey:           "tls.key",
		allowPurge:               false,
		pauseExpiry:              false,
		expiringSoonThresholdRaw: "24h",
		maxTrashedVolumesPerNS:   0,
		maxTrashedBytesPerNSRaw:  "0",
		quotaExceededPolicyRaw:   trash.QuotaPolicySkip,
		kubeAPIQPS:               50,
		kubeAPIBurst:             100,
		maxConcurrentReconciles:  8,
	}
}

func TestValidateFlagsValidConfiguration(t *testing.T) {
	f := defaultTestFlags()
	f.includeStorageClassesRaw = "fast, standard"
	f.excludeStorageClassesRaw = "local-scratch"
	f.excludeNamespacesRaw = "kube-system, monitoring"
	f.namespaceSelectorRaw = "voltrash.scclabs.dev/enabled=true"
	f.maxTrashedVolumesPerNS = 20
	f.maxTrashedBytesPerNSRaw = "500Gi"
	f.quotaExceededPolicyRaw = trash.QuotaPolicyEvictOldest
	f.expiringSoonThresholdRaw = "1d12h"
	f.leaderElectionNamespace = "voltrash-system"

	cfg, err := validateFlags(&f)
	if err != nil {
		t.Fatalf("validateFlags() unexpected error: %v", err)
	}
	if cfg.defaultRetention != 168*time.Hour || cfg.maxRetention != 720*time.Hour {
		t.Fatalf("unexpected retentions: default=%v max=%v", cfg.defaultRetention, cfg.maxRetention)
	}
	if cfg.expiringSoonThreshold != 36*time.Hour {
		t.Fatalf("expiringSoonThreshold = %v, want 36h", cfg.expiringSoonThreshold)
	}
	if len(cfg.includeStorageClasses) != 2 || len(cfg.excludeStorageClasses) != 1 || len(cfg.excludeNamespaces) != 2 {
		t.Fatalf("unexpected CSV sets: inc=%v exc=%v ns=%v",
			cfg.includeStorageClasses, cfg.excludeStorageClasses, cfg.excludeNamespaces)
	}
	if cfg.namespaceSelector == nil || cfg.namespaceSelector.Empty() {
		t.Fatal("expected non-empty namespaceSelector")
	}
	if cfg.maxTrashedVolumesPerNS != 20 || cfg.maxTrashedBytesPerNS != 500*1024*1024*1024 {
		t.Fatalf("unexpected quotas: vols=%d bytes=%d", cfg.maxTrashedVolumesPerNS, cfg.maxTrashedBytesPerNS)
	}
	if cfg.quotaExceededPolicy != trash.QuotaPolicyEvictOldest {
		t.Fatalf("quotaExceededPolicy = %q, want %q", cfg.quotaExceededPolicy, trash.QuotaPolicyEvictOldest)
	}
	if cfg.leaderElectionNamespace != "voltrash-system" {
		t.Fatalf("leaderElectionNamespace = %q, want voltrash-system", cfg.leaderElectionNamespace)
	}
}

func TestValidateFlagsRejectsInvalidInputs(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*managerFlags)
	}{
		{"invalid default-retention", func(f *managerFlags) { f.defaultRetentionRaw = "0h" }},
		{"negative max-retention", func(f *managerFlags) { f.maxRetentionRaw = "-1h" }},
		{"zero max-retention no longer disables the cap", func(f *managerFlags) { f.maxRetentionRaw = "0" }},
		{"zero-hour max-retention no longer disables the cap", func(f *managerFlags) { f.maxRetentionRaw = "0h" }},
		{"invalid expiring-soon-threshold", func(f *managerFlags) { f.expiringSoonThresholdRaw = "-5m" }},
		{"invalid namespace-selector", func(f *managerFlags) { f.namespaceSelectorRaw = "a=b=c" }},
		{"negative max-trashed-volumes", func(f *managerFlags) { f.maxTrashedVolumesPerNS = -1 }},
		{"invalid max-trashed-bytes", func(f *managerFlags) { f.maxTrashedBytesPerNSRaw = "-10Gi" }},
		{"fractional max-trashed-bytes", func(f *managerFlags) { f.maxTrashedBytesPerNSRaw = "500m" }},
		{"invalid quota-exceeded-policy", func(f *managerFlags) { f.quotaExceededPolicyRaw = "reject" }},
		{"invalid kube-api-qps", func(f *managerFlags) { f.kubeAPIQPS = 0 }},
		{"overflow float32 kube-api-qps", func(f *managerFlags) { f.kubeAPIQPS = math.MaxFloat64 }},
		{"invalid kube-api-burst", func(f *managerFlags) { f.kubeAPIBurst = 0 }},
		{"invalid max-concurrent-reconciles", func(f *managerFlags) { f.maxConcurrentReconciles = 0 }},
		{"empty metrics-cert-name when path set", func(f *managerFlags) { f.metricsCertPath = "/certs"; f.metricsCertName = "" }},
		{"empty metrics-cert-key when path set", func(f *managerFlags) { f.metricsCertPath = "/certs"; f.metricsCertKey = "" }},
		{"invalid leader-election-namespace", func(f *managerFlags) { f.leaderElectionNamespace = "Bad_NS" }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := defaultTestFlags()
			tt.mutate(&f)
			if _, err := validateFlags(&f); err == nil {
				t.Fatalf("expected error for %s, got nil", tt.name)
			}
		})
	}
}

// TestAllowPurgeFlagDefaultsToDeny pins the security invariant that immediate
// purge is deny-by-default: the registered --allow-purge flag must default to
// false, its help must state the denial explicitly, and only an explicit
// --allow-purge=true may enable it. A regression here silently re-opens
// irreversible reclamation, so it is asserted at the flag-registration source.
func TestAllowPurgeFlagDefaultsToDeny(t *testing.T) {
	newBound := func(t *testing.T) (*flag.FlagSet, *managerFlags) {
		t.Helper()
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		f := &managerFlags{}
		bindFlags(fs, f)
		return fs, f
	}

	t.Run("registered default is false with deny-by-default help", func(t *testing.T) {
		fs, f := newBound(t)
		fl := fs.Lookup("allow-purge")
		if fl == nil {
			t.Fatal("allow-purge flag not registered")
		}
		if fl.DefValue != "false" {
			t.Fatalf("allow-purge default = %q, want %q", fl.DefValue, "false")
		}
		if f.allowPurge {
			t.Fatal("allowPurge defaulted to true, want false")
		}
		if !strings.Contains(strings.ToLower(fl.Usage), "default") {
			t.Fatalf("allow-purge help does not document the deny-by-default stance: %q", fl.Usage)
		}
	})

	t.Run("no flag stays deny", func(t *testing.T) {
		fs, f := newBound(t)
		if err := fs.Parse(nil); err != nil {
			t.Fatalf("Parse() error: %v", err)
		}
		if f.allowPurge {
			t.Fatal("allowPurge = true without --allow-purge, want false")
		}
	})

	t.Run("explicit false stays deny", func(t *testing.T) {
		fs, f := newBound(t)
		if err := fs.Parse([]string{"--allow-purge=false"}); err != nil {
			t.Fatalf("Parse() error: %v", err)
		}
		if f.allowPurge {
			t.Fatal("allowPurge = true with --allow-purge=false, want false")
		}
	})

	t.Run("explicit true opts in", func(t *testing.T) {
		fs, f := newBound(t)
		if err := fs.Parse([]string{"--allow-purge=true"}); err != nil {
			t.Fatalf("Parse() error: %v", err)
		}
		if !f.allowPurge {
			t.Fatal("allowPurge = false with --allow-purge=true, want true")
		}
	})
}

// TestValidateFlagsMaxRetentionZeroGuidance asserts that passing 0 for
// --max-retention (the former "no limit" sentinel) is rejected with an
// actionable message pointing to an explicit large value instead.
func TestValidateFlagsMaxRetentionZeroGuidance(t *testing.T) {
	for _, raw := range []string{"0", "0s", "0m", "0h", "0d"} {
		t.Run(raw, func(t *testing.T) {
			f := defaultTestFlags()
			f.maxRetentionRaw = raw
			_, err := validateFlags(&f)
			if err == nil {
				t.Fatalf("validateFlags(max-retention=%q) = nil error, want rejection", raw)
			}
			msg := err.Error()
			for _, want := range []string{"--max-retention", "positive", "87600h"} {
				if !strings.Contains(msg, want) {
					t.Fatalf("error %q should mention %q", msg, want)
				}
			}
		})
	}
}
