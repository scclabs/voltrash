# Changelog

All notable changes to `voltrash` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.6.2] - 2026-12-16

### Added

- **Automated Two-Layer E2E Test Suite (`test/e2e`, `//go:build e2e`)** ([#18](https://github.com/scclabs/voltrash/pull/18)):
  - Live-cluster full-stack E2E (`test/e2e/cluster_e2e_test.go`) covering real CSI data write/read persistence across trash/restore/rename-restore, native `kubernetes.io/pvc-protection` Pod occupancy, 3-level retention & StorageClass/PVC/Namespace opt-out, `kubectl-voltrash` commands, CRD CEL invalid input matrix, forgery/orphan (`ViewMissing`, `ViewMismatch`, `NamespaceMissing`, `NamespaceRecreated`) recovery, `recover-orphan --force`, concurrency stress, and cluster health/metrics/hygiene assertions.
  - Real-binary process fault-injection E2E (`test/e2e/process_e2e_test.go`, `test/e2e/helpers_test.go`) running compiled `manager` and `kubectl-voltrash` binaries behind an HTTP fault-injection proxy covering `SIGKILL`/`SIGTERM` crash recovery & Lease release, API outage + forced Watch disconnect, transient `409`/`500` retries, CLI Watch reconnect & `recover-orphan` PVC rollback on conflict, dual-instance Leader Election failover + TLS 1.2 metrics auth rejection, short-retention automatic expiry & `ExpiringSoon`, `--pause-expiry=true` + crash-safe `purging=true` recovery, `--quota-exceeded-policy=evict-oldest` concurrency storms, and protection scope / `--allow-purge=false` matrices.
  - Added `make test-e2e-process`, `make test-e2e-cluster`, and `make test-e2e` targets and updated `docs/development.md`.
- **Out-of-Cluster Leader Election Flag** ([#18](https://github.com/scclabs/voltrash/pull/18)):
  - Added optional `--leader-election-namespace` flag to `cmd/main.go` (DNS-1123 validated when set; defaults to in-cluster Pod namespace auto-detection when empty).

### Fixed

- **Controllers, Informers & Concurrency** ([#17](https://github.com/scclabs/voltrash/pull/17)):
  - Fixed cross-informer race when `Namespace` and `PVC` are applied simultaneously (`ProtectReconciler` now watches `Namespace` creation/metadata and verifies live API state before skipping protection).
  - Hardened `pendingSkipVerify` retry handling on transient `409 Conflict` / API errors during PVC `trash=skip` state transitions.
  - Eliminated quota tracker double-counting and race windows under concurrent PV release/eviction bursts (`namespaceQuotaTracker` + sharded namespace locks).
  - Preserved crash-safe explicit purge resumption via `voltrash.scclabs.dev/purging=true` even when `--pause-expiry=true`.
  - Fixed duplicate structured JSON log keys across `ProtectReconciler` and `TrashReconciler` (no longer colliding with `controller-runtime`'s automatic `name`/`namespace` logger keys).
- **CRD CEL & Validation Parity** ([#17](https://github.com/scclabs/voltrash/pull/17)):
  - Fixed `spec.extendUntil > spec.expireAt` CEL rule to compare `timestamp(...)` instants instead of raw strings so non-UTC RFC3339 timezone offsets evaluate accurately.
  - Aligned Go `ValidateRestoreAnnotations` UTF-8 rune count (`<= 1024`) with CRD CEL `size(self[k]) <= 1024`.
- **Metrics & Orphan Classification Parity** ([#17](https://github.com/scclabs/voltrash/pull/17)):
  - Aligned Prometheus collector orphan classification strictly with `trash.ClassifyOrphan` across PV, Namespace, and TrashedVolume informer updates.
- **CLI (`kubectl-voltrash`)** ([#17](https://github.com/scclabs/voltrash/pull/17)):
  - Added client-side fallback filtering in `list --claim` for PVC names exceeding the 63-character Kubernetes label value limit.
  - Hardened `hard-delete` against unbound `Pending` PVCs referencing another claim's `volumeName`.
  - Improved `recover-orphan` optimistic-lock rollback and `--force` cleanup of superseded `TrashedVolume` objects.
- **Helm Chart, Schema & Workflows** ([#17](https://github.com/scclabs/voltrash/pull/17)):
  - Tightened `PodDisruptionBudget` safety guardrails (blocking zero-disruption budgets such as `minAvailable == replicas`, `minAvailable: 100%`, `maxUnavailable: 0`, `maxUnavailable: 0%`), aligned `PrometheusRule` alerts and `values.schema.json`, and updated CI/Release workflow checks.

## [v0.6.1] - 2026-12-11

### Fixed

- Allowed top-level `enabled` boolean in `charts/voltrash/values.schema.json` for umbrella Helm chart conditions ([#16](https://github.com/scclabs/voltrash/pull/16)).

## [v0.6.0] - 2026-12-07

### Added

- Standalone `kubectl-voltrash` CLI plugin (`list`, `restore`, `extend`, `purge`, `hard-delete`, `recover-orphan`, `version`) with zero `controller-runtime` dependency ([#14](https://github.com/scclabs/voltrash/pull/14), [#15](https://github.com/scclabs/voltrash/pull/15)).
- Protection scope filters (`--include-storage-classes`, `--exclude-storage-classes`, `--exclude-namespaces`, `--namespace-selector`), per-namespace volume/byte quotas (`skip` / `evict-oldest`), `--pause-expiry`, `--expiring-soon-threshold`, `spec.restoreLabels`/`spec.restoreAnnotations`, and production Helm templates (PDB, NetworkPolicy, ServiceMonitor, PrometheusRule, aggregated tenant ClusterRoles) ([#14](https://github.com/scclabs/voltrash/pull/14)).
- Immediate `purge`, `extendUntil` retention extension, `TrashedVolume` status/conditions/events, and O(1) incremental Prometheus metrics ([#12](https://github.com/scclabs/voltrash/pull/12), [#15](https://github.com/scclabs/voltrash/pull/15)).

### Changed

- Decoupled `voltrash` from external CRDs/ConfigMaps and removed legacy `0.4.x` PVC migration code ([#9](https://github.com/scclabs/voltrash/pull/9), [#10](https://github.com/scclabs/voltrash/pull/10)).
- Scope-pruned informer caches, direct `SharedIndexInformer` indexes, zero-reflection JSON Merge Patch, and tightened RBAC ([#11](https://github.com/scclabs/voltrash/pull/11), [#15](https://github.com/scclabs/voltrash/pull/15)).

## [v0.5.2] - 2026-12-06

- Audited docs, hardened security invariants, and optimized scale/performance ([#8](https://github.com/scclabs/voltrash/pull/8)).

## [v0.5.1] - 2026-12-05

- Split documentation into `docs/` and cleaned historical docs.

## [v0.5.0] - 2026-12-05

- Native Kubernetes volume recycle bin based on PV `Retain` management and `TrashedVolume` CRD.
