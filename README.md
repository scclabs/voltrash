# voltrash

Kubernetes 存储卷回收站算子（API 组 `voltrash.scclabs.dev/v1alpha1`），零外部平台耦合、轻量化高性能设计。

`voltrash` 通过提前将回收策略为 `Delete` 的绑定持久卷（PV）托管为 `Retain` 实现原生删除保护。用户直接使用 `kubectl delete pvc`、`helm uninstall`、GitOps Prune 甚至 `kubectl delete ns` 时，底层 PV 自动保留并在原命名空间生成 `TrashedVolume`（简称 `vt`）供租户自助恢复；保留期到期后自动还原为 `Delete` 策略交由 CSI 驱动释放存储空间。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrashedVolume` | `vt` | Namespaced | 已删除 PVC 的回收站视图（只读快照字段 + 可检索标签 + `status` 状态反馈 + 恢复 / 延期 / 立即清空） |

核心机制：

- **零外部耦合、无侵入原生保护**：不依赖任何外部平台 CRD/ConfigMap，不拦截 PVC Finalizer，无需自定义 Pod Watch；支持按 StorageClass 白/黑名单、Namespace 黑名单、Namespace 标签选择器以及 PVC / Namespace / StorageClass 的 `voltrash.scclabs.dev/trash=skip` 标签精细控制保护范围。控制器宕机或卸载时不会阻塞删除，也不会误删数据。
- **大规模低内存架构**：通过服务端过滤 `trash=skip` PVC、元数据专用 Namespace/StorageClass Informer、作用域感知 PV 裁剪与标签/注解 Map 驻留、裁剪 `TrashedVolume` 缓存中的大体积 `restoreLabels`/`restoreAnnotations`、直接 Informer 索引与 O(1) 增量配额/指标采集器，单副本即可低开销支撑万级至十万级 PV 集群。
- **一次性视图与防越权**：每个回收站 PV 仅创建一次 `TrashedVolume` 并校验 `namespace-uid` 与视图 UID，防止命名空间删后重建或伪造视图越权恢复/清空；恢复时先创建目标 PVC 再直接绑定到新 PVC UID（消除空 UID 劫持窗口），在 CRD CEL 与控制器/CLI 侧双重阻止保留前缀元数据注入。
- **三级保留期、上限护栏与安全默认**：保留期按 `Namespace 注解 > StorageClass 注解 > --default-retention`（默认 `168h`）解析并受 `--max-retention`（默认 `720h`，须为正值，`0` 会被拒绝；如需近乎无上限请显式给出很大的值，如 `87600h`）上限约束；立即清空（`spec.purge=true`）默认拒绝，需显式 `--allow-purge=true` 开启，Namespace 可经 `voltrash.scclabs.dev/allow-purge="false"` 实时热切换收紧（注解只能收紧不能放宽）；同时提供单命名空间卷数与容量配额（`skip` / `evict-oldest`）以及维护窗口使用的 `--pause-expiry`。
- **实时可观测性与内置告警**：提供 `TrashedVolume.status`（`Ready` / `RetentionExtended` / `ExpiringSoon` / `ExpiryPaused` Conditions）、全生命周期 `events.k8s.io/v1` Events、O(1) 无锁 Prometheus 指标采集器（启动预初始化全部计数器时间线消除首次告警盲区），以及 Helm Chart 内置的 `ServiceMonitor`、`PrometheusRule`、`PodDisruptionBudget`、`NetworkPolicy` 与 `values.schema.json`。
- **零发现轻量 `kubectl-voltrash` CLI 插件**：直接基于标准 `client-go` REST 客户端实现（不依赖 `controller-runtime`），内置分页查询、服务端标签过滤、Watch 驱动等待、并发批量清空、终端控制符清理、无竞态硬删（`hard-delete`）及孤儿 PV 排查与安全恢复（`list --orphans` / `recover-orphan`）。

## 快速开始

安装 Chart（默认拉取最新已发布版本，如需锁定版本可追加 `--version <version>`，版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）：

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

构建并使用 `kubectl-voltrash` CLI 插件（也可从 GitHub Releases 下载预编译二进制并置于 `PATH`）：

```bash
# 从源码构建 CLI 插件
make build-cli

# 列出回收站卷（支持服务端过滤与分页）与排查孤儿卷（集群管理员）
kubectl voltrash list -A --storage-class standard
kubectl voltrash list --orphans

# 自助恢复、按相对时长延期、立即清空或无竞态硬删 PVC
kubectl voltrash restore <name> --as data-0-old --label app=demo --wait
kubectl voltrash extend <name> --by 7d --wait
kubectl voltrash purge <name> --wait
kubectl voltrash hard-delete <pvc-name>

# 集群管理员将孤儿 PV 安全恢复到目标命名空间
kubectl voltrash recover-orphan <pv-name> --to-namespace recovery-ns --claim-name data-0 --wait
```

也可以直接使用原生 `kubectl` 操作 `TrashedVolume`（完整命令见 [CRD、元数据与 CLI 契约](./docs/crd.md)）：

```bash
kubectl get vt -A
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'
kubectl annotate ns <ns> voltrash.scclabs.dev/retention=72h
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与工作原理](./docs/architecture.md) | Protect / Trash / Restore / Expire 流程、保护范围过滤、大规模性能优化、配额护栏、安全不变式与三级保留期解析 |
| [CRD、元数据与 CLI 契约](./docs/crd.md) | `TrashedVolume` 字段与 CEL 规则、元数据契约、Events、`kubectl-voltrash` CLI 完整用法与行为边界 |
| [部署、可观测性与卸载](./docs/deployment.md) | Helm 生产参数（PDB/NetworkPolicy/ServiceMonitor/PrometheusRule/TLS/Tuning）、Manager 参数、指标、RBAC 最小权限与卸载清理 |
| [开发、校验与发布](./docs/development.md) | 目录结构、开发规范、本地测试/压测/Lint/Helm 校验、PR CI 与发布工作流 |
