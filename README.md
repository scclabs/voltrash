# voltrash

Kubernetes 存储卷回收站算子（API 组 `voltrash.scclabs.dev/v1alpha1`）。

`voltrash` 通过提前将动态持久卷（PV）的回收策略托管为 `Retain` 实现原生删除保护。用户直接使用 `kubectl delete pvc`、`helm uninstall`、GitOps Prune 甚至 `kubectl delete ns` 时，底层 PV 自动保留并在原命名空间生成 `TrashedVolume`（简称 `vt`）供租户自助恢复；保留期到期后自动还原为 `Delete` 策略交由 CSI 驱动释放存储空间。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrashedVolume` | `vt` | Namespaced | 已删除 PVC 的回收站视图（只读快照字段 + 可检索标签 + `status` 状态反馈 + 恢复 / 延期 / 立即清空） |

核心机制：

- **无侵入原生保护与精细范围过滤**：无需拦截 PVC Finalizer，不依赖自定义 Pod Watch；支持按 StorageClass 白/黑名单（`--include-storage-classes` / `--exclude-storage-classes`）、Namespace 黑名单（`--exclude-namespaces`）、Namespace 标签选择器（`--namespace-selector`）以及 PVC / Namespace / StorageClass 的 `voltrash.scclabs.dev/trash=skip` 标签精细控制保护范围。控制器宕机或卸载时不会阻塞删除，也不会误删数据。
- **一次性视图与防越权**：每个回收站 PV 仅创建一次 `TrashedVolume` 并校验 `namespace-uid` 与视图 UID，防止命名空间删后重建或伪造视图越权恢复/清空；支持在恢复时通过 `spec.restoreLabels` / `spec.restoreAnnotations` 注入受控自定义元数据（拒绝保留前缀），并自动为 `TrashedVolume` 添加 `storageclass` / `claim` / `volume` 检索标签。
- **三级保留期、上限护栏与配额防护**：保留期按 `Namespace 注解 > StorageClass 注解 > --default-retention`（默认 `168h`）解析并受 `--max-retention`（默认 `720h`）上限约束（超限时自动截断并发送 `RetentionCapped` 事件）；支持 Namespace 级 `voltrash.scclabs.dev/allow-purge="false"` 收紧清空策略、单命名空间回收站卷数与容量配额（`skip` / `evict-oldest`），以及维护窗口使用的全局暂停到期开关（`--pause-expiry`）。
- **实时可观测性与告警**：提供 `TrashedVolume.status`（阶段、有效过期时间及 `Ready` / `RetentionExtended` / `ExpiringSoon` / `ExpiryPaused` Conditions）、全生命周期 `events.k8s.io/v1` Events、基于共享 Informer 增量维护的零漂移 Prometheus 指标（含临期、逾期与暂停到期状态），以及 Helm Chart 内置的 `ServiceMonitor`、`PrometheusRule`、`PodDisruptionBudget` 与 `NetworkPolicy`。
- **`kubectl-voltrash` CLI 插件**：提供面向租户与集群管理员的一站式命令行体验，支持倒计时列表、孤儿卷排查（`list --orphans`）、带元数据与等待的自助恢复、按相对时长延期（`extend --by 7d`）、无竞态硬删（`hard-delete`）及跨命名空间安全恢复孤儿 PV（`recover-orphan`）。

## 快速开始

安装 Chart（默认拉取最新已发布版本，如需锁定版本可追加 `--version <version>`，版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）：

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

使用 `kubectl` 直接操作 `TrashedVolume`：

```bash
# 查看当前命名空间回收站卷（含阶段与有效过期时间），支持按原 PVC / StorageClass 标签过滤
kubectl get vt
kubectl get vt -l voltrash.scclabs.dev/claim=data-0

# 原名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'

# 改名恢复并附加自定义标签/注解
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old","restoreLabels":{"app":"demo"},"restoreAnnotations":{"owner":"platform"}}}'

# 延长保留期（不超过 --max-retention 上限）
kubectl patch vt <name> --type=merge -p '{"spec":{"extendUntil":"2026-12-20T00:00:00Z"}}'

# 立即清空 / 提前销毁回收站卷（需全局 --allow-purge=true 且命名空间未禁用）
kubectl patch vt <name> --type=merge -p '{"spec":{"purge":true}}'

# 为指定 Namespace 或 StorageClass 自定义保留期（Namespace 优先于 StorageClass）
kubectl annotate ns <ns> voltrash.scclabs.dev/retention=72h
kubectl annotate sc <sc> voltrash.scclabs.dev/retention=7d

# 跳过回收站直接硬删 PVC（推荐优先使用 kubectl voltrash hard-delete <pvc> 消除竞态）
kubectl label pvc <name> voltrash.scclabs.dev/trash=skip
```

使用 `kubectl-voltrash` CLI 插件（编译后置于 `PATH` 即可通过 `kubectl voltrash` 调用）：

```bash
# 构建 CLI 插件
go build -o bin/kubectl-voltrash ./cmd/kubectl-voltrash

# 列出回收站卷（含剩余倒计时）与排查无视图孤儿卷（集群管理员）
kubectl voltrash list -A
kubectl voltrash list --orphans

# 自助恢复（支持改名、自定义标签/注解并等待 PVC 绑定）
kubectl voltrash restore <name> --as data-0-old --label app=demo --wait

# 按相对时长延期、清空或无竞态硬删 PVC
kubectl voltrash extend <name> --by 7d --wait
kubectl voltrash purge <name> --wait
kubectl voltrash hard-delete <pvc-name>

# 集群管理员将孤儿 PV 安全恢复到目标命名空间
kubectl voltrash recover-orphan <pv-name> --to-namespace recovery-ns --claim-name data-0 --wait
```

验证部署与控制器状态：

```bash
kubectl -n voltrash-system get deploy,pod
kubectl get crd trashedvolumes.voltrash.scclabs.dev
kubectl get vt -A
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与工作原理](./docs/architecture.md) | Protect / Trash / Restore / Expire 流程、保护范围过滤、配额护栏、安全不变式与三级保留期解析 |
| [CRD、元数据与 CLI 契约](./docs/crd.md) | `TrashedVolume` 字段说明、标签/注解契约、Events、`kubectl-voltrash` CLI 用法与行为边界 |
| [部署、可观测性与卸载](./docs/deployment.md) | Helm 生产参数（PDB/NetworkPolicy/PrometheusRule）、Manager 参数、指标、RBAC 最小权限与卸载清理 |
| [开发、校验与发布](./docs/development.md) | 目录结构、开发规范、本地测试/Lint/Helm 校验、PR CI 与发布工作流 |
