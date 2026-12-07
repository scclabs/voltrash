# voltrash

Kubernetes 存储卷回收站算子（API 组 `voltrash.scclabs.dev/v1alpha1`）。

`voltrash` 通过提前将动态持久卷（PV）的回收策略托管为 `Retain` 实现原生删除保护。用户直接使用 `kubectl delete pvc`、`helm uninstall`、GitOps Prune 甚至 `kubectl delete ns` 时，底层 PV 自动保留并在原命名空间生成 `TrashedVolume`（简称 `vt`）供租户自助恢复；保留期到期后自动还原为 `Delete` 策略交由 CSI 驱动释放存储空间。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrashedVolume` | `vt` | Namespaced | 已删除 PVC 的回收站视图（只读快照字段 + `status` 状态反馈 + 恢复 / 延期 / 立即清空） |

核心机制：

- **无侵入原生保护**：无需拦截 PVC Finalizer，不依赖自定义 Pod Watch；控制器宕机或卸载时不会阻塞删除，也不会误删数据。
- **一次性视图与防越权**：每个回收站 PV 仅创建一次 `TrashedVolume` 并校验 `namespace-uid` 与视图 UID，防止命名空间删后重建或伪造视图越权恢复/清空。
- **两级保留期与延期上限**：入站时优先读取所属 Namespace 的 `voltrash.scclabs.dev/retention` 注解（支持如 `72h`、`7d`、`1d12h`；非法值将触发 `InvalidRetention` Warning Event 并回退默认值），否则回退 `--default-retention`（默认 `168h`）；租户可通过 `spec.extendUntil` 在 `--max-retention`（默认 `720h`）范围内单调延长过期时间，或通过 `spec.purge=true` 提前清空回收站。
- **实时可观测性**：提供 `TrashedVolume.status`（阶段、有效过期时间与 Conditions）、全生命周期 `events.k8s.io/v1` Events，以及基于共享 Informer 增量维护的零漂移 Prometheus 业务指标与可选 `ServiceMonitor`。

## 快速开始

安装 Chart（默认拉取最新已发布版本，如需锁定版本可追加 `--version <version>`，版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）：

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

查看与恢复回收站卷：

```bash
# 查看当前命名空间回收站卷（含阶段与有效过期时间）
kubectl get vt

# 原名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'

# 原名已被占用时改名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old"}}'

# 延长保留期（不超过 --max-retention 上限）
kubectl patch vt <name> --type=merge -p '{"spec":{"extendUntil":"2026-12-20T00:00:00Z"}}'

# 立即清空 / 提前销毁回收站卷（需 --allow-purge=true）
kubectl patch vt <name> --type=merge -p '{"spec":{"purge":true}}'

# 为指定 Namespace 自定义保留期（覆盖全局默认值）
kubectl annotate ns <ns> voltrash.scclabs.dev/retention=72h

# 跳过回收站直接硬删 PVC（待 PV 回收策略还原为 Delete 后再删）
kubectl label pvc <name> voltrash.scclabs.dev/trash=skip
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
| [架构与工作原理](./docs/architecture.md) | Protect / Trash / Restore / Expire 四阶段流程、安全不变式与保留期解析顺序 |
| [CRD 与元数据契约](./docs/crd.md) | `TrashedVolume` 字段说明、常用操作、PV/PVC/NS 标签与注解约定、行为边界 |
| [部署、权限与卸载](./docs/deployment.md) | Helm 参数、Manager 参数、RBAC 最小权限与彻底卸载清理命令 |
| [开发、校验与发布](./docs/development.md) | 目录结构、开发规范、本地测试/Lint/Helm 校验与发布工作流 |
