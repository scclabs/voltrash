# voltrash — 开发与 Agent 指南

`voltrash` 是 Kubernetes 存储卷回收站算子，通过提前将动态持久卷（PV）的回收策略托管为 `Retain`，在 PVC 或命名空间被删除后自动保留底层 PV 并生成 `TrashedVolume` 视图，支持自助恢复并在保留期到期后还原回收策略交由 CSI 释放空间。完整架构、CRD 契约、CLI、部署与发布指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 项目结构

```
api/v1alpha1/                  TrashedVolume CRD 类型（Spec/Status）与 CEL 校验定义
cmd/main.go                    Manager 入口（参数解析、最小 Scheme、指标采集器与双控制器注册）
cmd/kubectl-voltrash/          kubectl-voltrash CLI 插件入口
internal/trash/                标签/注解约定、TrashedVolume 命名、时长与过期解析及三级保留期查找
internal/metrics/              基于共享 Informer 增量维护的 Prometheus 业务指标采集器与操作计数器
internal/controller/           ProtectReconciler（PV 托管/范围过滤/跳过）与 TrashReconciler（配额/入站/临期/恢复/延期/清空/暂停/到期）
internal/cli/                  kubectl-voltrash 子命令实现与单元测试
config/                        Kustomize CRD、RBAC、Manager 部署与 NetworkPolicy 清单
charts/voltrash/               Helm Chart（含 crds/、指标 Service/ServiceMonitor/PrometheusRule、PDB、NetworkPolicy 与可选聚合租户角色）
.github/workflows/             ci.yml（PR/main CI 校验）与 release.yml（多架构镜像、OCI Chart 与 Release 发布）
```

## 核心开发规则

- **PV 托管、保护范围与安全回收不变式**：控制器从不删除 `PersistentVolume` 对象，也不调用任何存储接口；仅托管命中保护范围（`--include-storage-classes`、`--exclude-storage-classes`、`--exclude-namespaces`、`--namespace-selector` 且 PVC/Namespace/StorageClass 未标注 `voltrash.scclabs.dev/trash=skip`）且原回收策略为 `Delete` 的动态 PV。`StorageClass` 使用元数据专用 Informer 与 `IndexPVByStorageClass` 字段索引。单命名空间回收站配额（`--max-trashed-volumes-per-namespace`、`--max-trashed-bytes-per-namespace`、`--quota-exceeded-policy=skip|evict-oldest` 及 Namespace 配额注解）在入站时通过 `IndexPVByTrashedNamespace` O(1) 评估，`evict-oldest` 绝不驱逐恢复中的 PV。到期、配额清理或立即清空（`spec.purge=true`）时携带乐观并发（ResourceVersion）将 `Released` PV 的回收策略还原为原策略（`Delete`），由原生 PV 控制器与 CSI 完成销毁；删除 `TrashedVolume` 或改名恢复产生的旧未绑定 PVC 时必须携带 UID 与 ResourceVersion 前置条件；开启 `--pause-expiry=true` 时仅跳过自动到期回收并标记 `ExpiryPaused=True`。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，PVC 在无未结束 Pod 挂载后才会真正消失并使底层 PV 进入 `Released`，无需额外 Pod Watch 或准入策略。
- **一次性视图、单向动作与元数据安全**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume`（附带标准化检索标签 `voltrash.scclabs.dev/storageclass`、`claim`、`volume`，控制器缓存中仍裁剪标签）并在 PV 上记录 `trashed-volume` 与 `trashed-volume-uid` 注解，防止命名空间删后重建或伪造视图越权恢复/清空；`TrashedVolume.spec.restore` 与 `spec.purge` 均单向不可回退且互斥（CEL 校验），恢复中的卷不按到期清理，恢复完成后 PV 保持 `Retain` 托管状态；`spec.restoreLabels` / `spec.restoreAnnotations` 在 CEL 与控制器侧双重禁止保留前缀且 `voltrash.scclabs.dev/restored-from` 恒由控制器覆写；Namespace `voltrash.scclabs.dev/allow-purge` 仅能收紧全局 `--allow-purge=true` 且非法值按 fail-closed 拒绝（`InvalidAllowPurge`）；`spec.extendUntil` 只能单调延后过期时间且受 `max(--max-retention, --default-retention)` 上限约束。
- **三级保留期解析与临期观测**：入站保留期按 `Namespace (voltrash.scclabs.dev/retention)` > `StorageClass (voltrash.scclabs.dev/retention)` > `--default-retention`（默认 `168h`）解析（支持 Go duration 及天单位如 `72h`、`7d`、`1d12h`）；非法值记录日志并发出 `InvalidRetention` Warning Event 后回退下一级；超出 `--max-retention` 有效上限时截断并发出 `RetentionCapped` Warning Event；`--expiring-soon-threshold`（默认 `24h`）控制 `ExpiringSoon` Condition/Event 与 `voltrash_expiring_soon_volumes` 指标。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 常用校验命令

```bash
make test                                              # 运行单元测试与 envtest 集成测试
make lint                                              # 运行 golangci-lint
make helm-lint                                         # 校验 Helm Chart
make helm-template                                     # 渲染 Helm Chart 默认模板
make build                                             # 构建 bin/manager
go build -o bin/kubectl-voltrash ./cmd/kubectl-voltrash # 构建 kubectl-voltrash CLI 插件
make run                                               # 基于当前 kubeconfig 上下文在本地运行
```

## CI 与发布工作流

- 对 `main` 分支的 `push` 与 `pull_request` 将触发 `.github/workflows/ci.yml` 运行测试、构建（Manager + CLI）、`golangci-lint` 与 Helm 模板校验。
- 推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml` 构建多架构镜像 `ghcr.io/scclabs/voltrash:<version>`、推送 OCI Helm Chart `oci://ghcr.io/scclabs/charts/voltrash:<version>` 并自动创建对应的 GitHub Release。
