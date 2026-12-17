# voltrash — 开发与 Agent 指南

`voltrash` 是零外部耦合的 Kubernetes 存储卷回收站算子，通过提前将回收策略为 `Delete` 的绑定持久卷（PV）托管为 `Retain`，在 PVC 或命名空间被删除后自动保留底层 PV 并生成 `TrashedVolume` 视图，支持自助恢复并在保留期到期后还原回收策略交由 CSI 释放空间。完整架构、CRD 契约、CLI、部署与发布指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 项目结构

```text
api/v1alpha1/                  TrashedVolume CRD 类型（Spec/Status）与 CEL 校验定义
cmd/main.go                    Manager 入口（参数解析、TLS/就绪探针、显式指标注册与双控制器注册）
cmd/kubectl-voltrash/          kubectl-voltrash CLI 插件入口
internal/trash/                纯标准库/k8s-api 契约包（无 controller-runtime 依赖）：标签/注解、零分配 RFC3339 解析、元数据通配校验、统一孤儿判定与三级保留期解析
internal/metrics/              无 init 副作用的 O(1) 增量/无锁 Prometheus 指标采集器、时间桶索引与预初始化操作计数器
internal/controller/           ProtectReconciler、TrashReconciler、作用域裁剪缓存与 Map 驻留、直接 Informer 索引、零反射 JSON Merge Patch 与纯 Go testing/envtest/bench 测试
internal/cli/                  零发现 client-go REST 客户端（无 controller-runtime 依赖）、pflag/Watch/分页/并发子命令实现与单元测试/基准测试
config/                        Kustomize CRD、最小权限 RBAC、Manager 部署与 NetworkPolicy 清单
charts/voltrash/               Helm Chart（含 crds/、values.schema.json、安全守卫、Service/ServiceMonitor/PrometheusRule、PDB、NetworkPolicy 与聚合租户角色）
.github/workflows/             ci.yml（生成物/RBAC 一致性、-race 测试、解耦校验、Lint、Helm 矩阵）与 release.yml（校验门禁、Docker Buildx 多架构镜像、CLI 多平台归档、OCI Chart 与 Release）
```

## 核心开发规则

- **PV 托管、保护范围与安全回收不变式**：控制器从不删除 `PersistentVolume` 对象，也不调用任何存储接口；仅托管命中保护范围（`--include-storage-classes`、`--exclude-storage-classes`、`--exclude-namespaces`、`--namespace-selector` 且 PVC/Namespace/StorageClass 未标注 `voltrash.scclabs.dev/trash=skip`）且原回收策略为 `Delete` 的 `Bound` PV（原生 `Retain` PV 保持不动）。`StorageClass` 与 `Namespace` 使用元数据专用 Informer；`ProtectReconciler` 通过 `pvc.Spec.VolumeName` + `ClaimRef` UID O(1) 关联 `trash=skip` PVC（无需 `IndexPVByClaim`），并在 `SharedIndexInformer` 上直接注册 `IndexPVByClaimNamespace`、`IndexPVByStorageClass`、`IndexPVByTrashedNamespace` 避免 `controller-runtime` 内部索引键耦合与拷贝。单命名空间配额在入站时通过分片锁与 O(1) 增量 `namespaceQuotaTracker` 评估，`evict-oldest` 仅对少量候选做惰性 Top-K 筛选且绝不驱逐恢复中的 PV。到期、配额清理或立即清空（`spec.purge=true`）时使用零反射 RFC 7396 JSON Merge Patch 携带 `resourceVersion` 乐观锁还原原策略；删除 `TrashedVolume` 或旧未绑定 PVC 时必须携带 UID 与 ResourceVersion 前置条件；开启 `--pause-expiry=true` 时仅跳过自动到期回收并标记 `ExpiryPaused=True`。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，PVC 在无未结束 Pod 挂载后才会真正消失并使底层 PV 进入 `Released`，无需额外 Pod Watch 或准入策略。
- **一次性视图、单向动作与元数据安全**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume`（附带标准化检索标签 `voltrash.scclabs.dev/storageclass`、`claim`、`volume`；控制器缓存裁剪标签、`restoreLabels` 与 `restoreAnnotations` 防止大元数据 OOM DoS，恢复创建 PVC 时经 `APIReader` 读取实时元数据）并在 PV 上记录 `trashed-volume` 与 `trashed-volume-uid` 注解；`isAuthenticView` 通过 `APIReader` 校验全部不可变规格、`Finalizers` 与时间戳偏差，`byTrashedVolume` 丢弃跨命名空间伪造视图。恢复时**先创建目标 PVC 再直接将 PV `claimRef` 对齐至新 PVC 的 `UID`**（彻底消除空 UID 劫持窗口），恢复完成后 PV 保持 `Retain` 托管。`spec.restore` 与 `spec.purge` 单向互斥（CEL 校验）；`spec.restoreLabels` / `spec.restoreAnnotations` 在 CRD CEL（15 个系统保留前缀）与 Go 侧（`trash.IsReservedMetadataKey` 全通配拒绝 `*.voltrash.scclabs.dev/`、`*.k8s.io/`、`*.kubernetes.io/` 且白名单放行 `app.kubernetes.io/`）双重校验，`voltrash.scclabs.dev/restored-from` 恒由控制器覆写。Namespace `voltrash.scclabs.dev/allow-purge` 通过元数据 Watch 实时生效、仅能收紧（全局 `--allow-purge` 默认拒绝，需显式开启）且非法值 fail-closed（`InvalidAllowPurge`）；`spec.extendUntil` 单调延后过期时间、在 `PurgeDisabled` 阶段仍可生效并受 `max(--max-retention, --default-retention)` 上限约束。
- **统一孤儿判定与解耦边界**：`internal/trash` 与 `internal/cli` 不得引入 `sigs.k8s.io/controller-runtime`；孤儿分类统一经 `trash.ClassifyOrphan` 输出 `NamespaceMissing` / `NamespaceRecreated` / `ViewAbandoned` / `ViewMissing` / `ViewMismatch`；控制器 RBAC 最小权限仅授予 `trashedvolumes/status` 的 `get;patch` 及 `leases` 命名空间级 `resourceNames: ["voltrash.scclabs.dev"]`。
- **三级保留期解析与临期观测**：入站保留期按 `Namespace (voltrash.scclabs.dev/retention)` > `StorageClass (voltrash.scclabs.dev/retention)` > `--default-retention`（默认 `168h`）解析（支持 Go duration 及天单位如 `72h`、`7d`、`1d12h`）；非法值记录日志并发出 `InvalidRetention` Warning Event 后回退下一级；超出 `--max-retention` 有效上限时截断并发出 `RetentionCapped` Warning Event；`--expiring-soon-threshold`（默认 `24h`）控制 `ExpiringSoon` Condition/Event 与 `voltrash_expiring_soon_volumes` 指标；`metrics.Register` 在启动时预初始化所有 19 组 `voltrash_operations_total` 标签组合。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 常用校验命令

```bash
make verify-generated   # 生成 CRD/RBAC/DeepCopy、校验 Helm/Kustomize RBAC 一致性并检查工作区无漂移
make test               # 使用 -race 运行全部单元测试与 envtest 集成测试
make lint-config        # 校验 .golangci.yml 配置
make lint               # 运行 golangci-lint
make helm-lint          # 校验 Helm Chart 及 values.schema.json
make helm-template      # 渲染 Helm Chart 默认模板
make build              # 构建 bin/manager（-trimpath -ldflags="-s -w"）
make build-cli          # 构建 bin/kubectl-voltrash CLI 插件
make run                # 基于当前 kubeconfig 上下文在本地运行
```

## CI 与发布工作流

- 对 `main` 分支的 `push` 与 `pull_request` 将触发 `.github/workflows/ci.yml`，运行生成物/RBAC 一致性校验、`-race` 测试、CLI 解耦校验、Manager+CLI 构建、`golangci-lint`（含配置校验）以及 Helm 生产参数与负向安全守卫矩阵校验。
- 推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml`：先通过 `verify` 全量校验门禁，随后通过 Docker Buildx 构建并推送多架构镜像 `ghcr.io/scclabs/voltrash:<version>`、构建多平台 `kubectl-voltrash` 归档与 `checksums.txt`、推送 OCI Helm Chart `oci://ghcr.io/scclabs/charts/voltrash:<version>` 并创建附带 CLI 二进制的 GitHub Release。
