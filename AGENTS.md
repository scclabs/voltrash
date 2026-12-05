# voltrash — 开发与 Agent 指南

`voltrash` 是 Kubernetes 存储卷回收站算子，通过提前将动态持久卷（PV）的回收策略托管为 `Retain`，在 PVC 或命名空间被删除后自动保留底层 PV 并生成 `TrashedVolume` 视图，支持自助恢复并在保留期到期后还原回收策略交由 CSI 释放空间。完整架构、CRD 契约、部署与发布指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 项目结构

```
api/v1alpha1/                  TrashedVolume CRD 类型与 CEL 校验定义
cmd/                           Manager 入口（参数解析、Scheme 与双控制器注册）
internal/config/               平台 ConfigMap（workspace-platform）配置加载器
internal/trash/                标签/注解约定、TrashedVolume 命名、过期解析与保留期查找
internal/controller/           ProtectReconciler（PV 托管/跳过/旧标迁移）与 TrashReconciler（入站/恢复/到期）
config/                        Kustomize CRD、RBAC、Manager 部署清单
charts/voltrash/               Helm Chart（含 crds/、聚合租户角色，--platform-namespace 默认随 .Release.Namespace）
```

## 核心开发规则

- **PV 托管与安全回收不变式**：控制器从不删除 `PersistentVolume` 对象，也不调用任何存储接口；仅托管原回收策略为 `Delete` 的动态 PV。到期清理时携带乐观并发（ResourceVersion）将 `Released` PV 的回收策略还原为原策略（`Delete`），由原生 PV 控制器与 CSI 完成销毁；删除 `TrashedVolume` 或旧版 `trash=true` PVC 时必须携带 UID 与 ResourceVersion 前置条件。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，PVC 在无未结束 Pod 挂载后才会真正消失并使底层 PV 进入 `Released`，无需额外 Pod Watch 或准入策略。
- **一次性视图与单向恢复**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume` 并在 PV 上记录 `trashed-volume` 注解，防止命名空间删后重建导致越权恢复；`TrashedVolume.spec.restore` 一经设为 `true` 不可回退，恢复中的卷不按到期清理，恢复完成后 PV 保持 `Retain` 托管状态。
- **保留期解析顺序**：优先读取 `claimRef.Namespace` 关联 Workspace 的 `spec.trashRetention`；若未配置或命名空间已不存在，则读取平台 ConfigMap（`workspace-platform` 中 `config.yaml` 的 `trashRetention`，默认 `7d`）。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 常用校验命令

```bash
make test         # 运行单元测试与 envtest 集成测试
make lint         # 运行 golangci-lint
make helm-lint    # 校验 Helm Chart
make helm-template # 渲染 Helm Chart 默认模板
make run          # 基于当前 kubeconfig 上下文在本地运行
```

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml` 构建多架构镜像 `ghcr.io/scclabs/voltrash:<version>` 与 OCI Helm Chart `oci://ghcr.io/scclabs/charts/voltrash:<version>`。
