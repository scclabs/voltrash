# voltrash — 开发与 Agent 指南

`voltrash` 是 Kubernetes 存储卷回收站清理算子，负责跟踪带回收站标记的持久卷声明（PVC），在保留期到期且无未结束 Pod 挂载时安全删除释放存储空间。

## 项目结构

```
cmd/                           Manager 入口（参数解析、ConfigMap 权限与控制器注册）
internal/controller/           PVC 回收站调谐器（计算过期时间、Pod 占用延迟与安全删除）
config/                        Kustomize RBAC、Manager 部署与示例清单
charts/voltrash/               Helm Chart（支持 --platform-namespace 默认随 .Release.Namespace）
```

## 核心开发规则

- **安全删除前置条件**：删除 PVC 时必须携带 UID 与 ResourceVersion 前置条件；若 PVC 仍被未完成（非 Terminated）的 Pod 挂载，必须延后清理并等待 Pod 结束后再试。
- **保留期解析顺序**：优先读取命名空间关联 Workspace 的 `spec.trashRetention`；若未配置，则读取平台 ConfigMap（`workspace-platform` 中 `config.yaml` 的 `trashRetention`，默认 `7d`）。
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
