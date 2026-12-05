# 开发、校验与发布

## 项目结构

```text
api/v1alpha1/                  TrashedVolume CRD 类型与 CEL 校验定义
cmd/                           Manager 入口（参数解析、Scheme 与双控制器注册）
internal/config/               平台 ConfigMap（workspace-platform）配置加载器
internal/trash/                标签/注解约定、TrashedVolume 命名、过期解析与保留期查找
internal/controller/           ProtectReconciler 与 TrashReconciler 实现及 envtest 测试
config/                        Kustomize CRD、RBAC、Manager 部署清单
charts/voltrash/               Helm Chart（含 crds/ 与聚合租户角色）
test/                          E2E 与测试辅助工具
```

## 开发与校验命令

```bash
make test          # 运行单元测试与 envtest 集成测试（按需下载 envtest 二进制）
make lint          # 运行 golangci-lint
make helm-lint     # 校验 Helm Chart
make helm-template # 渲染 Helm Chart 默认模板
make build         # 构建 bin/manager
make run           # 基于当前 kubeconfig 上下文在本地运行
```

修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后，运行 `make manifests generate` 重新生成并同步 `charts/voltrash/crds/`。日志遵循 Kubernetes 规范：首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签或手动从 `main` 分支触发 `.github/workflows/release.yml`（需输入 `MAJOR.MINOR.PATCH` 版本号），将自动执行：

1. 使用 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/voltrash:<version>`（`linux/amd64`、`linux/arm64`）。
2. 校验、打包并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/voltrash:<version>`。
