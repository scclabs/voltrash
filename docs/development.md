# 开发、校验与发布

## 项目结构

```text
api/v1alpha1/                  TrashedVolume CRD 类型（Spec/Status）与 CEL 校验定义
cmd/main.go                    Manager 入口（参数解析、最小 Scheme、指标采集器与双控制器注册）
cmd/kubectl-voltrash/          kubectl-voltrash CLI 插件入口
internal/trash/                标签/注解约定、TrashedVolume 命名、时长与过期解析及三级保留期查找
internal/metrics/              基于共享 Informer 增量维护的 Prometheus 业务指标采集器与操作计数器
internal/controller/           ProtectReconciler 与 TrashReconciler、Informer 裁剪缓存、字段索引、Merge Patch 及测试/压测
internal/cli/                  kubectl-voltrash 子命令实现与 fake client 单元测试
config/                        Kustomize CRD、RBAC、Manager 部署与 NetworkPolicy 清单
charts/voltrash/               Helm Chart（含 crds/、Service/ServiceMonitor/PrometheusRule、PDB、NetworkPolicy 与可选聚合租户角色）
.github/workflows/             ci.yml（PR/main 自动测试、Lint 与 Helm 校验）与 release.yml（发布流水线）
```

## 开发与校验命令

```bash
make test          # 运行单元测试与 envtest 集成测试（按需下载 envtest 二进制）
make lint          # 运行 golangci-lint
make helm-lint     # 校验 Helm Chart
make helm-template # 渲染 Helm Chart 默认模板
make build         # 构建 bin/manager
go build -o bin/kubectl-voltrash ./cmd/kubectl-voltrash # 构建 kubectl-voltrash CLI 插件
make run           # 基于当前 kubeconfig 上下文在本地运行
make docker-build  # 构建容器镜像（可指定 PLATFORM=linux/amd64 跨架构交叉编译）
make docker-buildx # 通过 buildx 构建并推送多架构镜像（默认 linux/amd64,linux/arm64）
```

校验 Helm Chart 所有可选生产模板渲染：

```bash
helm template voltrash charts/voltrash --namespace voltrash-system \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set metrics.serviceMonitor.enabled=true \
  --set 'protection.excludeNamespaces={kube-system}' \
  --set 'protection.namespaceSelector=voltrash.scclabs.dev/enabled=true' \
  --set quota.maxTrashedVolumesPerNamespace=50 \
  --set pauseExpiry=true
```

修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后，运行 `make manifests generate` 重新生成并同步 `charts/voltrash/crds/`。日志遵循 Kubernetes 规范：首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## CI 与发布工作流

### PR / 主分支 CI（`.github/workflows/ci.yml`）

对 `main` 分支的 `push` 与 `pull_request` 会自动并行执行三项校验：

1. **Test and build**：运行 `make test`、`make build`、`go build -o bin/kubectl-voltrash ./cmd/kubectl-voltrash` 与 `go build ./...`。
2. **Lint**：运行 `make lint`（`golangci-lint`）。
3. **Helm lint and template**：运行 `make helm-lint`、`make helm-template`，并覆盖测试启用 PDB / NetworkPolicy / ServiceMonitor / PrometheusRule / 保护范围过滤 / 配额 / `pauseExpiry` 以及 `metrics.enabled=false`、`metrics.secure=false` 等组合渲染。

### 发布工作流（`.github/workflows/release.yml`）

推送 `v<major>.<minor>.<patch>` 标签或手动从 `main` 分支触发 `.github/workflows/release.yml`（需输入 `MAJOR.MINOR.PATCH` 版本号），将自动执行：

1. 使用 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/voltrash:<version>`（`linux/amd64`、`linux/arm64`）。
2. 校验、打包并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/voltrash:<version>`。
3. 自动创建对应的 GitHub Release（`v<version>`），生成变更说明并附带镜像与 Chart 地址。
