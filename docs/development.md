# 开发、校验与发布

## 项目结构

```text
api/v1alpha1/                  TrashedVolume CRD 类型（Spec/Status）与 CEL 校验定义
cmd/main.go                    Manager 入口（参数解析、TLS/缓存同步就绪探针、显式指标注册与双控制器注册）
cmd/kubectl-voltrash/          kubectl-voltrash CLI 插件入口
internal/trash/                纯领域契约（无 controller-runtime 依赖）：标签/注解、零分配时间解析、通配元数据校验、统一孤儿分类与三级保留期查找
internal/metrics/              无 init 副作用的 O(1) 增量/无锁 Prometheus 指标采集器、时间桶索引与预初始化操作计数器
internal/controller/           ProtectReconciler 与 TrashReconciler、作用域裁剪缓存、直接 Informer 索引、零反射 Merge Patch 及纯 Go testing/envtest/bench 测试
internal/cli/                  零发现 client-go REST 客户端（无 controller-runtime 依赖）、pflag/Watch/分页/并发子命令实现、内存 fake client 测试与规模基准测试
config/                        Kustomize CRD、最小权限 RBAC、Manager 部署与 NetworkPolicy 清单
charts/voltrash/               Helm Chart（含 crds/、values.schema.json、安全守卫、Service/ServiceMonitor/PrometheusRule、PDB、NetworkPolicy 与聚合租户角色）
.github/workflows/             ci.yml（PR/main 自动测试、生成物与 RBAC 校验、解耦校验、Lint 与 Helm 矩阵）与 release.yml（发布流水线）
```

## 开发与校验命令

```bash
make verify-generated   # 重新生成 CRD/RBAC/DeepCopy、校验 Helm/Kustomize RBAC 一致性并确认无未提交漂移
make verify-rbac-parity # 校验 Helm ClusterRole 与 config/rbac/role.yaml 基础规则一致
make test               # 使用 -race 运行全部单元测试与 envtest 集成测试（按需下载 envtest 二进制）
make test-e2e-process   # 运行真实 manager/CLI 二进制进程级、故障注入、重启与选举切换 E2E 测试
make test-e2e-cluster   # 基于当前 kubeconfig（可用 E2E_KUBE_CONTEXT / E2E_STORAGE_CLASS 指定）运行真实集群全链路 E2E 测试
make test-e2e           # 运行完整自动化 E2E 测试套件（进程故障注入 + 真实集群）
make lint-config        # 校验 .golangci.yml 配置合法性
make lint               # 运行 golangci-lint
make helm-lint          # 校验 Helm Chart 与 values.schema.json
make helm-template      # 渲染 Helm Chart 默认模板
make build              # 构建 bin/manager（-trimpath -ldflags="-s -w"）
make build-cli          # 构建 bin/kubectl-voltrash CLI 插件（零 controller-runtime 依赖）
make run                # 基于当前 kubeconfig 上下文在本地运行
make docker-build       # 通过 Dockerfile 构建容器镜像（可指定 PLATFORM=linux/amd64 跨架构交叉编译）
make docker-buildx      # 通过 Docker Buildx 构建并推送多架构镜像（默认 linux/amd64,linux/arm64）
```

运行性能与大规模基准测试：

```bash
go test -bench=. -benchmem -run='^$' ./internal/trash ./internal/metrics ./internal/controller ./internal/cli
```

校验 Helm Chart 生产模板渲染（启用 PDB 时须配合多副本与 Leader 选举）：

```bash
helm template voltrash charts/voltrash --namespace voltrash-system \
  --set replicas=2 \
  --set leaderElection=true \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set metrics.serviceMonitor.enabled=true \
  --set 'protection.excludeNamespaces={kube-system}' \
  --set 'protection.namespaceSelector=voltrash.scclabs.dev/enabled=true' \
  --set quota.maxTrashedVolumesPerNamespace=50 \
  --set pauseExpiry=true
```

修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后，运行 `make manifests generate` 重新生成 DeepCopy、CRD（自动同步至 `charts/voltrash/crds/`）与 `config/rbac/role.yaml`；若 RBAC 规则变更需同步更新 `charts/voltrash/templates/clusterrole.yaml` 并运行 `make verify-rbac-parity`，提交前执行 `make verify-generated` 确认无未提交漂移。日志遵循 Kubernetes 规范：首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## CI 与发布工作流

### PR / 主分支 CI（`.github/workflows/ci.yml`）

对 `main` 分支的 `push` 与 `pull_request` 会自动并行执行三项校验：

1. **Test and build**：运行 `make verify-generated`、`make test`（`-race`）、校验 `cmd/kubectl-voltrash` 零 `controller-runtime` 依赖、`make build`、`make build-cli` 与 `go build ./...`。
2. **Lint**：运行 `make lint-config` 与 `make lint`（`golangci-lint`）。
3. **Helm lint and template**：运行 `make helm-lint`、`make helm-template`，覆盖测试全生产特性组合（含 `tuning.*`、`metrics.certSecretName`、`serviceMonitor.authorization`、超长 Release 名称 63 字符截断）以及负向安全守卫（拦截 `replicas=2` 无选举、`metrics.port=8081`、单副本阻断排空 PDB）。

### 发布工作流（`.github/workflows/release.yml`）

推送 `v<major>.<minor>.<patch>` 标签或手动从 `main` 分支触发 `.github/workflows/release.yml`（需输入 `MAJOR.MINOR.PATCH` 版本号），将自动执行（推送的标签**必须指向已并入 `main` 的提交**，否则发布在第一步即被拒绝）：

1. **Verify before release**：先做祖先校验——对 tag 推送事件先 `git fetch origin main` 拉取最新 `main`，再以 `git rev-parse --verify "refs/tags/<tag>^{commit}"` **显式解析标签指向的提交**（附注标签会剥离 tag 对象；**不**使用对附注标签不可靠的 `github.sha`），随后执行 `git merge-base --is-ancestor "$RELEASE_SHA" origin/main`；标签引用拉取失败、无法解析为提交、或提交非 `main` 祖先时均直接失败退出（`actions/checkout` 使用 `fetch-depth: 0` 拉取完整历史与标签，避免浅克隆让该判断静默失效；`workflow_dispatch` 路径仍由 `refs/heads/main` 断言把关）；随后运行 `make verify-generated`、`make test`、`make lint-config`、`make lint`、`make helm-lint` 校验门禁。
2. **Publish the operator image**：基于仓库 `Dockerfile` 使用 `docker buildx` 原生交叉编译并推送多架构 distroless 容器镜像 `ghcr.io/scclabs/voltrash:<version>`（`linux/amd64`、`linux/arm64`）。
3. **Build kubectl-voltrash CLI binaries**：交叉编译 `linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64` CLI 压缩包并生成 `checksums.txt`。
4. **Publish the Helm chart**：校验、打包并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/voltrash:<version>`。
5. **Publish GitHub Release**：创建对应的 GitHub Release（`v<version>`），生成变更说明并附带镜像地址、Chart 地址及预编译 CLI 归档与校验文件。

#### 发布的人工前提（GitHub 侧设置，代码仓无法代劳）

`release.yml` 只能在流水线内部做校验。以下门禁属于 **GitHub 仓库设置**，必须由仓库管理员手动配置，代码仓与 CI 无法代替：

1. **受保护 environment**：在 `Settings → Environments` 创建名为 `release` 的环境，并添加 **Required reviewers**（必需审批人）。`image`、`chart`、`github-release` 三个发布 job 均引用 `environment: release`，因此推送镜像、推送 Chart 与创建 Release 都会暂停等待人工批准。
   - 说明：GitHub 会为**每个引用该环境的 job** 各自发起一次审批请求，因此一次发布可能出现多次审批弹窗；如希望只审批一次，可改为仅在 `verify` job 上挂载 `environment`，但那样审批点会前移到测试之前。
2. **Tag 保护规则**：为 `v*` 添加 tag protection rule（`Settings → Rules → Rulesets` 中的 tag ruleset，或旧的 tag protection），仅允许受信任角色创建与推送 `v*` 标签，防止任意协作者在任意提交上打发布标签。
3. **main 分支保护**：为 `main` 启用 branch protection / ruleset，要求通过 PR 审查与必需状态检查后再合并，确保发布源是经审查的提交。

三项配置就位后，即使有人推送了指向非 `main` 提交的 `v*` 标签，流水线也会在 `verify` 的祖先校验处直接失败，任何镜像、Chart 或 Release 发布动作都不会执行。
