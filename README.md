# voltrash

Kubernetes 存储回收站算子，在已移入回收站的持久卷声明（PVC）达到保留期限后自动安全清理释放空间。上层平台或运维人员将 PVC 标记为回收站状态后，控制器会在到期时接管并完成销毁。

## 工作原理

当 PVC 携带 `voltrash.scclabs.dev/trash=true` 标签时即处于回收站中；去掉该标签即恢复：

| 字段 | 含义 |
| --- | --- |
| label `voltrash.scclabs.dev/trash=true` | 标记该 PVC 处于回收站状态。 |
| annotation `voltrash.scclabs.dev/trashed-at` | 移入回收站的时间戳（RFC3339）。 |
| annotation `voltrash.scclabs.dev/expire-at` | 预计清理过期时间戳（RFC3339）。 |

针对回收站中的 PVC，控制器依次执行：

1. 若缺少 `expire-at`（例如通过 `kubectl` 手动打标），则根据保留策略自动计算并写入 `expire-at`。
2. 重新入队等待直至超过 `expire-at`。
3. 若仍有未结束（非 Terminated）的 Pod 挂载该 PVC，则自动延后清理并在 10 分钟后重试；Pod 结束后会提前唤醒清理。
4. 携带 PVC 的 UID 与 ResourceVersion 作为前置条件执行删除；若卷在等待期间被恢复或发生变更则安全保留。

### 保留期解析机制

当所属 `Workspace` 显式配置了 `spec.trashRetention` 时优先采用该值，否则回退平台全局默认值：

- 通过命名空间上的 `workspace.scclabs.dev/name`（或兼容 `workspace.scclabs.dev/project`）标签定位 `Workspace`（`workspace.scclabs.dev/v1alpha1`），读取 `spec.trashRetention`。
- 平台默认值来自 `--platform-namespace` 命名空间（Chart 默认随 `.Release.Namespace`）下的 ConfigMap `workspace-platform` 中 `config.yaml` 的 `trashRetention` 字段；每次计算调度都会读取最新配置，未配置时默认 `7d`。

控制器仅从平台配置读取 `trashRetention`，忽略其他无关字段。

## 安装部署

算子需配合集群内的 `Workspace` CRD（`workspace.scclabs.dev`）协同运行：

```bash
helm install voltrash oci://ghcr.io/scclabs/charts/voltrash --version 0.4.0 \
  --namespace voltrash-system --create-namespace \
  --set platform.namespace=workspace-system
```

若通过 `kubeport` Umbrella Chart（`charts/kubeport`）统一部署于同一命名空间，保持 `platform.namespace` 为空即可自动使用 `.Release.Namespace`。

核心 Values 参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `platform.namespace` | `""`（默认跟随 `.Release.Namespace`） | 平台 ConfigMap `workspace-platform` 所在命名空间 |
| `platform.configMap` | `workspace-platform` | 平台 ConfigMap 名称 |
| `leaderElection` | `false` | 多副本部署时启用 Leader 选举 |
| `image.tag` | Chart `appVersion` | 控制器镜像版本标签 |
| `admissionPolicy.enabled` | `true` | 下发 ValidatingAdmissionPolicy，拒绝新建 Pod 与工作负载挂载回收站 PVC（需 Kubernetes 1.30+） |
| `admissionPolicy.validationActions` | `[Deny]` | 策略动作，可用 `[Warn, Audit]` 做干跑 |
| `admissionPolicy.failurePolicy` | `Fail` | 策略无法评估时的行为 |
| `admissionPolicy.namespaceSelector` | `{}` | 限制策略生效的命名空间，空为全部 |

控制器需要集群级 `ClusterRole` 访问 `PersistentVolumeClaim`、`Pod`、`Namespace` 与 `Workspace`，并在 `platform.namespace` 命名空间拥有只读目标 ConfigMap 的最小权限。

### 阻止挂载回收站 PVC

默认随 Chart 下发一条 `ValidatingAdmissionPolicy`（`admissionPolicy.enabled`）：

- 拦截 `Pod` 的 `CREATE`（兜底覆盖所有控制器创建的 Pod），以及 `Deployment`、`StatefulSet`、`DaemonSet`、`Job`、`CronJob` 的 `CREATE` 与 `UPDATE`（`kubectl apply` 时立即报错）。
- 参数来源是请求所在命名空间内带 `voltrash.scclabs.dev/trash=true` 标签的 PVC；命名空间内没有回收站 PVC 时直接放行。
- 工作负载更新时，仅当新引入对回收站 PVC 的引用才拒绝；移入回收站之前已引用该卷的存量工作负载仍可编辑（例如移除该卷引用）。
- 策略不驱逐已在运行的 Pod，这类 Pod 仍按占用保护逻辑延后清理；但扩容、滚动更新或重建产生的新 Pod 会被拒绝，需先恢复 PVC 或移除引用。

集群版本低于 1.30 时设置 `admissionPolicy.enabled=false`。

## 开发与校验

```bash
make test          # 运行单元测试与 envtest 集成测试
make lint          # 运行 golangci-lint
make helm-lint     # 校验 Helm Chart
make helm-template # 渲染默认模板
make run           # 基于当前 kubeconfig 上下文在本地运行
```

`make test` 会按需下载 Kubernetes envtest 测试二进制文件。

## 发布

推送 `v*` 标签将通过 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/voltrash:<version>`，同时打包推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/voltrash:<version>`。
