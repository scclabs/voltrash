# 部署、权限与卸载

## Helm 安装

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

默认拉取最新已发布 Chart；如需锁定特定版本，可追加 `--version <version>`（版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）。

`voltrash` 无任何外部 CRD 或 ConfigMap 依赖，开箱即用。若需为特定命名空间定制保留期，直接在该命名空间设置 `voltrash.scclabs.dev/retention` 注解（例如 `72h`、`7d`）。

### Chart 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` / `tag` / `pullPolicy` | `ghcr.io/scclabs/voltrash` / Chart `appVersion` / `IfNotPresent` | 控制器镜像配置 |
| `replicas` | `1` | 控制器副本数 |
| `leaderElection` | `false` | 多副本部署时启用 Leader 选举（ID `voltrash.scclabs.dev`）；为 `false` 时 Deployment 使用 `Recreate` 策略，为 `true` 时使用默认 `RollingUpdate` |
| `defaultRetention` | `168h` | 全局默认回收站保留时长（支持如 `168h`、`7d`、`1d12h`） |
| `maxRetention` | `720h` | 通过 `spec.extendUntil` 延长过期时间允许的最大总保留时长（自 `trashedAt` 起算；设为 `0` 不限制） |
| `allowPurge` | `true` | 是否允许通过 `TrashedVolume.spec.purge=true` 提前立即清空回收站卷 |
| `metrics.enabled` | `true` | 是否暴露 Prometheus 指标端点及 `<release>-metrics` Service |
| `metrics.secure` | `true` | 指标端点是否使用 HTTPS 并开启 Kubernetes TokenReview/SubjectAccessReview 鉴权（`false` 时走明文 HTTP） |
| `metrics.port` | `null` | 可选端口覆盖；未设置时 `secure=true` 默认 `8443`，`secure=false` 默认 `8080` |
| `metrics.serviceMonitor.enabled` | `false` | 是否创建 Prometheus Operator `ServiceMonitor`（需集群已安装 `monitoring.coreos.com/v1` CRD） |
| `rbac.aggregateToDefaultRoles` | `true` | 是否安装自动聚合到内置 `view`/`edit`/`admin` 的租户 ClusterRole |
| `extraArgs` | `[]` | 追加传给 manager 的命令行参数 |
| `resources` | requests `10m`/`32Mi`，limits `128Mi` | 控制器资源配置 |
| `imagePullSecrets` / `nodeSelector` / `tolerations` / `affinity` | 空 | Pod 调度与拉取凭证配置 |
| `podAnnotations` / `podLabels` | `{}` | 自定义 Pod 注解与标签 |

### Manager 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | `:8443` HTTPS / `:8080` HTTP / `0` 关闭（Helm 默认按 `metrics.*` 配置传入） |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` 地址 |
| `--default-retention` | `168h` | 全局默认回收站保留时长（支持 Go duration 与天单位如 `7d`、`1d12h`，需为正值） |
| `--max-retention` | `720h` | 通过 `spec.extendUntil` 延长过期时间允许的最大总保留时长（设为 `0` 不限制；不低于 `--default-retention`） |
| `--allow-purge` | `true` | 是否允许通过 `TrashedVolume.spec.purge=true` 立即清空回收站卷 |
| `--leader-elect` | `false` | 开启 Leader 选举 |
| `--metrics-secure` | `true` | metrics 端点使用 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 是否对 metrics 服务开启 HTTP/2 |
| `--kube-api-qps` | `50` | 控制器客户端访问 API Server 的持续 QPS 上限 |
| `--kube-api-burst` | `100` | 控制器客户端访问 API Server 的突发 Burst 上限 |
| `--max-concurrent-reconciles` | `8` | 每个控制器的最大并发 Reconcile 协程数 |

## Prometheus 指标

集群级 Gauge 指标通过共享 Informer 事件增量维护（抓取时零 API Server 调用、零深拷贝全量扫描、零状态漂移，多副本 Leader Election 下仅主副本输出以避免重复计数）：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `voltrash_managed_volumes` | Gauge | `storageclass` | 当前受 `voltrash` 托管的 PV 数量 |
| `voltrash_trashed_volumes` | Gauge | `namespace`, `storageclass` | 当前处于回收站中的 PV 数量 |
| `voltrash_trashed_bytes` | Gauge | `namespace`, `storageclass` | 当前回收站 PV 占用的总存储字节数 |
| `voltrash_orphan_trashed_volumes` | Gauge | `storageclass` | 无活跃租户视图（如原命名空间已删/重建）的孤儿回收站 PV 数量 |
| `voltrash_orphan_trashed_bytes` | Gauge | `storageclass` | 孤儿回收站 PV 占用的总存储字节数 |
| `voltrash_trashed_volume_objects` | Gauge | `phase` | 按 `status.phase` 统计的 `TrashedVolume` 数量 |
| `voltrash_operations_total` | Counter | `operation`, `result` | 生命周期操作计数（`protect`/`unprotect`/`trash`/`restore`/`extend`/`purge`/`expire`/`retention`） |

启用 HTTPS 指标鉴权时，Chart 会额外创建 `<fullname>-metrics-reader` ClusterRole（授予 `nonResourceURLs: ["/metrics"]` 的 `get` 权限），将其绑定到 Prometheus 的 ServiceAccount 即可安全抓取。

## RBAC 最小权限

- **控制器权限**：
  - `PersistentVolume`：读取与 Patch（`get`/`list`/`watch`/`patch`，**无 `create`/`update`/`delete` 权限**）
  - `PersistentVolumeClaim`：读写与创建/删除（`get`/`list`/`watch`/`create`/`delete`；Informer 仅通过服务端标签选择器 `voltrash.scclabs.dev/trash=skip` Watch 跳过卷元数据）
  - `TrashedVolume`：读取与创建/删除（`get`/`list`/`watch`/`create`/`delete`，**无 `spec` 的 `update`/`patch` 权限**）
  - `TrashedVolume/status`：读写（`get`/`update`/`patch`，仅用于同步状态反馈）
  - `Event`（`events.k8s.io`）：创建与 Patch（`create`/`patch`）
  - `Namespace`：只读元数据（`get`/`list`/`watch`，读取 UID、`trash=skip` 标签与 `retention` 注解）
  - `TokenReview` / `SubjectAccessReview`：仅在 `metrics.enabled && metrics.secure` 时授予 `create`（用于保护 `/metrics` 端点）
  - Leader 选举（开启时，命名空间级 Role）：`coordination.k8s.io/leases`（`get`/`create`/`update`/`patch`，无 `list`/`watch`/`delete`）与本命名空间 `events`（`create`/`patch`）
- **租户聚合角色**（`rbac.aggregateToDefaultRoles=true` 时启用）：Chart 安装聚合 ClusterRole，自动聚合至内置 `view`/`edit`/`admin` 角色：
  - `view`：`trashedvolumes` 只读（`get`/`list`/`watch`）
  - `edit` / `admin`：额外授予 `patch`/`update`（用于触发 `spec.restore`、`spec.extendUntil`、`spec.purge`）；**不授予 `create`、`delete` 及 `trashedvolumes/status` 写权限**

## 卸载与彻底清理

`helm uninstall` 不会删除 `TrashedVolume` CRD（位于 `charts/voltrash/crds/`），已托管的 PV 也会继续保持 `Retain`。若需彻底卸载并还原所有托管 PV 的回收策略，请在确认**所有 `Released` 状态的回收站卷均可立即销毁**后再执行：

```bash
kubectl get pv -l voltrash.scclabs.dev/managed=true -o name | xargs -r -I{} \
  kubectl patch {} --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"},"metadata":{"labels":{"voltrash.scclabs.dev/managed":null,"voltrash.scclabs.dev/trash":null},"annotations":{"voltrash.scclabs.dev/original-reclaim-policy":null,"voltrash.scclabs.dev/trashed-at":null,"voltrash.scclabs.dev/expire-at":null,"voltrash.scclabs.dev/trashed-volume":null,"voltrash.scclabs.dev/trashed-volume-uid":null,"voltrash.scclabs.dev/namespace-uid":null,"voltrash.scclabs.dev/claim-uid":null}}}'
```
