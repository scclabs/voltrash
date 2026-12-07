# 部署、可观测性、权限与卸载

## Helm 安装

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

默认拉取最新已发布 Chart；如需锁定特定版本，可追加 `--version <version>`（版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）。

`voltrash` 无任何外部 CRD 或 ConfigMap 依赖，开箱即用。若需为特定命名空间或 StorageClass 定制保留期，直接设置 `voltrash.scclabs.dev/retention` 注解（例如 `72h`、`7d`）。

### 生产推荐配置示例

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set replicas=2 \
  --set leaderElection=true \
  --set priorityClassName=system-cluster-critical \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true \
  --set metrics.serviceMonitor.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set 'protection.excludeNamespaces={kube-system,kube-public,kube-node-lease}' \
  --set quota.maxTrashedVolumesPerNamespace=100 \
  --set quota.maxTrashedBytesPerNamespace=2Ti \
  --set quota.exceededPolicy=skip
```

### Chart 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` / `tag` / `pullPolicy` | `ghcr.io/scclabs/voltrash` / Chart `appVersion` / `IfNotPresent` | 控制器镜像配置 |
| `replicas` | `1` | 控制器副本数 |
| `leaderElection` | `false` | 多副本部署时启用 Leader 选举（ID `voltrash.scclabs.dev`）；为 `false` 时 Deployment 使用 `Recreate` 策略，为 `true` 时使用默认 `RollingUpdate` |
| `defaultRetention` | `168h` | 全局默认回收站保留时长（支持如 `168h`、`7d`、`1d12h`） |
| `maxRetention` | `720h` | 保留期解析与 `spec.extendUntil` 允许的最大总保留时长（自 `trashedAt` 起算；设为 `0` 不限制） |
| `allowPurge` | `true` | 全局是否允许通过 `TrashedVolume.spec.purge=true` 提前立即清空回收站卷（Namespace 可通过 `allow-purge="false"` 收紧） |
| `pauseExpiry` | `false` | 暂停到期自动回收（保护、入站、恢复、延期与显式 `purge` 仍正常运行） |
| `expiringSoonThreshold` | `24h` | 临期预警阈值（如 `24h`、`1d`；设为 `"0"` 关闭 `ExpiringSoon` 预警与临期指标） |
| `protection.includeStorageClasses` | `[]` | StorageClass 保护白名单（YAML 列表，空表示全部 StorageClass） |
| `protection.excludeStorageClasses` | `[]` | StorageClass 保护黑名单（YAML 列表，优先于白名单） |
| `protection.excludeNamespaces` | `[]` | Namespace 保护黑名单（YAML 列表） |
| `protection.namespaceSelector` | `""` | 受保护 Namespace 的 Kubernetes 标签选择器（如 `voltrash.scclabs.dev/enabled=true`） |
| `quota.maxTrashedVolumesPerNamespace` | `0` | 单命名空间最大回收站卷数（`0` 表示不限制） |
| `quota.maxTrashedBytesPerNamespace` | `"0"` | 单命名空间最大回收站总容量（如 `"500Gi"`，`"0"` 表示不限制） |
| `quota.exceededPolicy` | `skip` | 回收站配额超限策略：`skip`（跳过入站直接回收新卷）或 `evict-oldest`（优先驱逐最早到期非恢复中卷） |
| `metrics.enabled` | `true` | 是否暴露 Prometheus 指标端点及 `<release>-metrics` Service |
| `metrics.secure` | `true` | 指标端点是否使用 HTTPS 并开启 Kubernetes TokenReview/SubjectAccessReview 鉴权（`false` 时走明文 HTTP） |
| `metrics.port` | `null` | 可选端口覆盖；未设置时 `secure=true` 默认 `8443`，`secure=false` 默认 `8080` |
| `metrics.serviceMonitor.enabled` | `false` | 是否创建 Prometheus Operator `ServiceMonitor`（需集群已安装 `monitoring.coreos.com/v1` CRD） |
| `metrics.prometheusRule.enabled` | `false` | 是否创建 Prometheus Operator `PrometheusRule` 告警规则（支持 `additionalLabels`、`overdueFor: 30m`、`orphanFor: 1h`、`pausedFor: 2h`） |
| `rbac.aggregateToDefaultRoles` | `true` | 是否安装自动聚合到内置 `view`/`edit`/`admin` 的租户 ClusterRole |
| `podDisruptionBudget.enabled` | `false` | 是否创建 `policy/v1` `PodDisruptionBudget`（默认 `minAvailable: 1`；若显式设置 `maxUnavailable` 则优先使用 `maxUnavailable` 以确保互斥） |
| `networkPolicy.enabled` | `false` | 是否创建 `networking.k8s.io/v1` `NetworkPolicy` 限制指标端口入站流量（`metricsIngressFrom` 为空时默认仅放行带有 `metrics: enabled` 标签的命名空间） |
| `priorityClassName` | `""` | Pod 优先级类名称 |
| `topologySpreadConstraints` | `[]` | 多副本跨可用区/跨节点拓扑分布约束 |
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
| `--max-retention` | `720h` | 保留期解析与 `spec.extendUntil` 允许的最大总保留时长（设为 `0` 不限制；有效上限不低于 `--default-retention`） |
| `--allow-purge` | `true` | 全局是否允许通过 `TrashedVolume.spec.purge=true` 立即清空回收站卷 |
| `--pause-expiry` | `false` | 暂停到期自动回收（仍执行保护、入站、恢复、延期及允许范围内的显式清空） |
| `--expiring-soon-threshold` | `24h` | 临期预警窗口时长（设为 `0` 禁用） |
| `--include-storage-classes` | `""` | 逗号分隔的受保护 StorageClass 名称列表（空表示全部） |
| `--exclude-storage-classes` | `""` | 逗号分隔的排除 StorageClass 名称列表（优先于 `--include-storage-classes`） |
| `--exclude-namespaces` | `""` | 逗号分隔的排除 Namespace 名称列表 |
| `--namespace-selector` | `""` | 受保护 Namespace 的 Kubernetes 标签选择器（启动时校验语法） |
| `--max-trashed-volumes-per-namespace` | `0` | 单命名空间最大回收站卷数（`0` 表示不限制） |
| `--max-trashed-bytes-per-namespace` | `"0"` | 单命名空间最大回收站总容量（Kubernetes Quantity，`"0"` 表示不限制） |
| `--quota-exceeded-policy` | `skip` | 单命名空间配额超限策略：`skip` 或 `evict-oldest` |
| `--leader-elect` | `false` | 开启 Leader 选举 |
| `--metrics-secure` | `true` | metrics 端点使用 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 是否对 metrics 服务开启 HTTP/2 |
| `--kube-api-qps` | `50` | 控制器客户端访问 API Server 的持续 QPS 上限 |
| `--kube-api-burst` | `100` | 控制器客户端访问 API Server 的突发 Burst 上限 |
| `--max-concurrent-reconciles` | `8` | 每个控制器的最大并发 Reconcile 协程数 |

## Prometheus 指标与内置告警

集群级 Gauge 指标通过共享 Informer 事件增量维护（抓取时零 API Server 调用、零深拷贝全量扫描、零状态漂移，多副本 Leader Election 下仅主副本输出以避免重复计数）：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `voltrash_managed_volumes` | Gauge | `storageclass` | 当前受 `voltrash` 托管的 PV 数量 |
| `voltrash_trashed_volumes` | Gauge | `namespace`, `storageclass` | 当前处于回收站中的 PV 数量 |
| `voltrash_trashed_bytes` | Gauge | `namespace`, `storageclass` | 当前回收站 PV 占用的总存储字节数 |
| `voltrash_orphan_trashed_volumes` | Gauge | `storageclass` | 无活跃租户视图（如原命名空间已删/重建）的孤儿回收站 PV 数量 |
| `voltrash_orphan_trashed_bytes` | Gauge | `storageclass` | 孤儿回收站 PV 占用的总存储字节数 |
| `voltrash_overdue_trashed_volumes` | Gauge | `storageclass` | 已到达或超过 `expire-at` 尚未完成清理的逾期回收站 PV 数量 |
| `voltrash_expiring_soon_volumes` | Gauge | `storageclass` | 剩余保留时间处于 `(0, --expiring-soon-threshold]` 窗口内的临期回收站 PV 数量 |
| `voltrash_expiry_paused` | Gauge | 无 | 自动到期回收是否处于暂停状态（`1` 表示 `--pause-expiry=true`，`0` 表示正常） |
| `voltrash_trashed_volume_objects` | Gauge | `phase` | 按 `status.phase` 统计的 `TrashedVolume` 数量 |
| `voltrash_operations_total` | Counter | `operation`, `result` | 生命周期操作计数（`operation` 含 `protect`/`unprotect`/`trash`/`restore`/`extend`/`purge`/`expire`/`retention`/`quota`；`result` 含 `success`/`started`/`conflict`/`invalid`/`rejected`/`disabled`/`capped`/`exceeded`/`evicted`） |

启用 `metrics.prometheusRule.enabled=true` 时，Chart 自动安装以下 5 条告警规则：

| 告警名称 | 触发表达式 | 持续时间 | 说明 |
| --- | --- | --- | --- |
| `VoltrashOverdueTrashedVolumes` | `sum(voltrash_overdue_trashed_volumes) > 0` | `overdueFor`（默认 `30m`） | 存在逾期未回收的卷，提示检查 `--pause-expiry` 或控制器异常 |
| `VoltrashExpiryPaused` | `voltrash_expiry_paused == 1` | `pausedFor`（默认 `2h`） | 自动到期已长时间暂停，提醒维护结束后及时恢复 |
| `VoltrashOrphanTrashedVolumes` | `sum(voltrash_orphan_trashed_volumes) > 0` | `orphanFor`（默认 `1h`） | 存在无活跃视图的孤儿回收站 PV，可使用 `kubectl voltrash list --orphans` 排查 |
| `VoltrashRestoreInvalidSpike` | `increase(voltrash_operations_total{operation=~"restore\|purge",result="invalid"}[15m]) > 0` | 立即 | 出现归属/UID 校验拒绝的恢复或清空请求，提示排查越权或伪造视图 |
| `VoltrashQuotaExceeded` | `increase(voltrash_operations_total{operation="quota",result=~"exceeded\|evicted"}[15m]) > 0` | 立即 | 命名空间触发回收站配额超限或驱逐，提示评估配额与存储压力 |

启用 HTTPS 指标鉴权时，Chart 会额外创建 `<fullname>-metrics-reader` ClusterRole（授予 `nonResourceURLs: ["/metrics"]` 的 `get` 权限），将其绑定到 Prometheus 的 ServiceAccount 即可安全抓取。

## 安装与使用 `kubectl-voltrash` CLI

```bash
# 从源码构建并安装到 PATH
go build -o /usr/local/bin/kubectl-voltrash ./cmd/kubectl-voltrash
kubectl voltrash version
```

- **租户命令**（`list`、`restore`、`extend`、`purge`、`hard-delete`）：直接复用当前 kubeconfig 用户的命名空间级 `TrashedVolume` / `PersistentVolumeClaim` 权限（`hard-delete` 需读取对应 PV 以等待取消托管，若租户无 PV 读权限仍可手工打 `trash=skip` 后等待并删 PVC）。
- **集群管理员命令**（`list --orphans`、`recover-orphan`）：需要集群级 `PersistentVolume`（`get`/`list`/`patch`）、`Namespace`（`get`/`list`）、`TrashedVolume`（`get`/`list`）及目标命名空间 `PersistentVolumeClaim`（`get`/`create`/`delete`）权限。

## RBAC 最小权限

- **控制器权限**：
  - `PersistentVolume`：读取与 Patch（`get`/`list`/`watch`/`patch`，**无 `create`/`update`/`delete` 权限**）
  - `PersistentVolumeClaim`：读写与创建/删除（`get`/`list`/`watch`/`create`/`delete`；Informer 仅通过服务端标签选择器 `voltrash.scclabs.dev/trash=skip` Watch 跳过卷元数据）
  - `TrashedVolume`：读取与创建/删除（`get`/`list`/`watch`/`create`/`delete`，**无 `spec` 的 `update`/`patch` 权限**）
  - `TrashedVolume/status`：读写（`get`/`update`/`patch`，仅用于同步状态反馈）
  - `Event`（`events.k8s.io`）：创建与 Patch（`create`/`patch`）
  - `StorageClass`（`storage.k8s.io`）：只读元数据（`get`/`list`/`watch`，仅保留 `trash=skip` 标签与 `retention` 注解）
  - `Namespace`：只读元数据（`get`/`list`/`watch`，读取 UID、`trash=skip` 标签（配置 `--namespace-selector` 时保留选择器所需标签）以及 `retention` / `allow-purge` / `max-trashed-volumes` / `max-trashed-bytes` 注解）
  - `TokenReview` / `SubjectAccessReview`：仅在 `metrics.enabled && metrics.secure` 时授予 `create`（用于保护 `/metrics` 端点）
  - Leader 选举（开启时，命名空间级 Role）：`coordination.k8s.io/leases`（`get`/`create`/`update`/`patch`，无 `list`/`watch`/`delete`）与本命名空间 `events`（`create`/`patch`）
- **租户聚合角色**（`rbac.aggregateToDefaultRoles=true` 时启用）：Chart 安装聚合 ClusterRole，自动聚合至内置 `view`/`edit`/`admin` 角色：
  - `view`：`trashedvolumes` 只读（`get`/`list`/`watch`）
  - `edit` / `admin`：额外授予 `patch`/`update`（用于触发 `spec.restore`、`spec.restoreLabels`/`restoreAnnotations`、`spec.extendUntil`、`spec.purge`）；**不授予 `create`、`delete` 及 `trashedvolumes/status` 写权限**

## 卸载与彻底清理

`helm uninstall` 不会删除 `TrashedVolume` CRD（位于 `charts/voltrash/crds/`），已托管的 PV 也会继续保持 `Retain`。若需彻底卸载并还原所有托管 PV 的回收策略，请在确认**所有 `Released` 状态的回收站卷均可立即销毁**后再执行：

```bash
kubectl get pv -l voltrash.scclabs.dev/managed=true -o name | xargs -r -I{} \
  kubectl patch {} --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"},"metadata":{"labels":{"voltrash.scclabs.dev/managed":null,"voltrash.scclabs.dev/trash":null},"annotations":{"voltrash.scclabs.dev/original-reclaim-policy":null,"voltrash.scclabs.dev/trashed-at":null,"voltrash.scclabs.dev/expire-at":null,"voltrash.scclabs.dev/trashed-volume":null,"voltrash.scclabs.dev/trashed-volume-uid":null,"voltrash.scclabs.dev/namespace-uid":null,"voltrash.scclabs.dev/claim-uid":null}}}'
```
