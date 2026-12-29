# 部署、可观测性、权限与卸载

## Helm 安装

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

默认拉取最新已发布 Chart；如需锁定特定版本，可追加 `--version <version>`（版本列表见 [GitHub Releases](https://github.com/scclabs/voltrash/releases)）。

`voltrash` 无任何外部 CRD 或 ConfigMap 依赖，开箱即用。Chart 内置 `values.schema.json` 与模板安全守卫（自动拦截 `replicas > 1 && !leaderElection`、`metrics.port == 8081` 端口冲突以及单副本阻断节点排空的 PDB 配置）。

### 生产推荐配置示例

> 若集群未安装 Prometheus Operator（`monitoring.coreos.com/v1` CRD），请移除下面示例中的 `metrics.serviceMonitor.enabled=true` 与 `metrics.prometheusRule.enabled=true`。启用 `networkPolicy.enabled=true` 与 HTTPS 指标抓取时，请确保抓取组件所在 Namespace 带有 `metrics: enabled` 标签（或配置 `networkPolicy.metricsIngressFrom`），将抓取 ServiceAccount 绑定至 `<fullname>-metrics-reader` ClusterRole，并在禁止 `bearerTokenFile` 文件读取的环境中改用 `metrics.serviceMonitor.authorization`。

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
| `image.repository` / `tag` / `digest` / `pullPolicy` | `ghcr.io/scclabs/voltrash` / Chart `appVersion` / `""` / `IfNotPresent` | 控制器镜像配置（设置 `digest` 如 `sha256:...` 时优先于 `tag`） |
| `nameOverride` / `fullnameOverride` | `""` / `""` | 覆盖 Chart 名称或完整资源名前缀（衍生后缀名自动截断至 ≤63 字符） |
| `replicas` | `1` | 控制器副本数（`> 1` 时必须开启 `leaderElection=true`） |
| `leaderElection` | `false` | 多副本部署时启用 Leader 选举（ID `voltrash.scclabs.dev`，退出时主动释放租约）；为 `false` 时使用 `Recreate`，为 `true` 时使用 `RollingUpdate` |
| `terminationGracePeriodSeconds` | `30` | 优雅退出窗口（秒），确保在途 Reconcile 完成与 Leader 租约释放 |
| `gomemlimit` | `"100MiB"` | 注入 `GOMEMLIMIT` 环境变量软限制 Go 堆内存（设 `""` 关闭） |
| `env` | `[]` | 追加传给 manager 容器的自定义环境变量列表 |
| `defaultRetention` | `168h` | 全局默认回收站保留时长（支持如 `168h`、`7d`、`1d12h`） |
| `maxRetention` | `720h` | 保留期解析与 `spec.extendUntil` 允许的最大总保留时长（自 `trashedAt` 起算；须为正值，`0` 会被拒绝；如需近乎无上限请显式给出很大的值，如 `87600h`） |
| `allowPurge` | `false` | 是否允许通过 `TrashedVolume.spec.purge=true` 提前立即清空回收站卷；**默认拒绝**，需显式设为 `true` 开启（不可逆的破坏性动作）；Namespace 只能经 `allow-purge="false"` 进一步收紧 |
| `pauseExpiry` | `false` | 暂停到期自动回收（保护、入站、恢复、延期与显式 `purge` 仍正常运行） |
| `expiringSoonThreshold` | `24h` | 临期预警阈值（如 `24h`、`1d`；设为 `"0"` 关闭 `ExpiringSoon` 预警与临期指标） |
| `tuning.kubeAPIQPS` / `kubeAPIBurst` / `maxConcurrentReconciles` / `enableHTTP2` | `null` / `null` / `null` / `false` | 控制器吞吐调优参数（`null` 沿用 manager 默认值：`50` / `100` / `8` / `false`） |
| `protection.includeStorageClasses` | `[]` | StorageClass 保护白名单（YAML 列表，空表示全部 StorageClass） |
| `protection.excludeStorageClasses` | `[]` | StorageClass 保护黑名单（YAML 列表，优先于白名单） |
| `protection.excludeNamespaces` | `[]` | Namespace 保护黑名单（YAML 列表） |
| `protection.namespaceSelector` | `""` | 受保护 Namespace 的 Kubernetes 标签选择器（如 `voltrash.scclabs.dev/enabled=true`） |
| `quota.maxTrashedVolumesPerNamespace` | `0` | 单命名空间最大回收站卷数（`0` 表示不限制） |
| `quota.maxTrashedBytesPerNamespace` | `"0"` | 单命名空间最大回收站总容量（如 `"500Gi"`，`"0"` 表示不限制） |
| `quota.exceededPolicy` | `skip` | 回收站配额超限策略：`skip` 或 `evict-oldest` |
| `metrics.enabled` | `true` | 是否暴露 Prometheus 指标端点及 `<fullname>-metrics` Service（为 `false` 时同时禁用 `ServiceMonitor`/`PrometheusRule`） |
| `metrics.secure` | `true` | 指标端点是否使用 HTTPS（最低 TLS 1.2）并开启 TokenReview/SubjectAccessReview 鉴权（`false` 时走明文 HTTP） |
| `metrics.port` | `null` | 可选端口覆盖（`1..65535`，禁止与健康探针端口 `8081` 冲突）；未设置时 `secure=true` 默认 `8443`，`secure=false` 默认 `8080` |
| `metrics.certSecretName` | `""` | 可选 TLS Secret 名称（含 `tls.crt`、`tls.key`），启用时只读挂载并传入 `--metrics-cert-path` 替代自签证书 |
| `metrics.serviceMonitor.enabled` | `false` | 在 `metrics.enabled=true` 时创建 Prometheus Operator `ServiceMonitor`（需集群已安装 `monitoring.coreos.com/v1` CRD；支持 `authorization` 优先于 `bearerTokenFile`、`tlsConfig`、`interval`、`scrapeTimeout`、`additionalLabels`） |
| `metrics.prometheusRule.enabled` | `false` | 在 `metrics.enabled=true` 时创建 Prometheus Operator `PrometheusRule` 告警规则（支持 `additionalLabels`、`overdueFor: 30m`、`orphanFor: 1h`、`pausedFor: 2h`） |
| `podDisruptionBudget.enabled` | `false` | 是否创建 `policy/v1` `PodDisruptionBudget`（默认 `minAvailable: 1`；`maxUnavailable` 优先；当配置导致允许中断数为 0 时模板直接报错） |
| `networkPolicy.enabled` | `false` | 是否创建 `networking.k8s.io/v1` `NetworkPolicy` 限制指标端口入站流量（`metrics.enabled=false` 时设为 `ingress: []` 全拒；支持 `metricsIngressFrom`、与默认 `metrics: enabled` 命名空间选择器组合的 `metricsIngressPodSelector`，以及可选 `egress` 规则） |
| `priorityClassName` | `""` | Pod 优先级类名称 |
| `topologySpreadConstraints` | `[]` | 多副本跨可用区/跨节点拓扑分布约束 |
| `extraArgs` | `[]` | 追加传给 manager 的命令行参数 |
| `resources` | requests `10m`/`32Mi`，limits `128Mi` | 控制器资源配置（默认不设 CPU limit 避免 CFS 节流，运行于 UID/GID `65532`） |
| `imagePullSecrets` / `nodeSelector` / `tolerations` / `affinity` | 空 | Pod 调度与拉取凭证配置 |
| `podAnnotations` / `podLabels` | `{}` | 自定义 Pod 注解与标签 |

### Manager 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | `:8443` HTTPS / `:8080` HTTP / `0` 关闭（Helm 默认按 `metrics.*` 配置传入） |
| `--metrics-secure` | `true` | metrics 端点使用 HTTPS（最低 TLS 1.2）并启用 authn/authz |
| `--metrics-cert-path` | `""` | 可选 HTTPS metrics 证书目录路径（留空使用自签证书） |
| `--metrics-cert-name` | `tls.crt` | metrics TLS 证书文件名 |
| `--metrics-cert-key` | `tls.key` | metrics TLS 私钥文件名 |
| `--health-probe-bind-address` | `:8081` | `/healthz`（存活性）与 `/readyz`（等待所有 Informer 缓存同步完成）地址 |
| `--default-retention` | `168h` | 全局默认回收站保留时长（支持 Go duration 与天单位如 `7d`、`1d12h`，需为正值） |
| `--max-retention` | `720h` | 保留期解析与 `spec.extendUntil` 允许的最大总保留时长（须为正值，`0` 会被拒绝；如需近乎无上限请显式给出很大的值，如 `87600h`；有效上限不低于 `--default-retention`） |
| `--allow-purge` | `false` | 是否允许通过 `TrashedVolume.spec.purge=true` 立即清空回收站卷；**默认拒绝**，需显式 `--allow-purge=true` 开启（不可逆的破坏性动作） |
| `--pause-expiry` | `false` | 暂停到期自动回收（仍执行保护、入站、恢复、延期及允许范围内的显式清空） |
| `--expiring-soon-threshold` | `24h` | 临期预警窗口时长（设为 `0` 禁用） |
| `--include-storage-classes` | `""` | 逗号分隔的受保护 StorageClass 名称列表（空表示全部） |
| `--exclude-storage-classes` | `""` | 逗号分隔的排除 StorageClass 名称列表（优先于 `--include-storage-classes`） |
| `--exclude-namespaces` | `""` | 逗号分隔的排除 Namespace 名称列表 |
| `--namespace-selector` | `""` | 受保护 Namespace 的 Kubernetes 标签选择器（启动时校验语法） |
| `--max-trashed-volumes-per-namespace` | `0` | 单命名空间最大回收站卷数（`0` 表示不限制） |
| `--max-trashed-bytes-per-namespace` | `"0"` | 单命名空间最大回收站总容量（Kubernetes Quantity，`"0"` 表示不限制） |
| `--quota-exceeded-policy` | `skip` | 单命名空间配额超限策略：`skip` 或 `evict-oldest` |
| `--leader-elect` | `false` | 开启 Leader 选举（退出时主动释放租约） |
| `--enable-http2` | `false` | 是否对 metrics 服务开启 HTTP/2 |
| `--kube-api-qps` | `50` | 控制器客户端访问 API Server 的持续 QPS 上限 |
| `--kube-api-burst` | `100` | 控制器客户端访问 API Server 的突发 Burst 上限 |
| `--max-concurrent-reconciles` | `8` | 每个控制器的最大并发 Reconcile 协程数 |

## Prometheus 指标与内置告警

集群级 Gauge 指标通过共享 Informer 事件 O(1) 增量维护，采用分桶过期索引并在释放读锁后无锁导出（十万级卷抓取仅微秒级、零 API Server 调用、零状态漂移；多副本 Leader Election 下仅主副本输出）。启动时通过显式 `metrics.Register` 预初始化全部 19 组 `voltrash_operations_total` 标签组合为 `0`，消除 Prometheus `increase()` 的首次事件盲区：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `voltrash_managed_volumes` | Gauge | `storageclass` | 当前受 `voltrash` 托管的 PV 数量 |
| `voltrash_trashed_volumes` | Gauge | `namespace`, `storageclass` | 当前处于回收站中的 PV 数量 |
| `voltrash_trashed_bytes` | Gauge | `namespace`, `storageclass` | 当前回收站 PV 占用的总存储字节数 |
| `voltrash_orphan_trashed_volumes` | Gauge | `storageclass` | 无活跃合法视图的孤儿回收站 PV 数量（与 `kubectl voltrash list --orphans` 同源判定） |
| `voltrash_orphan_trashed_bytes` | Gauge | `storageclass` | 孤儿回收站 PV 占用的总存储字节数 |
| `voltrash_overdue_trashed_volumes` | Gauge | `storageclass` | 已到达或超过 `expire-at` 尚未完成清理的逾期回收站 PV 数量 |
| `voltrash_expiring_soon_volumes` | Gauge | `storageclass` | 剩余保留时间处于 `(0, --expiring-soon-threshold]` 窗口内的临期回收站 PV 数量 |
| `voltrash_expiry_paused` | Gauge | 无 | 自动到期回收是否处于暂停状态（`1` 表示 `--pause-expiry=true`，`0` 表示正常） |
| `voltrash_trashed_volume_objects` | Gauge | `phase` | 按 `status.phase` 统计的 `TrashedVolume` 数量 |
| `voltrash_operations_total` | Counter | `operation`, `result` | 生命周期操作计数（`operation` 含 `protect`/`unprotect`/`trash`/`restore`/`extend`/`purge`/`expire`/`retention`/`quota`；`result` 含 `success`/`started`/`conflict`/`invalid`/`rejected`/`disabled`/`capped`/`exceeded`/`evicted`） |

启用 `metrics.prometheusRule.enabled=true` 时，Chart 自动安装以下 5 条告警规则：

| 告警名称 | 触发表达式 | 持续时间 | 说明 |
| --- | --- | --- | --- |
| `VoltrashOverdueTrashedVolumes` | `sum(voltrash_overdue_trashed_volumes) > 0 and on() max(voltrash_expiry_paused) == 0` | `overdueFor`（默认 `30m`） | 自动到期启用期间存在逾期未回收的卷（暂停到期时自动抑制，避免重复告警） |
| `VoltrashExpiryPaused` | `max(voltrash_expiry_paused) == 1` | `pausedFor`（默认 `2h`） | 自动到期已长时间暂停，提醒维护结束后及时恢复 |
| `VoltrashOrphanTrashedVolumes` | `sum(voltrash_orphan_trashed_volumes) > 0` | `orphanFor`（默认 `1h`） | 存在无活跃视图的孤儿回收站 PV，可使用 `kubectl voltrash list --orphans` 排查 |
| `VoltrashRestoreInvalidSpike` | `increase(voltrash_operations_total{operation=~"restore\|purge\|extend",result="invalid"}[15m]) > 0` | 立即 | 出现归属/UID/元数据校验拒绝的恢复、清空或延期请求，提示排查越权或伪造视图 |
| `VoltrashQuotaExceeded` | `increase(voltrash_operations_total{operation="quota",result=~"exceeded\|evicted"}[15m]) > 0` | 立即 | 命名空间触发回收站配额超限或驱逐，提示评估配额与存储压力 |

启用 HTTPS 指标鉴权时，Chart 会额外创建 `<fullname>-metrics-reader` ClusterRole（授予 `nonResourceURLs: ["/metrics"]` 的 `get` 权限），将其绑定到 Prometheus 的 ServiceAccount 即可安全抓取。若集群未安装 Prometheus Operator，保持 `serviceMonitor.enabled=false` 与 `prometheusRule.enabled=false` 即可独立运行。

## 安装与使用 `kubectl-voltrash` CLI

可从 [GitHub Releases](https://github.com/scclabs/voltrash/releases) 下载对应平台（`linux`/`darwin`、`amd64`/`arm64`）预编译归档并校验 `checksums.txt`，或从源码构建：

```bash
make build-cli
install -m 0755 bin/kubectl-voltrash /usr/local/bin/kubectl-voltrash
kubectl voltrash version
```

- **租户命令**（`list`、`restore`、`extend`、`purge`、`hard-delete`）：复用当前 kubeconfig 的命名空间级 `TrashedVolume` / `PersistentVolumeClaim` 权限（`hard-delete` 需 `get`/`watch` 对应 PV 以安全等待取消托管；若租户无 PV 读权限，CLI 会在确认前提示并提供命名空间手工打 `trash=skip` 回退命令）。
- **集群管理员命令**（`list --orphans`、`recover-orphan`）：需要集群级 `PersistentVolume`（`get`/`list`/`watch`/`patch`）、`Namespace`（`get`/`list`）、`TrashedVolume`（`get`/`list`）及目标命名空间 `PersistentVolumeClaim`（`get`/`create`/`delete`）权限。

## RBAC 最小权限

- **控制器权限**：
  - `PersistentVolume`：读取与 Patch（`get`/`list`/`watch`/`patch`，**无 `create`/`update`/`delete` 权限**）
  - `PersistentVolumeClaim`：读取、创建与删除（`get`/`list`/`watch`/`create`/`delete`，**无 `update`/`patch` 权限**；Informer 仅通过服务端标签选择器 `voltrash.scclabs.dev/trash=skip` Watch 跳过卷）
  - `TrashedVolume`：读取与创建/删除（`get`/`list`/`watch`/`create`/`delete`，**无 `spec` 的 `update`/`patch` 权限**）
  - `TrashedVolume/status`：仅 `get`/`patch`（无 `update` 权限，仅用于最小状态 Patch）
  - `Event`（`events.k8s.io`）：创建与 Patch（`create`/`patch`）
  - `StorageClass`（`storage.k8s.io`）：只读元数据（`get`/`list`/`watch`）
  - `Namespace`：只读元数据（`get`/`list`/`watch`）
  - `TokenReview` / `SubjectAccessReview`：仅在 `metrics.enabled && metrics.secure` 时授予 `create`（用于保护 `/metrics` 端点）
  - Leader 选举（开启时，命名空间级 Role）：`coordination.k8s.io/leases` 的 `create` 以及限定 `resourceNames: ["voltrash.scclabs.dev"]` 的 `get`/`update`/`patch`，加本命名空间 `events`（`create`/`patch`）
- **租户 RBAC（由外部配置）**：`voltrash` 保持精简算子定位，Chart 与 Kustomize 清单仅安装控制器与指标所需的最小 RBAC，**不内置**租户角色或聚合 `ClusterRole`。集群管理员或上层多租户平台应按需在外部为租户授予命名空间级权限（例如通过自定义 `Role`/`RoleBinding` 或外部聚合 `ClusterRole`）：
  - 只读租户（如 `view`）：授予 `voltrash.scclabs.dev/trashedvolumes` 的 `get`/`list`/`watch`
  - 自助操作租户（如 `edit` / `admin`）：额外授予 `patch`/`update`（用于触发 `spec.restore`、`spec.restoreLabels`/`restoreAnnotations`、`spec.extendUntil`、`spec.purge`）；**不建议授予 `create`、`delete` 及 `trashedvolumes/status` 写权限**

## 卸载与彻底清理

`helm uninstall` 不会删除 `TrashedVolume` CRD（位于 `charts/voltrash/crds/`），已托管的 PV 也会继续保持 `Retain`。若需彻底卸载并还原所有托管 PV 的回收策略，请在确认**所有 `Released` 状态的回收站卷均可立即销毁**后再按顺序执行：

```bash
# 1. 先卸载 voltrash 控制器（防止运行中的 ProtectReconciler 将 Bound PV 重新改为 Retain）
helm uninstall voltrash -n voltrash-system

# 2. 还原全部托管 PV 的回收策略并移除 voltrash 标记（兼容 macOS 与 Linux）
for pv in $(kubectl get pv -l voltrash.scclabs.dev/managed=true -o name); do
  kubectl patch "$pv" --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"},"metadata":{"labels":{"voltrash.scclabs.dev/managed":null,"voltrash.scclabs.dev/trash":null},"annotations":{"voltrash.scclabs.dev/original-reclaim-policy":null,"voltrash.scclabs.dev/trashed-at":null,"voltrash.scclabs.dev/expire-at":null,"voltrash.scclabs.dev/trashed-volume":null,"voltrash.scclabs.dev/trashed-volume-uid":null,"voltrash.scclabs.dev/namespace-uid":null,"voltrash.scclabs.dev/claim-uid":null,"voltrash.scclabs.dev/purging":null}}}'
done

# 3. 清理残留 TrashedVolume 并（可选）删除 CRD
kubectl delete trashedvolumes --all -A
kubectl delete crd trashedvolumes.voltrash.scclabs.dev
```
