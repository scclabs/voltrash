# 部署、权限与卸载

## Helm 安装

```bash
helm upgrade --install voltrash oci://ghcr.io/scclabs/charts/voltrash \
  --version 0.5.1 \
  --namespace voltrash-system --create-namespace \
  --set defaultRetention=168h
```

`voltrash` 无任何外部 CRD 或 ConfigMap 依赖，开箱即用。若需为特定命名空间定制保留期，直接在该命名空间设置 `voltrash.scclabs.dev/retention` 注解（例如 `72h`、`7d`）。

### Chart 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` / `tag` / `pullPolicy` | `ghcr.io/scclabs/voltrash` / Chart `appVersion` / `IfNotPresent` | 控制器镜像配置 |
| `replicas` | `1` | 控制器副本数 |
| `leaderElection` | `false` | 多副本部署时启用 Leader 选举（ID `voltrash.scclabs.dev`）；为 `false` 时 Deployment 使用 `Recreate` 策略，为 `true` 时使用默认 `RollingUpdate` |
| `defaultRetention` | `168h` | 全局默认回收站保留时长（支持如 `168h`、`7d`、`1d12h`） |
| `rbac.aggregateToDefaultRoles` | `true` | 是否安装自动聚合到内置 `view`/`edit`/`admin` 的租户 ClusterRole |
| `extraArgs` | `[]` | 追加传给 manager 的命令行参数 |
| `resources` | requests `10m`/`32Mi`，limits `128Mi` | 控制器资源配置 |
| `imagePullSecrets` / `nodeSelector` / `tolerations` / `affinity` | 空 | Pod 调度与拉取凭证配置 |
| `podAnnotations` / `podLabels` | `{}` | 自定义 Pod 注解与标签 |

### Manager 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | `:8443` HTTPS / `:8080` HTTP / `0` 关闭 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` 地址 |
| `--default-retention` | `168h` | 全局默认回收站保留时长（支持 Go duration 与天单位如 `7d`、`1d12h`，需为正值） |
| `--leader-elect` | `false` | 开启 Leader 选举 |
| `--metrics-secure` | `true` | metrics 端点使用 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 是否对 metrics 服务开启 HTTP/2 |
| `--kube-api-qps` | `50` | 控制器客户端访问 API Server 的持续 QPS 上限 |
| `--kube-api-burst` | `100` | 控制器客户端访问 API Server 的突发 Burst 上限 |
| `--max-concurrent-reconciles` | `8` | 每个控制器的最大并发 Reconcile 协程数 |

## RBAC 最小权限

- **控制器权限**：
  - `PersistentVolume`：读取与 Patch（`get`/`list`/`watch`/`patch`，**无 `create`/`update`/`delete` 权限**）
  - `PersistentVolumeClaim`：读写与创建/删除（`get`/`list`/`watch`/`create`/`delete`；Informer 仅通过服务端标签选择器 `voltrash.scclabs.dev/trash=skip` Watch 跳过卷元数据）
  - `TrashedVolume`：读取与创建/删除（`get`/`list`/`watch`/`create`/`delete`，**无 `update`/`patch` 权限**）
  - `Event`（`events.k8s.io`）：创建与 Patch（`create`/`patch`）
  - `Namespace`：只读元数据（`get`/`list`/`watch`，读取 UID、`trash=skip` 标签与 `retention` 注解）
  - Leader 选举（开启时，命名空间级 Role）：`coordination.k8s.io/leases`（`get`/`create`/`update`/`patch`，无 `list`/`watch`/`delete`）与本命名空间 `events`（`create`/`patch`）
- **租户聚合角色**（`rbac.aggregateToDefaultRoles=true` 时启用）：Chart 安装聚合 ClusterRole，自动聚合至内置 `view`/`edit`/`admin` 角色：
  - `view`：`trashedvolumes` 只读（`get`/`list`/`watch`）
  - `edit` / `admin`：额外授予 `patch`/`update`（用于设置 `spec.restore=true`）；**不授予 `create` 和 `delete`**

## 卸载与彻底清理

`helm uninstall` 不会删除 `TrashedVolume` CRD（位于 `charts/voltrash/crds/`），已托管的 PV 也会继续保持 `Retain`。若需彻底卸载并还原所有托管 PV 的回收策略，请在确认**所有 `Released` 状态的回收站卷均可立即销毁**后再执行：

```bash
kubectl get pv -l voltrash.scclabs.dev/managed=true -o name | xargs -r -I{} \
  kubectl patch {} --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"},"metadata":{"labels":{"voltrash.scclabs.dev/managed":null,"voltrash.scclabs.dev/trash":null},"annotations":{"voltrash.scclabs.dev/original-reclaim-policy":null,"voltrash.scclabs.dev/trashed-at":null,"voltrash.scclabs.dev/expire-at":null,"voltrash.scclabs.dev/trashed-volume":null,"voltrash.scclabs.dev/trashed-volume-uid":null,"voltrash.scclabs.dev/namespace-uid":null,"voltrash.scclabs.dev/claim-uid":null}}}'
```
