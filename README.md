# voltrash

Kubernetes 存储回收站算子，通过提前将动态持久卷（PV）托管为 `Retain` 实现原生删除保护。用户直接使用 `kubectl delete pvc`、`helm uninstall`、GitOps Prune 甚至 `kubectl delete ns` 时，数据均自动进入回收站，并在命名空间内生成 `TrashedVolume`（简称 `vt`）供自助恢复；到期后自动恢复为 `Delete` 策略交由 CSI 清理释放空间。

## 工作原理

1. **自动托管（Protect）**：当 PVC 处于 `Bound` 状态且底层 PV 原回收策略为 `Delete` 时，控制器将 PV 的 `persistentVolumeReclaimPolicy` 改为 `Retain`，并写入托管标签 `voltrash.scclabs.dev/managed=true` 与注解 `voltrash.scclabs.dev/original-reclaim-policy=Delete`。静态 `Retain` 卷保持原生行为，不会被托管。
2. **原生删除入站（Trash）**：PVC 被删除（若有 Pod 挂载，由 Kubernetes 原生 `kubernetes.io/pvc-protection` 等待 Pod 结束）后，原 PVC 名称立即释放，底层 PV 自然变为 `Released`。控制器为其打上 `voltrash.scclabs.dev/trash=true`、`trashed-at` 与 `expire-at`，并在原命名空间（存在且未处于删除中时）**仅创建一次**对应的 `TrashedVolume` 记录。
3. **租户自助恢复（Restore）**：租户通过聚合 RBAC（自动聚合至内置 `view`/`edit`/`admin` 角色）即可查看与恢复本命名空间的 `TrashedVolume`。设置 `spec.restore=true` 后，控制器自动校正 PV `claimRef` 并重建 PVC 重新绑定；绑定完成后清理回收站标记并删除 `TrashedVolume`，PV 继续保持 `Retain` 托管。
4. **到期自动回收（Expire）**：到达 `expire-at` 且未进入恢复流程时，控制器先以前置条件删除 `TrashedVolume`，再将 `Released` PV 的回收策略还原为原策略（`Delete`）并移除托管标记，由集群 PV 控制器与 CSI 驱动自动销毁底层存储与 PV。即便整个命名空间被误删，集群级 PV 仍会保留至到期并自动回收，不留孤儿盘。

### 常用操作

```bash
# 查看当前命名空间回收站
kubectl get vt

# 原名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'

# 原名已被占用时改名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old"}}'

# 跳过回收站直接硬删某个 PVC（给 PVC 或整个 Namespace 打标，待 PV 回收策略还原为 Delete 后再删）
kubectl label pvc <name> voltrash.scclabs.dev/trash=skip
```

### 元数据约定

| 位置 | Key | 含义 |
| --- | --- | --- |
| PVC / Namespace Label | `voltrash.scclabs.dev/trash=skip` | 跳过回收站：将托管 PV 恢复为原回收策略并取消托管 |
| PVC Label | `voltrash.scclabs.dev/trash=true` | 旧版兼容：将 PVC 上的 `expire-at`/`trashed-at` 复制到 PV 后删除 PVC |
| PV Label | `voltrash.scclabs.dev/managed=true` | 该 PV 由 `voltrash` 托管（已从 `Delete` 改为 `Retain`） |
| PV Label | `voltrash.scclabs.dev/trash=true` | 该 PV 处于回收站中 |
| PV Annotation | `voltrash.scclabs.dev/original-reclaim-policy` | 托管前的回收策略 |
| PV Annotation | `voltrash.scclabs.dev/trashed-at` / `expire-at` | 进入回收站时间与过期时间（RFC3339） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume` | 已创建的 `TrashedVolume` 名称（用于确保仅创建一次） |
| PV Annotation | `voltrash.scclabs.dev/namespace-uid` | 托管时 PVC 所在命名空间的 UID；命名空间删后重建（UID 不同）时不创建 `TrashedVolume`，防止越权 |
| PV Annotation | `voltrash.scclabs.dev/claim-uid` | 被删除 PVC 的 UID；恢复中途 `TrashedVolume` 消失时，用于把 PV 退回 `Released` |
| PVC Annotation | `voltrash.scclabs.dev/restored-from` | 恢复重建出的 PVC 幂等标识 |

### 保留期解析机制

当所属 `Workspace` 显式配置了 `spec.trashRetention` 时优先采用该值，否则回退平台全局默认值：

- 通过 `claimRef.Namespace` 对应命名空间上的 `workspace.scclabs.dev/name`（或兼容 `workspace.scclabs.dev/project`）标签定位 `Workspace`（`workspace.scclabs.dev/v1alpha1`），读取 `spec.trashRetention`。
- 平台默认值来自 `--platform-namespace` 命名空间（Chart 默认随 `.Release.Namespace`）下的 ConfigMap `workspace-platform` 中 `config.yaml` 的 `trashRetention` 字段；命名空间已不存在或未配置时默认回退平台值 / `7d`。

控制器仅从平台配置读取 `trashRetention`，忽略其他无关字段。

### 注意事项与行为边界

- **恢复后的 PVC 元数据**：恢复所需规格（容量、`storageClassName`、`accessModes`、`volumeMode`）均来自底层 PV，重建出的 PVC 不保留原 PVC 的自定义 labels 与 annotations。
- **配额影响**：`Released` 状态的 PV 不计入命名空间 `ResourceQuota`，回收站中的卷不占用 PVC 存储配额。
- **已知窗口期**：新建 PV 从绑定到被控制器标记托管之间存在短暂窗口，期间删除仍会按原策略硬删；打 `trash=skip` 与立即删除并存时若产生竞争，数据仍会偏向安全方向进入回收站。
- **故障安全**：控制器宕机、升级或被卸载时，托管 PV 保持 `Retain`，不会阻塞任何 PVC 或 Namespace 的删除，也不会误删数据。
- **从 0.4.x 升级（破坏性变更）**：存量带 `voltrash.scclabs.dev/trash=true` 标签的 PVC 会自动保留原 `expire-at` 并迁入新流程；但恢复方式由「移除 PVC 标签」变更为设置 `TrashedVolume.spec.restore=true`，上层平台需同步适配。

## 安装部署

```bash
helm install voltrash oci://ghcr.io/scclabs/charts/voltrash --version 0.5.0 \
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

控制器仅需最小权限：对 `PersistentVolume` 的读写权限（**无 `delete` 权限**）、对 `PersistentVolumeClaim` 与 `TrashedVolume` 的管理权限、对 `Event` 的创建权限、对 `Namespace` 与 `Workspace` 的只读权限，以及对平台 ConfigMap 的单对象只读权限。Chart 同时安装聚合 ClusterRole，使命名空间 `view`/`edit`/`admin` 角色自动获得查看与恢复 `TrashedVolume` 的权限（不授予 `create`/`delete`）。

### 卸载

`helm uninstall` 不会删除 `TrashedVolume` CRD，已托管的 PV 也会继续保持 `Retain`。若需彻底卸载并还原所有托管 PV 的回收策略，请在确认**所有 `Released` 状态的回收站卷均可立即销毁**后再执行：

```bash
kubectl get pv -l voltrash.scclabs.dev/managed=true -o name | xargs -r -I{} \
  kubectl patch {} --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"},"metadata":{"labels":{"voltrash.scclabs.dev/managed":null,"voltrash.scclabs.dev/trash":null},"annotations":{"voltrash.scclabs.dev/original-reclaim-policy":null,"voltrash.scclabs.dev/trashed-at":null,"voltrash.scclabs.dev/expire-at":null,"voltrash.scclabs.dev/trashed-volume":null,"voltrash.scclabs.dev/namespace-uid":null,"voltrash.scclabs.dev/claim-uid":null}}}'
```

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
