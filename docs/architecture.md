# 架构与工作原理

## 生命周期概览

```text
Bound PVC（原回收策略 Delete）
  │
  ▼ ProtectReconciler：将 PV 改为 Retain，写 managed=true 与 original-reclaim-policy=Delete
托管 PV（Bound）
  │
  ▼ 用户执行 kubectl delete pvc / helm uninstall / GitOps Prune / kubectl delete ns
  │ （若有 Pod 挂载，Kubernetes 原生 kubernetes.io/pvc-protection 等待 Pod 结束）
PV 进入 Released
  │
  ▼ TrashReconciler：写入 trashed-at / expire-at / claim-uid，创建 TrashedVolume（仅一次）
回收站中（TrashedVolume）
  ├──► 租户设置 spec.restore=true
  │      └─► 校正 PV claimRef → 重建 PVC → Bound → 清理回收站标记并删除 TrashedVolume（PV 保持 Retain 托管）
  └──► 到达 expire-at（未进入恢复流程）
         └─► 前置条件删除 TrashedVolume → 将 PV 还原为 Delete 并移除托管标记 → 原生 PV 控制器与 CSI 回收销毁
```

## 四阶段行为

1. **自动托管（Protect）**：当 PVC 处于 `Bound` 状态且底层 PV 原回收策略为 `Delete` 时，`ProtectReconciler` 将 PV 的 `persistentVolumeReclaimPolicy` 改为 `Retain`，并写入托管标签 `voltrash.scclabs.dev/managed=true`、注解 `voltrash.scclabs.dev/original-reclaim-policy=Delete` 与 `voltrash.scclabs.dev/namespace-uid`。静态 `Retain` 卷保持原生行为，不会被托管。
2. **原生删除入站（Trash）**：PVC 被删除后（若有 Pod 挂载，由原生 `kubernetes.io/pvc-protection` 等待 Pod 结束），原 PVC 名称立即释放，底层 PV 变为 `Released`。`TrashReconciler` 为其写入 `voltrash.scclabs.dev/trash=true`、`trashed-at`、`expire-at` 与 `claim-uid`，并在原命名空间（存在且未处于删除中，且 UID 与 `namespace-uid` 一致时）**仅创建一次**对应的 `TrashedVolume` 记录（同时写入 `voltrash.scclabs.dev/trashed-volume` 注解）。
3. **租户自助恢复（Restore）**：租户通过聚合 RBAC（自动聚合至内置 `view`/`edit`/`admin` 角色）查看与恢复本命名空间的 `TrashedVolume`。设置 `spec.restore=true` 后，控制器校正 PV `claimRef` 并重建 PVC（设 `volumeName=pv.Name` 与 `restored-from=<tv.Name>`）；PVC 进入 `Bound` 后清理回收站标记并删除 `TrashedVolume`，PV 继续保持 `Retain` 托管以便后续再次受到保护。若恢复途中 `TrashedVolume` 被删除且 PV 处于 `Available`，控制器将 `claimRef.UID` 改回 `claim-uid` 使 PV 重新变为 `Released`。
4. **到期自动回收（Expire）**：到达 `expire-at` 且未进入恢复流程时，控制器先将 `Released` PV 的回收策略还原为原策略（`Delete`）并移除托管与回收站标记（同时以前置条件删除 `TrashedVolume`），由集群 PV 控制器与 CSI 驱动自动销毁底层存储与 PV。即便整个命名空间被误删，集群级 PV 仍会保留至到期并自动回收，不留孤儿盘。

## 安全不变式

- **绝不直接删除 PV 或调用存储接口**：控制器对 `PersistentVolume` 没有 `delete` RBAC 权限，一切清理均通过乐观并发（`MergeFrom` + `ResourceVersion`）将 `Released` PV 还原为 `Delete` 后交由原生 PV 控制器与 CSI 完成。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，无需额外的 Pod Watch 或准入策略。
- **一次性视图与防越权恢复**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume` 并记录 `namespace-uid` 与 `trashed-volume-uid`；恢复时双重校验命名空间 UID 与视图 UID，若命名空间被删后重建同名命名空间（UID 不同）或伪造替换 `TrashedVolume`，一律拒绝恢复；重建 PVC 规格直接取自权威 `PV.Spec`，防止规格伪造。
- **单向恢复**：`TrashedVolume.spec.restore` 一经设为 `true` 不可回退（CEL 校验），且恢复中的卷不会被到期清理误删。
- **前置条件安全删除**：删除 `TrashedVolume` 或旧版兼容 `trash=true` PVC 时均携带 UID 与 ResourceVersion 前置条件。
- **故障安全**：控制器宕机、升级或被卸载时，托管 PV 保持 `Retain`，不会阻塞任何 PVC 或 Namespace 的删除，也不会误删数据。

## 保留期解析顺序

入站时若 PV 上尚未有 `voltrash.scclabs.dev/expire-at`，控制器按以下顺序解析保留时长：

1. 通过 `claimRef.Namespace` 对应命名空间上的 `workspace.scclabs.dev/name`（或兼容旧标签 `workspace.scclabs.dev/project`）定位 `Workspace`（`workspace.scclabs.dev/v1alpha1`），读取 `spec.trashRetention`。
2. 若未配置或命名空间已不存在，则读取 `--platform-namespace` 命名空间（Chart 默认随 `.Release.Namespace`）下 ConfigMap `workspace-platform` 中 `config.yaml` 的 `trashRetention` 字段。
3. 若仍未配置，则默认回退 `7d`（168 小时）。

控制器仅从平台配置读取 `trashRetention`，忽略其他无关字段。
