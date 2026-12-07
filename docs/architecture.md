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
  │      └─► 校正 PV claimRef → 重建 PVC → Bound → 前置条件删除 TrashedVolume → 清理回收站标记（PV 保持 Retain 托管）
  └──► 到达 expire-at（未进入恢复流程）
         └─► 前置条件删除 TrashedVolume → 将 PV 还原为 Delete 并移除托管标记 → 原生 PV 控制器与 CSI 回收销毁
```

## 四阶段行为

1. **自动托管（Protect）**：当动态持久卷处于 `Bound` 状态且原回收策略为 `Delete` 时，`ProtectReconciler` 将 PV 的 `persistentVolumeReclaimPolicy` 改为 `Retain`，并写入托管标签 `voltrash.scclabs.dev/managed=true`、注解 `voltrash.scclabs.dev/original-reclaim-policy=Delete` 与 `voltrash.scclabs.dev/namespace-uid`。静态 `Retain` 卷保持原生行为，不会被托管。控制器仅对携带 `voltrash.scclabs.dev/trash=skip` 标签的 PVC 建立服务端过滤的元数据 Watch，并在 `Bound` 阶段通过 PV 字段索引完成 O(1) 跳过/恢复托管切换。
2. **原生删除入站（Trash）**：PVC 被删除后（若有 Pod 挂载，由原生 `kubernetes.io/pvc-protection` 等待 Pod 结束），原 PVC 名称立即释放，底层 PV 变为 `Released`。`TrashReconciler` 通过单次乐观并发 JSON Merge Patch 写入 `voltrash.scclabs.dev/trash=true`、`trashed-at`、`expire-at` 与 `claim-uid`，并在原命名空间（存在、未处于删除中且 UID 与 `namespace-uid` 一致时）**仅创建一次**对应的 `TrashedVolume` 记录（同时写入 `voltrash.scclabs.dev/trashed-volume` 与 `voltrash.scclabs.dev/trashed-volume-uid` 注解）。
3. **租户自助恢复（Restore）**：租户通过聚合 RBAC（自动聚合至内置 `view`/`edit`/`admin` 角色）查看与恢复本命名空间的 `TrashedVolume`。设置 `spec.restore=true` 后，控制器校正 PV `claimRef` 并重建 PVC（设 `volumeName=pv.Name` 与 `restored-from=<tv.Name>`）；若目标 PVC 名称已被占用则发出 `RestoreConflict` Warning Event 并以指数退避重试，直至冲突 PVC 被删除或租户修改 `spec.restoreClaimName`（立即触发）；PVC 进入 `Bound` 后先以前置条件删除 `TrashedVolume` 再清理回收站标记，PV 继续保持 `Retain` 托管以便后续再次受到保护（若恢复完成时命名空间已标记 `trash=skip`，`ProtectReconciler` 随即取消托管）。若恢复途中 `TrashedVolume` 消失，无论 PV 处于 `Available` 还是 `Released` 状态，只要其 `claimRef.UID` 已被清空，控制器都会立即将 `claimRef.UID` 锁回原 `claim-uid`（或哨兵 UID），防止被其他 PVC 或重建命名空间误绑定。
4. **到期自动回收（Expire）**：到达 `expire-at` 且未进入恢复流程时，控制器**先**携带 UID 与 ResourceVersion 前置条件删除 `TrashedVolume`（确保与并发 `spec.restore=true` 冲突时中止清理），再以乐观并发将 `Released` PV 的回收策略还原为原策略（`Delete`）并移除托管与回收站标记，由集群 PV 控制器与 CSI 驱动自动销毁底层存储与 PV。即便整个命名空间被误删，集群级 PV 仍会保留至到期并自动回收，不留孤儿盘。

## 安全不变式

- **绝不直接删除 PV 或调用存储接口**：控制器对 `PersistentVolume` 仅有 `get`/`list`/`watch`/`patch` 权限（无 `create`/`update`/`delete`），一切修改与清理均通过携带 `resourceVersion` 乐观并发锁的最小 JSON Merge Patch 完成，释放底层存储交由原生 PV 控制器与 CSI 执行。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，无需额外的 Pod Watch 或准入策略。
- **一次性视图与防越权恢复**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume` 并记录 `namespace-uid` 与 `trashed-volume-uid`；恢复校验遵循默认拒绝（fail-closed）原则，严格比对命名空间 UID 与非空视图 UID（缺失或哨兵 UID 一律拒绝），若命名空间被删后重建同名命名空间或伪造/抢注 `TrashedVolume`，一律拒绝恢复并发出 `RestoreInvalid` Warning Event；重建 PVC 规格直接取自权威 `PV.Spec`，防止规格伪造。
- **单向恢复**：`TrashedVolume.spec.restore` 一经设为 `true` 不可回退（CEL 校验），且恢复中的卷不会被到期清理误删。
- **前置条件安全删除**：删除 `TrashedVolume` 或改名恢复产生的旧未绑定 PVC 时均携带 UID 与 ResourceVersion 前置条件；若旧 PVC 并发绑定产生冲突则中止改名覆盖。
- **故障安全**：控制器宕机、升级或被卸载时，托管 PV 保持 `Retain`，不会阻塞任何 PVC 或 Namespace 的删除，也不会误删数据。

## 保留期解析顺序

入站时若 PV 上尚未有 `voltrash.scclabs.dev/expire-at`，控制器按以下顺序解析保留时长：

1. 读取 `claimRef.Namespace` 对应 Namespace 的 `voltrash.scclabs.dev/retention` 注解（支持 Go duration 如 `168h`、`30m` 与天单位如 `7d`、`1d12h`，需为正值）。
2. 若未配置、值非法或命名空间已不存在，则回退 Manager 的 `--default-retention` 参数（默认 `168h`，即 7 天）。

上层多租户平台只需将租户级保留期同步渲染到对应 Namespace 的 `voltrash.scclabs.dev/retention` 注解，即可实现差异化保留期，无需 `voltrash` 感知外部平台 CRD 或 ConfigMap。
