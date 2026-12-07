# 架构与工作原理

## 生命周期概览

```text
Bound PVC（原回收策略 Delete）
  │
  ▼ ProtectReconciler：校验 StorageClass / Namespace / PVC 保护范围与 trash=skip
  │ 将命中范围的 PV 改为 Retain，写 managed=true、original-reclaim-policy=Delete 与 namespace-uid
托管 PV（Bound）
  │
  ▼ 用户执行 kubectl delete pvc / helm uninstall / GitOps Prune / kubectl delete ns
  │ （若有 Pod 挂载，Kubernetes 原生 kubernetes.io/pvc-protection 等待 Pod 结束）
PV 进入 Released
  │
  ▼ TrashReconciler：评估单命名空间配额（skip / evict-oldest）与三级保留期（≤ --max-retention）
  │ 写入 trashed-at / expire-at / claim-uid，创建带检索标签的 TrashedVolume（仅一次）
回收站中（TrashedVolume，status.phase=Trashed）
  ├──► 进入 --expiring-soon-threshold 窗口（未暂停到期）
  │      └─► 设置 ExpiringSoon=True Condition 并发出一次 ExpiringSoon Warning Event
  ├──► 租户设置 spec.restore=true（可选 restoreClaimName / restoreLabels / restoreAnnotations）
  │      └─► 校正 PV claimRef → 重建 PVC（注入受控元数据）→ Bound → 前置条件删除 TrashedVolume → 清理回收站标记（PV 保持 Retain 托管）
  ├──► 租户设置 spec.extendUntil（≤ trashedAt + max(--max-retention, --default-retention)）
  │      └─► 单调更新 PV expire-at → 同步 status.expireAt 与 RetentionExtended Condition
  ├──► 租户设置 spec.purge=true（需 --allow-purge=true 且 Namespace allow-purge 未禁用）
  │      └─► PV expire-at 落盘为当前时间 → 前置条件删除 TrashedVolume → 还原 Delete 并移除标记 → CSI 销毁
  └──► 到达 expire-at（未进入恢复流程）
         ├──► 若 --pause-expiry=true：跳过自动回收，保持 Phase=Trashed 并标记 ExpiryPaused=True
         └──► 否则：前置条件删除 TrashedVolume → 将 PV 还原为 Delete 并移除托管标记 → 原生 PV 控制器与 CSI 回收销毁
```

## 生命周期行为

1. **自动托管与保护范围过滤（Protect）**：当动态持久卷处于 `Bound` 状态且原回收策略为 `Delete` 时，`ProtectReconciler` 先评估保护范围策略；命中保护范围的 PV 会被改为 `Retain`，并写入托管标签 `voltrash.scclabs.dev/managed=true`、注解 `voltrash.scclabs.dev/original-reclaim-policy=Delete` 与 `voltrash.scclabs.dev/namespace-uid`，同时发送 `Protected` Event。静态 `Retain` 卷保持原生行为，不会被托管。
   - **跳过与取消托管条件**：满足以下任意条件时，`ProtectReconciler` 跳过托管（若已托管且仍处于 `Bound`，则自动取消托管并还原原回收策略、发送 `Unprotected` Event）：
     - StorageClass 命中 `--exclude-storage-classes`，或配置了 `--include-storage-classes` 但不在其中（黑名单优先于白名单）；
     - StorageClass 带有 `voltrash.scclabs.dev/trash=skip` 标签；
     - 所属 Namespace 命中 `--exclude-namespaces`；
     - 配置了 `--namespace-selector` 但所属 Namespace 不匹配该标签选择器；
     - 所属 Namespace 或 PVC 带有 `voltrash.scclabs.dev/trash=skip` 标签。
   - **低内存 Informer 裁剪**：控制器仅对携带 `voltrash.scclabs.dev/trash=skip` 标签的 PVC 建立服务端过滤的元数据 Watch；对 `StorageClass` 使用元数据专用 Informer（仅保留 `voltrash.scclabs.dev/trash=skip` 标签与 `voltrash.scclabs.dev/retention` 注解）并借助 PV 字段索引 `IndexPVByStorageClass` 在 `StorageClass` 切换 `trash=skip` 时 O(1) 触发关联 PV 重协调；对 `Namespace` 仅在配置了 `--namespace-selector` 时保留所需标签（否则仍裁剪至仅保留 `trash=skip`）并保留 `retention`、`allow-purge`、`max-trashed-volumes`、`max-trashed-bytes` 注解。
2. **原生删除入站与配额护栏（Trash）**：PVC 被删除后（若有 Pod 挂载，由原生 `kubernetes.io/pvc-protection` 等待 Pod 结束），原 PVC 名称立即释放，底层 PV 变为 `Released`。在尚未打上 `voltrash.scclabs.dev/trash=true` 的首次入站阶段：
   - **单命名空间回收站配额检查**：通过 PV 字段索引 `IndexPVByTrashedNamespace` O(1) 统计该命名空间当前回收站卷数与总字节数（无需全集群扫描），按全局参数与 Namespace 注解取较严上限后评估：
     - 策略 `skip`（默认）：超限时记录 `TrashQuotaExceeded` Warning Event 与 `voltrash_operations_total{operation="quota",result="exceeded"}`，直接将该新释放的 `Released` PV 还原为原回收策略（`Delete`）并移除托管标记，保全回收站内已有卷；
     - 策略 `evict-oldest`：在同命名空间查找未处于恢复流程的 `Released` 回收站 PV，按 `expire-at` 最早（并列按 `trashed-at`、再按 PV 名称）依次驱逐清理（发送 `TrashQuotaEvicted` Event 与 `operation="quota",result="evicted"`）直至腾出空间后再入站；若所有已有卷均在恢复中或单卷容量已超过配额上限导致无法腾出空间，则安全降级为 `skip` 行为。
   - **原子入站与一次性视图**：配额通过后，`TrashReconciler` 按三级规则解析并按 `--max-retention` 截断保留期，通过单次乐观并发 JSON Merge Patch 写入 `voltrash.scclabs.dev/trash=true`、`trashed-at`、`expire-at` 与 `claim-uid`，并在原命名空间（存在、未处于删除中且 UID 与 `namespace-uid` 一致时）**仅创建一次**对应的 `TrashedVolume` 记录（附带 `voltrash.scclabs.dev/storageclass`、`voltrash.scclabs.dev/claim`、`voltrash.scclabs.dev/volume` 可检索标签，控制器自身缓存中仍裁剪标签以节省内存；同时在 PV 写入 `voltrash.scclabs.dev/trashed-volume` 与 `voltrash.scclabs.dev/trashed-volume-uid` 注解），同步 `status.phase=Trashed`、`status.expireAt` 并发送 `Trashed` Event。
3. **租户自助恢复（Restore）**：租户通过聚合 RBAC（自动聚合至内置 `view`/`edit`/`admin` 角色）查看与操作本命名空间的 `TrashedVolume`。设置 `spec.restore=true` 后，控制器校正 PV `claimRef` 并重建 PVC（设 `volumeName=pv.Name`，拷贝经 CEL 与控制器双重校验的 `spec.restoreLabels` / `spec.restoreAnnotations`，最后无条件写入 `voltrash.scclabs.dev/restored-from=<tv.Name>`），实时更新 `status.phase`（`Restoring` / `RestoreConflict`）；若目标 PVC 名称已被占用则发出 `RestoreConflict` Warning Event 并以指数退避重试，直至冲突 PVC 被删除或租户修改 `spec.restoreClaimName`（立即触发）；PVC 进入 `Bound` 后先以前置条件删除 `TrashedVolume` 再清理回收站标记（发送 `Restored` Event），PV 继续保持 `Retain` 托管以便后续再次受到保护（若恢复完成时所属范围已排除或标记 `trash=skip`，`ProtectReconciler` 随即取消托管）。若恢复途中 `TrashedVolume` 消失，无论 PV 处于 `Available` 还是 `Released` 状态，只要其 `claimRef.UID` 已被清空，控制器都会立即将 `claimRef.UID` 锁回原 `claim-uid`（或哨兵 UID），防止被其他 PVC 或重建命名空间误绑定。
4. **延长保留期（Extend）**：租户可通过 `spec.extendUntil` 将过期时间向后延长（仅允许单调延后，绝不缩短 PV 上已有的 `expire-at`），总保留时长受 `effectiveMax = max(--max-retention, --default-retention)`（`--max-retention` 默认 `720h`，`0` 表示不限制）严格约束（不会因入站时初始保留期被放大而突破上限）；超出上限时拒绝修改 PV 并记录 `ExtendRejected` Condition 与 Warning Event。集群管理员直接调整 PV 的 `voltrash.scclabs.dev/expire-at` 注解也会自动同步至 `TrashedVolume.status.expireAt`。
5. **临期预警、立即清空、暂停到期与到期回收（ExpiringSoon / Purge / Pause Expiry / Expire）**：
   - **临期预警**：当 `--expiring-soon-threshold > 0`（默认 `24h`）且未暂停到期时，剩余时间落入 `(0, threshold]` 区间会设置 `ExpiringSoon=True` Condition 并针对每个 `expireAt` 时间戳发送一次 `ExpiringSoon` Warning Event；尚未进入窗口时控制器将 `RequeueAfter` 精确对齐至 `expireAt - threshold - now`，确保窗口开启时准点触发预警。
   - **立即清空（Purge）**：需同时满足全局 `--allow-purge=true` 且所属 Namespace 未通过 `voltrash.scclabs.dev/allow-purge="false"` 禁用（若 Namespace 注解存在非法值，遵循 fail-closed 原则视为禁用并向 Namespace 发出 `InvalidAllowPurge` Warning Event）。允许时，控制器先将 PV 的 `expire-at` 落盘为当前时间（确保崩溃安全），再以前置条件删除 `TrashedVolume` 并将 `Released` PV 还原为原策略（`Delete`）并移除所有托管与回收站标记，由原生 PV 控制器与 CSI 立即销毁底层存储；被策略禁用时标记 `status.phase=PurgeDisabled`、发送 Warning Event 并继续按原 `expire-at` 到期清理。
   - **暂停到期（Pause Expiry）**：开启 `--pause-expiry=true` 时，控制器跳过到期自动回收（保护、入站、恢复、延期与策略允许下的显式 `spec.purge=true` 均继续生效），保持 `TrashedVolume.status.phase=Trashed` 并设置 `ExpiryPaused=True` Condition，同时暴露 `voltrash_expiry_paused=1` 指标；关闭后自动移除该 Condition 并恢复到期清理。
   - **到期回收（Expire）**：未进入恢复流程且未暂停到期时，到达 `expire-at` 会**先**携带 UID 与 ResourceVersion 前置条件删除 `TrashedVolume`（确保与并发 `spec.restore=true` 或 `spec.extendUntil` 冲突时中止清理），再以乐观并发还原为 `Delete` 并由 CSI 自动销毁；即便整个命名空间被误删，集群级 PV 仍会保留至到期并自动回收（集群管理员也可通过 `kubectl voltrash list --orphans` 与 `recover-orphan` 在到期前排查并安全找回）。

## 安全不变式

- **绝不直接删除 PV 或调用存储接口**：控制器对 `PersistentVolume` 仅有 `get`/`list`/`watch`/`patch` 权限（无 `create`/`update`/`delete`），对 `StorageClass` 与 `Namespace` 仅具只读元数据权限；一切修改与清理均通过携带 `resourceVersion` 乐观并发锁的最小 JSON Merge Patch 完成，释放底层存储交由原生 PV 控制器与 CSI 执行。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，无需额外的 Pod Watch 或准入策略。
- **一次性视图与防越权操作**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume` 并记录 `namespace-uid` 与 `trashed-volume-uid`；恢复、延期与立即清空校验均遵循默认拒绝（fail-closed）原则，严格比对命名空间 UID 与非空视图 UID（缺失或哨兵 UID 一律拒绝），若命名空间被删后重建同名命名空间或伪造/抢注 `TrashedVolume`，一律拒绝并发出 `RestoreInvalid` / `PurgeInvalid` Warning Event；重建 PVC 规格直接取自权威 `PV.Spec`，`spec.restoreLabels` / `spec.restoreAnnotations` 在 CRD CEL 与控制器侧双重禁止保留前缀（`voltrash.scclabs.dev/`、`kubernetes.io/`、`k8s.io/`、`pv.kubernetes.io/`、`volume.kubernetes.io/`、`volume.beta.kubernetes.io/`），防止元数据污染与策略绕过。
- **单向互斥动作、策略收紧与配额安全**：`TrashedVolume.spec.restore` 与 `spec.purge` 均单向不可回退且互斥（CEL 校验），恢复中的卷既不会被到期清理误删，也不会被 `evict-oldest` 配额策略驱逐；`spec.extendUntil` 绝不缩短现有过期时间并受 `--max-retention` 上限保护；Namespace 级 `allow-purge` 与配额注解只能收紧（不得突破）全局策略，非法 `allow-purge` 值默认拒绝；控制器对 `TrashedVolume` 仅拥有 `trashedvolumes/status` 写权限而无 `spec` 修改权限。
- **前置条件安全删除**：删除 `TrashedVolume` 或改名恢复产生的旧未绑定 PVC 时均携带 UID 与 ResourceVersion 前置条件；若旧 PVC 并发绑定产生冲突则中止改名覆盖。
- **故障安全**：控制器宕机、升级、开启 `--pause-expiry` 或被卸载时，托管 PV 保持 `Retain`，不会阻塞任何 PVC 或 Namespace 的删除，也不会误删数据。

## 保留期解析顺序

入站时若 PV 上尚未有 `voltrash.scclabs.dev/expire-at`，控制器按以下三级顺序解析保留时长：

1. **Namespace 级**：读取 `claimRef.Namespace` 对应 Namespace 的 `voltrash.scclabs.dev/retention` 注解（支持 Go duration 如 `168h`、`30m` 与天单位如 `7d`、`1d12h`，需为正值）。若注解值非法，记录日志并向该 Namespace 发送 `InvalidRetention` Warning Event（关联 PV），然后回退下一级。
2. **StorageClass 级**：若 Namespace 未配置、值非法或命名空间已不存在，读取 PV 所属 `StorageClass` 的 `voltrash.scclabs.dev/retention` 注解。若注解值非法，记录日志并向该 StorageClass 发送 `InvalidRetention` Warning Event（关联 PV），然后回退全局默认值。
3. **全局默认**：回退 Manager 的 `--default-retention` 参数（默认 `168h`，即 7 天）。

**上限截断（`--max-retention`）**：当 `--max-retention > 0` 时，控制器计算有效上限 `effectiveMax = max(--max-retention, --default-retention)`。若解析出的保留期超过 `effectiveMax`，自动截断为 `effectiveMax`，记录 `voltrash_operations_total{operation="retention",result="capped"}` 指标与 Info 日志，并向对应 Namespace 或 StorageClass 发送 `RetentionCapped` Warning Event（关联 PV）。

上层多租户平台只需将租户或存储等级保留期同步渲染到 Namespace 或 StorageClass 的 `voltrash.scclabs.dev/retention` 注解，即可实现差异化保留期，无需 `voltrash` 感知外部平台 CRD 或 ConfigMap。
