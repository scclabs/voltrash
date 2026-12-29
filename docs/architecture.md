# 架构与工作原理

## 生命周期概览

```text
Bound PVC（底层 PV 原回收策略 Delete）
  │
  ▼ ProtectReconciler：校验 StorageClass / Namespace / PVC 保护范围与 trash=skip
  │ 将命中范围的 PV 改为 Retain，写 managed=true、original-reclaim-policy=Delete 与 namespace-uid
托管 PV（Bound）
  │
  ▼ 用户执行 kubectl delete pvc / helm uninstall / GitOps Prune / kubectl delete ns
  │ （若有 Pod 挂载，Kubernetes 原生 kubernetes.io/pvc-protection 等待 Pod 结束）
PV 进入 Released
  │
  ▼ TrashReconciler：分片锁 + O(1) 增量配额评估（skip / evict-oldest）与三级保留期解析（≤ --max-retention）
  │ 写入 trashed-at / expire-at / claim-uid，创建带检索标签的 TrashedVolume（仅一次）
回收站中（TrashedVolume，status.phase=Trashed；开启 --pause-expiry=true 时立即标记 ExpiryPaused=True 并抑制 ExpiringSoon）
  ├──► 进入 --expiring-soon-threshold 窗口（未暂停到期）
  │      └─► 设置 ExpiringSoon=True Condition 并发出一次 ExpiringSoon Warning Event
  ├──► 租户设置 spec.restore=true（可选 restoreClaimName / restoreLabels / restoreAnnotations）
  │      └─► 先通过 APIReader 读取并校验元数据重建 PVC → 将 PV claimRef 直接绑定到新 PVC UID → Bound → 前置条件删除 TrashedVolume → 清理回收站标记（PV 保持 Retain 托管）
  ├──► 租户设置 spec.extendUntil（≤ trashedAt + max(--max-retention, --default-retention)；PurgeDisabled 阶段同样允许）
  │      └─► 单调更新 PV expire-at → 同步 status.expireAt 与 RetentionExtended Condition
  ├──► 租户设置 spec.purge=true（需运维显式开启 --allow-purge=true，默认拒绝，且 Namespace allow-purge 未禁用；监听 Namespace 实时热切换）
  │      └─► PV expire-at 落盘为当前时间 → 前置条件删除 TrashedVolume → 还原原回收策略（仅精确 Delete 才还原为 Delete；注解缺失/为空/非法时 fail-safe 保持 Retain）并移除标记 → CSI 销毁
  └──► 到达 expire-at（未进入恢复流程；带确定性有界抖动防惊群）
         ├──► 若 --pause-expiry=true：跳过自动到期回收，保持当前阶段（Trashed 或 PurgeDisabled）并保留 ExpiryPaused=True
         └──► 否则：前置条件删除 TrashedVolume → 将 PV 还原为原回收策略（仅精确 Delete 才还原为 Delete；注解缺失/为空/非法时 fail-safe 保持 Retain）并移除托管标记 → 原生 PV 控制器与 CSI 回收销毁
```

## 生命周期行为

1. **自动托管与保护范围过滤（Protect）**：当持久卷处于 `Bound` 状态且原回收策略为 `Delete`（覆盖动态卷以及回收策略为 `Delete` 的静态卷）时，`ProtectReconciler` 先评估保护范围策略；命中保护范围的 PV 会被改为 `Retain`，并写入托管标签 `voltrash.scclabs.dev/managed=true`、注解 `voltrash.scclabs.dev/original-reclaim-policy=Delete` 与 `voltrash.scclabs.dev/namespace-uid`，同时发送 `Protected` Event。原生 `Retain` 卷保持原状，不会被托管。该注解是后续还原回收策略的**唯一依据**，采用 fail-safe 语义：仅当其精确为 `Delete` 时才还原为 `Delete`，精确为 `Retain` 时还原为 `Retain`，而缺失、为空或任何其他非法值时一律保持 `Retain` 并发出 `OriginalReclaimPolicyUnknown` Warning Event，避免注解被清空或污染后由 CSI 误销毁底层存储。
   - **跳过与取消托管条件**：满足以下任意条件时，`ProtectReconciler` 跳过托管（若已托管且仍处于 `Bound`，则自动取消托管并还原原回收策略、发送 `Unprotected` Event；`pvUpdatePredicate` 过滤同一 Claim 上 `managed → unmanaged` 自触发事件以消除硬删竞态）：
     - StorageClass 命中 `--exclude-storage-classes`，或配置了 `--include-storage-classes` 但不在其中（黑名单优先于白名单）；
     - StorageClass 带有 `voltrash.scclabs.dev/trash=skip` 标签；
     - 所属 Namespace 命中 `--exclude-namespaces`；
     - 配置了 `--namespace-selector` 但所属 Namespace 不匹配该标签选择器；
     - 所属 Namespace 或 PVC 带有 `voltrash.scclabs.dev/trash=skip` 标签。
   - **大规模低内存 Informer 裁剪与直接索引**：
     - 仅对携带 `voltrash.scclabs.dev/trash=skip` 标签的 PVC 建立服务端过滤 Watch（仅保留元数据与 `Spec.VolumeName`），通过 `pvc.Spec.VolumeName` + `ClaimRef.UID` O(1) 定位底层 PV，彻底省去全集群 `IndexPVByClaim` 索引内存；移除 skip 标签时的实时 `APIReader` 校验异步卸载至工作协程，绝不阻塞 Informer 分发循环。
     - `StorageClass` 与 `Namespace` 均使用元数据专用 Informer（API Server 侧跳过 `Spec`/`Status` 序列化），仅保留作用域选择器及 `trash=skip`/`retention`/`allow-purge`/`max-trashed-*` 注解。
     - `PersistentVolume` 缓存对作用域外未托管卷裁剪为极简骨架，并驻留不可变标签/注解 Map；`TrashedVolume` 缓存裁剪用户标签、注解以及高达 ~55 KB 的 `spec.restoreLabels`/`restoreAnnotations`（恢复创建 PVC 时经 `APIReader` 读取实时元数据），防止租户大元数据引发 OOM DoS。
     - 直接在 `SharedIndexInformer` 上注册 `IndexPVByClaimNamespace`、`IndexPVByStorageClass`、`IndexPVByTrashedNamespace`，零对象拷贝 O(1) 索引查询。
2. **原生删除入站与配额护栏（Trash）**：PVC 被删除后（若有 Pod 挂载，由原生 `kubernetes.io/pvc-protection` 等待 Pod 结束），原 PVC 名称立即释放，底层 PV 变为 `Released`。在尚未打上 `voltrash.scclabs.dev/trash=true` 的首次入站阶段：
   - **分片锁与 O(1) 单命名空间配额检查**：通过按命名空间分片的互斥锁与共享 Informer 驱动的 O(1) 增量 `namespaceQuotaTracker` 评估该命名空间当前回收站卷数与总字节数（零全表扫描），按全局参数与 Namespace 注解取较严上限后评估：
     - 策略 `skip`（默认）：超限时记录 `TrashQuotaExceeded` Warning Event 与 `voltrash_operations_total{operation="quota",result="exceeded"}`，直接将该新释放的 `Released` PV 还原为原回收策略（仅精确 `Delete` 才还原为 `Delete`；注解缺失、为空或非法时 fail-safe 保持 `Retain`，绝不误触发 CSI 销毁）并移除托管标记，保全回收站内已有卷；
     - 策略 `evict-oldest`：在同命名空间查找未处于恢复流程的 `Released` 回收站 PV，采用惰性 Top-K 选择按 `expire-at` 最早（并列按 `trashed-at`、再按 PV 名称）依次驱逐清理（仅对选中目标核验 `TrashedVolume` 与 `APIReader` 状态，发送 `TrashQuotaEvicted` Event 与 `operation="quota",result="evicted"`）直至腾出空间后再入站；若所有已有卷均在恢复中或单卷容量已超过配额上限导致无法腾出空间，则安全降级为 `skip` 行为。
   - **原子入站与一次性视图**：配额通过后，`TrashReconciler` 按三级规则解析并按 `--max-retention` 截断保留期，通过零反射乐观并发 JSON Merge Patch（并在新创建 `TrashedVolume` 后的 409 冲突中原地重试避免重复创建）写入 `voltrash.scclabs.dev/trash=true`、`trashed-at`、`expire-at` 与 `claim-uid`，并在原命名空间（存在、未处于删除中且 UID 与 `namespace-uid` 一致时）**仅创建一次**对应的 `TrashedVolume` 记录（附带 `voltrash.scclabs.dev/storageclass`、`voltrash.scclabs.dev/claim`、`voltrash.scclabs.dev/volume` 可检索标签；同时在 PV 写入 `voltrash.scclabs.dev/trashed-volume` 与 `voltrash.scclabs.dev/trashed-volume-uid` 注解），通过 `Status().Patch` 同步 `status.phase=Trashed`、`status.expireAt` 并发送 `Trashed` Event。
3. **租户自助恢复（Restore）**：由平台或集群管理员在外部为租户授予本命名空间 `TrashedVolume` 的 RBAC 权限后，租户即可查看与操作本命名空间的 `TrashedVolume`（具体建议权限见 [部署、可观测性、权限与卸载](./deployment.md#rbac-最小权限)）。设置 `spec.restore=true` 后：
   - 控制器先经 `APIReader` 读取并校验 `spec.restoreLabels`/`restoreAnnotations` 后在目标命名空间**先创建恢复 PVC**（设 `volumeName=pv.Name`，规格全部取自权威 `PV.Spec`，并无条件覆写 `voltrash.scclabs.dev/restored-from=<tv.Name>`）；
   - 创建成功后再将 PV 的 `spec.claimRef` 直接对齐至新 PVC 的名称与 **`UID`**（避免出现 `claimRef.UID` 为空的跨命名空间或并发 PVC 劫持窗口）；
   - 若目标 PVC 名称已被占用、处于 `Lost` 或正在终止，先清理改名恢复残留的旧未绑定 PVC，发出 `RestoreConflict` Warning Event 并以有上限的指数退避重试，直至冲突解除或租户修改 `spec.restoreClaimName`（立即唤醒）；若创建因配额/RBAC 遭遇 `403 Forbidden` 则归类为可重试的 `RestoreConflict`，遭遇 `422 Invalid` 则归类为 `RestoreInvalid`；
   - PVC 进入 `Bound` 后先以前置条件删除 `TrashedVolume` 再清理回收站标记（发送 `Restored` Event），PV 继续保持 `Retain` 托管以便后续再次受到保护（若恢复完成时所属范围已排除或标记 `trash=skip`，`ProtectReconciler` 随即取消托管）。若恢复途中 `TrashedVolume` 消失，只要 PV 的 `claimRef` 曾指向新恢复 PVC 或 `UID` 被清空，控制器会立即将其锁回原 `claim-uid`（或哨兵 UID），防止被其他 PVC 误绑定。
4. **延长保留期（Extend）**：租户可通过 `spec.extendUntil` 将过期时间向后延长（仅允许单调延后，绝不缩短 PV 上已有的 `expire-at`；即使此前因策略禁用清空进入 `PurgeDisabled` 阶段仍允许延期），总保留时长受 `effectiveMax = max(--max-retention, --default-retention)`（`--max-retention` 默认 `720h`、须为正值，`0` 会被拒绝；未设置时回退 `trash.DefaultMaxRetention` 30 天）严格约束；超出上限时拒绝修改 PV 并记录 `ExtendRejected` Condition 与 Warning Event。集群管理员直接调整 PV 的 `voltrash.scclabs.dev/expire-at` 注解也会自动同步至 `TrashedVolume.status.expireAt`。
5. **临期预警、立即清空、暂停到期与到期回收（ExpiringSoon / Purge / Pause Expiry / Expire）**：
   - **临期预警**：当 `--expiring-soon-threshold > 0`（默认 `24h`）且未暂停到期时，剩余时间落入 `(0, threshold]` 区间会设置 `ExpiringSoon=True` Condition 并针对每个 `expireAt` 时间戳发送一次 `ExpiringSoon` Warning Event；尚未进入窗口时控制器将 `RequeueAfter` 对齐至 `expireAt - threshold - now`。
   - **立即清空（Purge）**：需同时满足运维显式开启的全局 `--allow-purge=true`（**默认拒绝**，未显式开启时 `spec.purge=true` 的卷进入 `PurgeDisabled`）且所属 Namespace 未通过 `voltrash.scclabs.dev/allow-purge="false"` 禁用（非法值遵循 fail-closed 禁用并发出 `InvalidAllowPurge` Warning Event）。`TrashReconciler` 监听 `Namespace` 元数据变更，在 `allow-purge` 注解放开后即时唤醒该命名空间内处于 `PurgeDisabled` 的卷完成清空。允许时先将 PV `expire-at` 落盘为当前时间（确保崩溃安全），再以前置条件删除 `TrashedVolume` 并将 `Released` PV 还原为原回收策略（仅精确 `Delete` 才还原为 `Delete`；注解缺失、为空或非法时 fail-safe 保持 `Retain`）交由 CSI 销毁。
   - **暂停到期（Pause Expiry）**：开启 `--pause-expiry=true` 时，控制器跳过自动到期回收（保护、入站、配额触发的 `skip`/`evict-oldest` 回收、恢复、延期与策略允许下的显式 `spec.purge=true` 均继续生效），立即为所有等待中的 `TrashedVolume`（含 `Trashed` 与 `PurgeDisabled` 阶段）设置 `ExpiryPaused=True` Condition 并抑制 `ExpiringSoon` Condition/Event（Prometheus 临期指标仍持续反映真实时间窗），同时暴露 `voltrash_expiry_paused=1` 指标。
   - **到期回收（Expire）**：未进入恢复流程且未暂停到期时，到期触发加入确定性有界抖动（对距到期较远的卷按 PV 名称哈希分散最高 2 分钟，避免批量删卷后同时到期引发 API Server 惊群）；到达回收时机后**先**携带 UID 与 ResourceVersion 前置条件删除 `TrashedVolume`（与并发 `restore`/`extendUntil` 冲突时中止清理），再以乐观并发还原为原回收策略（仅精确 `Delete` 才还原为 `Delete`；注解缺失、为空或非法时 fail-safe 保持 `Retain`，绝不让 CSI 误销毁底层存储）并由 CSI 自动销毁。即便命名空间被删除，集群级 PV 仍会保留至到期并自动回收，管理员可通过 `kubectl voltrash list --orphans` 与 `recover-orphan` 在到期前安全找回。

## 安全不变式

- **绝不直接删除 PV 或调用存储接口**：控制器对 `PersistentVolume` 仅有 `get`/`list`/`watch`/`patch` 权限（无 `create`/`update`/`delete`），对 `StorageClass` 与 `Namespace` 仅具只读元数据权限，对 `trashedvolumes/status` 仅具 `get`/`patch` 权限（无 `update` 与 `spec` 写权限），Leader 选举 Lease 权限限定于 `resourceNames: ["voltrash.scclabs.dev"]`；一切 PV 修改均通过携带 `resourceVersion` 乐观锁的零反射最小 JSON Merge Patch 完成。
- **Pod 占用保护**：交由 Kubernetes 原生 `kubernetes.io/pvc-protection` 处理，无需额外的 Pod Watch 或准入策略。
- **一次性视图、直接 UID 绑定与防越权操作**：每个进入回收站的 PV 仅尝试创建一次 `TrashedVolume` 并记录 `namespace-uid` 与 `trashed-volume-uid`；`isAuthenticView` 通过实时 `APIReader` 校验全部规格、`Finalizers` 与时间戳偏差；`byTrashedVolume` 丢弃跨命名空间伪造视图事件；恢复先创建 PVC 再直接绑定到新 PVC `UID` 消除空 UID 劫持窗口；`spec.restoreLabels` / `spec.restoreAnnotations` 在 CRD CEL（显式禁止 15 个系统前缀）与 Go 侧（通配拒绝 `*.voltrash.scclabs.dev/`、`*.k8s.io/`、`*.kubernetes.io/`，仅显式放行 `app.kubernetes.io/`）双重校验，防止元数据污染与策略绕过。
- **单向互斥动作、策略收紧与配额安全**：`TrashedVolume.spec.restore` 与 `spec.purge` 均单向不可回退且互斥（CEL 校验），恢复中的卷既不会被到期清理误删，也不会被 `evict-oldest` 驱逐；`spec.extendUntil` 绝不缩短现有过期时间并受 `--max-retention` 上限保护；Namespace 级 `allow-purge` 与配额注解只能收紧全局策略，非法 `allow-purge` 值默认拒绝。
- **前置条件安全删除与故障安全**：删除 `TrashedVolume` 或改名恢复产生的旧未绑定 PVC 时均携带 UID 与 ResourceVersion 前置条件；控制器宕机、升级、开启 `--pause-expiry` 或被卸载时，托管 PV 保持 `Retain`，不会阻塞任何 PVC 或 Namespace 的删除，也不会误删数据。

## 保留期解析顺序

入站时若 PV 上尚未有 `voltrash.scclabs.dev/expire-at`，控制器按以下三级顺序解析保留时长：

1. **Namespace 级**：读取 `claimRef.Namespace` 对应 Namespace 的 `voltrash.scclabs.dev/retention` 注解（支持 Go duration 如 `168h`、`30m` 与天单位如 `7d`、`1d12h`，需为正值）。若注解值非法，记录日志并向该 Namespace 发送 `InvalidRetention` Warning Event（关联 PV），然后回退下一级。
2. **StorageClass 级**：若 Namespace 未配置、值非法或命名空间已不存在，读取 PV 所属 `StorageClass` 的 `voltrash.scclabs.dev/retention` 注解。若注解值非法，记录日志并向该 StorageClass 发送 `InvalidRetention` Warning Event（关联 PV），然后回退全局默认值。
3. **全局默认**：回退 Manager 的 `--default-retention` 参数（默认 `168h`，即 7 天）。

**上限截断（`--max-retention`）**：控制器始终计算有效上限 `effectiveMax = max(--max-retention, --default-retention)`（`--max-retention` 须为正值、不可为 `0`；未设置时回退 `trash.DefaultMaxRetention`，即 30 天），因此上限恒定生效、不存在“无上限”模式。若解析出的保留期超过 `effectiveMax`，自动截断为 `effectiveMax`，记录 `voltrash_operations_total{operation="retention",result="capped"}` 指标与 Info 日志，并向对应 Namespace 或 StorageClass 发送 `RetentionCapped` Warning Event（关联 PV）。

上层多租户平台只需将租户或存储等级保留期同步渲染到 Namespace 或 StorageClass 的 `voltrash.scclabs.dev/retention` 注解，即可实现差异化保留期，无需 `voltrash` 感知外部平台 CRD 或 ConfigMap。
