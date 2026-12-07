# `TrashedVolume` CRD 与元数据契约

## TrashedVolume（`voltrash.scclabs.dev/v1alpha1`）

- **作用域**：Namespaced，简称 `vt`，启用 `status` 子资源。
- **命名规则**：`<claimName 截断>-<claimUID 前 8 位>`，总长度不超过 63 字符（合法 DNS-1123 Subdomain）。
- **列表展示列**：默认显示 `CLAIM`、`CAPACITY`、`STORAGECLASS`、`PHASE`、`EXPIRES`、`AGE`；`-o wide` 额外显示 `VOLUME`、`TARGET`、`MESSAGE`。

```yaml
apiVersion: voltrash.scclabs.dev/v1alpha1
kind: TrashedVolume
metadata:
  name: data-0-8f9e1a2b
  namespace: demo
spec:
  # 以下只读快照字段由控制器创建并通过 CEL（self == oldSelf）锁定不可变
  claimName: data-0
  volumeName: pvc-8f9e1a2b-...
  capacity: 10Gi
  storageClassName: standard
  accessModes:
    - ReadWriteOnce
  volumeMode: Filesystem
  trashedAt: "2026-12-05T02:00:00Z"
  expireAt: "2026-12-12T02:00:00Z"
  # 以下字段由租户修改
  restore: false            # 只能 false → true（CEL 禁止回退，与 purge 互斥）
  restoreClaimName: ""      # 可选，DNS-1123 校验；未填时使用 claimName
  purge: false              # 只能 false → true（CEL 禁止回退，与 restore 互斥）
  extendUntil: null         # 可选，须晚于 spec.expireAt；受 --max-retention 约束且不缩短已有过期时间
status:
  observedGeneration: 1
  phase: Trashed            # Trashed | Restoring | RestoreConflict | RestoreInvalid | PurgeDisabled
  expireAt: "2026-12-12T02:00:00Z"
  restoreClaimName: ""
  message: ""
  conditions:
    - type: Ready
      status: "True"
      reason: Trashed
      message: "Volume retained in trash until 2026-12-12T02:00:00Z"
```

### Spec 字段说明

| 字段 | 类型 | 可变性 | 说明 |
| --- | --- | --- | --- |
| `claimName` | string | 不可变 | 原 PVC 名称 |
| `volumeName` | string | 不可变 | 底层 PV 名称 |
| `capacity` | Quantity | 不可变 | 底层 PV 容量 |
| `storageClassName` | string | 不可变（≤253） | 底层 PV 的 StorageClass |
| `accessModes` | []PersistentVolumeAccessMode | 不可变（1..16） | 底层 PV 的访问模式 |
| `volumeMode` | PersistentVolumeMode | 不可变（`Filesystem`/`Block`） | `Filesystem` 或 `Block` |
| `trashedAt` | Time | 不可变 | 进入回收站的时间（RFC3339） |
| `expireAt` | Time | 不可变 | 入站时的初始到期时间（RFC3339）；实际生效的过期时间见 `status.expireAt` |
| `restore` | bool | 单向（`false → true`） | 设为 `true` 触发恢复；一经设置不可回退，与 `purge` 互斥 |
| `restoreClaimName` | string | 可变（≤253） | 改名恢复时的目标 PVC 名称；省略时沿用 `claimName` |
| `purge` | bool | 单向（`false → true`） | 设为 `true` 触发立即清空回收（需 `--allow-purge=true`）；不可回退，与 `restore` 互斥 |
| `extendUntil` | Time | 可变（须 `> spec.expireAt`） | 请求将过期时间延后至指定 RFC3339 时间；受 `--max-retention` 上限约束，绝不缩短 PV 现有 `expire-at` |

### Status 字段与阶段说明

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `observedGeneration` | int64 | 控制器已观测到的最新 `metadata.generation` |
| `phase` | string | `Trashed`（回收站等待中）、`Restoring`（恢复重建 PVC 等待绑定）、`RestoreConflict`（目标 PVC 同名冲突）、`RestoreInvalid`（归属或命名空间校验失败）、`PurgeDisabled`（已禁用立即清空） |
| `expireAt` | Time | 从底层 PV 同步的有效过期时间（包含延期与管理员手工调整） |
| `restoreClaimName` | string | 恢复目标 PVC 名称 |
| `message` | string | 当前阶段或策略拒绝原因（如冲突提示、超出最大保留期提示） |
| `conditions` | []Condition | `Ready`（当前健康/等待状态）与 `RetentionExtended`（存在 `spec.extendUntil` 时汇报延期结果 `RetentionExtended` / `ExtendRejected`） |

### 常用操作

```bash
# 查看当前命名空间回收站（含 Phase 与有效过期时间）
kubectl get vt
kubectl get vt -o wide

# 原名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'

# 原名已被占用时改名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old"}}'

# 延长保留期（不超过 trashedAt + --max-retention）
kubectl patch vt <name> --type=merge -p '{"spec":{"extendUntil":"2026-12-20T00:00:00Z"}}'

# 立即清空 / 提前销毁回收站卷（需 --allow-purge=true）
kubectl patch vt <name> --type=merge -p '{"spec":{"purge":true}}'

# 跳过回收站直接硬删某个 PVC（给 PVC 或整个 Namespace 打标，待 PV 回收策略还原为 Delete 后再删）
kubectl label pvc <name> voltrash.scclabs.dev/trash=skip

# 为指定 Namespace 设置自定义保留期（覆盖全局 --default-retention）
kubectl annotate ns <namespace> voltrash.scclabs.dev/retention=72h
```

## 元数据契约

| 位置 | Key | 含义 |
| --- | --- | --- |
| Namespace Annotation | `voltrash.scclabs.dev/retention` | 覆盖该命名空间的回收站保留时长（支持 Go duration 如 `72h`、`168h` 或天单位如 `7d`、`1d12h`；非法或非正值回退全局默认） |
| PVC / Namespace Label | `voltrash.scclabs.dev/trash=skip` | 跳过回收站：将托管 PV 恢复为原回收策略并取消托管 |
| PV Label | `voltrash.scclabs.dev/managed=true` | 该 PV 由 `voltrash` 托管（已从 `Delete` 改为 `Retain`） |
| PV Label | `voltrash.scclabs.dev/trash=true` | 该 PV 处于回收站中 |
| PV Annotation | `voltrash.scclabs.dev/original-reclaim-policy` | 托管前的回收策略 |
| PV Annotation | `voltrash.scclabs.dev/trashed-at` / `expire-at` | 进入回收站时间与过期时间（RFC3339） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume` | 已创建的 `TrashedVolume` 名称（用于确保仅创建一次） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume-uid` | 控制器创建的 `TrashedVolume` UID（或跳过/拦截时的哨兵 UID），防止删除重建或跨命名空间伪造恢复 |
| PV Annotation | `voltrash.scclabs.dev/namespace-uid` | 托管时 PVC 所在命名空间的 UID；删后重建（UID 不同）时不创建 `TrashedVolume`，防止越权 |
| PV Annotation | `voltrash.scclabs.dev/claim-uid` | 被删除 PVC 的 UID；恢复中途 `TrashedVolume` 消失时用于将 PV 退回 `Released` |
| PVC Annotation | `voltrash.scclabs.dev/restored-from` | 恢复重建出的 PVC 幂等标识 |

## 事件（Events）

控制器通过 `events.k8s.io/v1` 发出以下生命周期事件：

| Reason | 类型 | 关联对象 | 说明 |
| --- | --- | --- | --- |
| `Protected` / `Unprotected` | Normal | PV | 首次托管改为 `Retain` 或因 `trash=skip` 取消托管 |
| `Trashed` | Normal | TrashedVolume（无视图时为 PV） | 卷进入回收站并记录过期时间 |
| `InvalidRetention` | Warning | Namespace（关联 PV） | Namespace `retention` 注解格式非法，已回退默认保留期 |
| `RetentionExtended` / `ExtendRejected` | Normal / Warning | TrashedVolume（关联 PV） | 延期成功或因超过 `--max-retention` 上限被拒绝 |
| `Restoring` / `Restored` | Normal | TrashedVolume / PV | 已创建恢复 PVC 或恢复绑定完成 |
| `RestoreConflict` | Warning | TrashedVolume（关联 PV） | 恢复目标 PVC 名称已存在其他 PVC（或处于 `Lost`/删除中状态），请删除冲突 PVC 或设置 `spec.restoreClaimName` |
| `RestoreInvalid` / `PurgeInvalid` | Warning | TrashedVolume（关联 PV） | `TrashedVolume` 与 PV 记录的命名空间 UID / 视图 UID / 规格不匹配 |
| `PurgeDisabled` / `Purged` | Warning / Normal | TrashedVolume / PV | 策略禁用立即清空，或已完成立即清空释放 |
| `Expired` | Normal | PV | 保留期到期并还原原回收策略交由 CSI 清理 |

## 注意事项与行为边界

- **恢复后的 PVC 元数据**：恢复所需规格（容量、`storageClassName`、`accessModes`、`volumeMode`）均来自底层 PV，重建出的 PVC 不保留原 PVC 的自定义 labels 与 annotations。
- **配额影响**：`Released` 状态的 PV 不计入命名空间 `ResourceQuota`，回收站中的卷不占用 PVC 存储配额。
- **已知窗口期**：新建 PV 从绑定到被控制器标记托管之间存在短暂窗口，期间删除仍会按原策略硬删；打 `trash=skip` 与立即删除并存时若产生竞争，数据仍会偏向安全方向进入回收站。
