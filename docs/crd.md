# `TrashedVolume` CRD、元数据与 CLI 契约

## TrashedVolume（`voltrash.scclabs.dev/v1alpha1`）

- **作用域**：Namespaced，简称 `vt`，启用 `status` 子资源。
- **命名规则**：`<claimName 截断>-<claimUID 前 8 位>`，总长度不超过 63 字符（合法 DNS-1123 Subdomain）。
- **检索标签**：控制器创建 `TrashedVolume` 时，只要对应值非空且满足 Kubernetes 标签值规范，自动附加 `voltrash.scclabs.dev/storageclass`、`voltrash.scclabs.dev/claim`、`voltrash.scclabs.dev/volume`，支持服务端快速筛选。
- **列表展示列**：默认显示 `CLAIM`、`CAPACITY`、`STORAGECLASS`、`PHASE`、`EXPIRES`、`AGE`；`-o wide` 额外显示 `VOLUME`、`TARGET`、`MESSAGE`。

```yaml
apiVersion: voltrash.scclabs.dev/v1alpha1
kind: TrashedVolume
metadata:
  name: data-0-8f9e1a2b
  namespace: demo
  labels:
    voltrash.scclabs.dev/storageclass: standard
    voltrash.scclabs.dev/claim: data-0
    voltrash.scclabs.dev/volume: pvc-8f9e1a2b-...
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
  restoreLabels: {}         # 可选，恢复 PVC 时附加的自定义标签（≤32 项，禁止系统保留前缀）
  restoreAnnotations: {}    # 可选，恢复 PVC 时附加的自定义注解（≤32 项，禁止系统保留前缀）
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
| `restoreLabels` | map[string]string | 可变（≤32 项） | 恢复 PVC 时写入的自定义 labels；key 1..317 字符、value ≤ 63 字符；CRD CEL 拒绝 15 个系统保留前缀（`voltrash.scclabs.dev/`、`kubernetes.io/`、`k8s.io/`、`pv.kubernetes.io/`、`volume.kubernetes.io/`、`volume.beta.kubernetes.io/`、`beta.kubernetes.io/`、`alpha.kubernetes.io/`、`storage.k8s.io/`、`csi.storage.k8s.io/`、`snapshot.storage.kubernetes.io/`、`node.kubernetes.io/`、`topology.kubernetes.io/`、`security.kubernetes.io/`、`serviceaccount.kubernetes.io/`），控制器与 CLI 侧进一步通配拒绝全部 `*.voltrash.scclabs.dev/`、`*.k8s.io/`、`*.kubernetes.io/`（显式放行 `app.kubernetes.io/`）并执行标准 K8s 标签语法校验 |
| `restoreAnnotations` | map[string]string | 可变（≤32 项） | 恢复 PVC 时写入的自定义 annotations；key 1..317 字符、value 为合法 UTF-8 且 ≤ 1024 字符（CRD CEL 与控制器/CLI 按 Unicode 码点数一致校验）；采用与 `restoreLabels` 相同的保留前缀及注解键校验规则；控制器随后仍会无条件覆写 `voltrash.scclabs.dev/restored-from` |
| `purge` | bool | 单向（`false → true`） | 设为 `true` 触发立即清空回收（默认拒绝，需运维显式全局 `--allow-purge=true`，且命名空间未通过 `allow-purge="false"` 禁用；否则卷进入 `PurgeDisabled`）；不可回退，与 `restore` 互斥 |
| `extendUntil` | Time | 可变（须 `timestamp(extendUntil) > timestamp(spec.expireAt)`） | 请求将过期时间延后至指定 RFC3339 时间；受 `max(--max-retention, --default-retention)` 上限约束，绝不缩短 PV 现有 `expire-at`（在 `PurgeDisabled` 阶段同样可延期） |

### Status 字段与阶段说明

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `observedGeneration` | int64 | 控制器已观测到的最新 `metadata.generation` |
| `phase` | string | `Trashed`（回收站等待中）、`Restoring`（恢复重建 PVC 等待绑定）、`RestoreConflict`（目标 PVC 同名冲突、终止中或创建受限）、`RestoreInvalid`（归属、命名空间或恢复元数据校验失败）、`PurgeDisabled`（已禁用立即清空） |
| `expireAt` | Time | 从底层 PV 同步的有效过期时间（包含延期与管理员手工调整） |
| `restoreClaimName` | string | 恢复目标 PVC 名称 |
| `message` | string | 当前阶段或策略拒绝原因（如冲突提示、超出最大保留期提示） |
| `conditions` | []Condition | `Ready`（当前健康/等待状态）、`RetentionExtended`（存在 `spec.extendUntil` 时汇报 `RetentionExtended` / `ExtendRejected`）、`ExpiringSoon`（剩余时间进入 `--expiring-soon-threshold` 窗口时为 `True`）、`ExpiryPaused`（开启 `--pause-expiry=true` 时为 `True`） |

### 常用 `kubectl` 操作

```bash
# 查看当前命名空间回收站（含 Phase 与有效过期时间）及按检索标签筛选
kubectl get vt
kubectl get vt -o wide
kubectl get vt -l voltrash.scclabs.dev/storageclass=standard
kubectl get vt -l voltrash.scclabs.dev/claim=data-0

# 原名恢复
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true}}'

# 原名已被占用时改名恢复并注入自定义标签/注解
kubectl patch vt <name> --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old","restoreLabels":{"app":"demo"},"restoreAnnotations":{"backup.example.com/note":"restored"}}}'

# 延长保留期（不超过 trashedAt + max(--max-retention, --default-retention)）
kubectl patch vt <name> --type=merge -p '{"spec":{"extendUntil":"2026-12-20T00:00:00Z"}}'

# 立即清空 / 提前销毁回收站卷（默认拒绝，需运维显式开启全局 --allow-purge=true 且命名空间均允许 purge）
kubectl patch vt <name> --type=merge -p '{"spec":{"purge":true}}'

# 跳过回收站直接硬删某个 PVC（给 PVC、Namespace 或 StorageClass 打标；PVC 场景推荐使用 kubectl voltrash hard-delete）
kubectl label pvc <name> voltrash.scclabs.dev/trash=skip
kubectl label sc <storageclass> voltrash.scclabs.dev/trash=skip

# 为指定 Namespace 或 StorageClass 设置自定义保留期（Namespace > StorageClass > 全局默认）
kubectl annotate ns <namespace> voltrash.scclabs.dev/retention=72h
kubectl annotate sc <storageclass> voltrash.scclabs.dev/retention=7d

# 在指定 Namespace 禁用立即清空，或设置更严格的命名空间回收站配额
kubectl annotate ns <namespace> voltrash.scclabs.dev/allow-purge=false
kubectl annotate ns <namespace> voltrash.scclabs.dev/max-trashed-volumes=20
kubectl annotate ns <namespace> voltrash.scclabs.dev/max-trashed-bytes=200Gi
```

## `kubectl-voltrash` CLI 插件

将编译生成的 `kubectl-voltrash` 放入 `PATH` 后，即可直接以 `kubectl voltrash <subcommand>` 调用。CLI 直接通过轻量级零发现 `client-go` REST 客户端与 API Server 通信，按子命令严格校验全局参数（`--kubeconfig`、`--context`、`-n`/`--namespace`、`-A`/`--all-namespaces`、`-o`/`--output`，其中 `-n` 与 `-A` 互斥），并对表格与提示输出执行 ANSI/控制符净化。

| 子命令 | 说明 | 常用参数 |
| --- | --- | --- |
| `list`（别名 `ls`） | 分页列出 `TrashedVolume` 并显示人性化 `REMAINING`（如 `6d12h`、`45m`、`EXPIRED`、`RESTORING`、`PAUSED`；空结果提示写入 `stderr`；`--claim`/`--storage-class`/`--volume` 对 ≤63 字符走服务端标签过滤、64..253 字符自动回退客户端 `spec` 精确匹配）；加 `--orphans` 切换为集群管理员视角，并发分页列出无活跃合法视图的孤儿回收站 PV 及统一原因（`NamespaceMissing` / `NamespaceRecreated` / `ViewAbandoned` / `ViewMissing` / `ViewMismatch`；与 `--orphans` 同时传入 `--claim`/`--storage-class`/`--volume` 会被拒绝） | `-n`, `-A`, `-l`/`--selector`, `--claim`, `--storage-class`, `--volume`, `--chunk-size`（默认 `500`）, `-o table\|wide\|json\|yaml`, `--orphans` |
| `restore <name>` | 触发自助恢复，客户端提前校验保留前缀及合并后 `restoreLabels`/`restoreAnnotations` 上限，携带 `resourceVersion` + `uid` 乐观并发锁 Patch，并通过 Watch 等待 PVC 绑定（`RestoreConflict`/`RestoreInvalid` 或未创建 PVC 即删除时快速失败） | `-n`, `--as <new-pvc-name>`, `--label k=v`（可重复）, `--annotation k=v`（可重复）, `--wait`, `--timeout`（默认 `60s`） |
| `extend <name>` | 按相对时长（至少 `1s`，支持 `7d`、`1d12h`、`48h`）或绝对 RFC3339 时间单调延长保留期（严格晚于 `max(status.expireAt, spec.expireAt)`，在 `PurgeDisabled` 阶段同样可用），通过 Watch 等待 `RetentionExtended` Condition | `-n`, `--by <duration>` 或 `--until <RFC3339>`（二选一）, `--wait`, `--timeout`（默认 `30s`） |
| `purge [<name>]` | 立即清空单个或范围内全部回收站卷；交互确认展示前 20 项及总卷数/总容量汇总（未输入 `y`/`yes` 或标准输入为空/EOF 时自动中止）；`--all` 支持分页收集、并发 Patch（容忍并发 `NotFound`）及单条 Watch 等待 | `-n`, `--all`, `-A`（仅配 `--all`）, `-y`/`--yes`, `--wait`, `--timeout`（默认 `60s`）, `--chunk-size`（默认 `500`）, `--concurrency`（默认 `16`） |
| `hard-delete <pvc>` | 无竞态硬删 PVC：确认前先读取 PV（`403 Forbidden` 时提前报错并给出命名空间手工回退命令，原生 `Retain` 卷在提示中明确告知），携带 RV+UID 前置条件打 `trash=skip`，通过 Watch 等待底层 PV 取消托管并还原至原回收策略，最后携带 UID（Pending 卷附加 RV）前置条件删除 PVC | `-n`, `-y`/`--yes`, `--timeout`（默认 `30s`） |
| `recover-orphan <pv>` | 集群管理员安全恢复孤儿 `Released` 回收站 PV 到目标命名空间：校验 PV 容量/访问模式与孤儿状态（跨命名空间或 `--force` 需交互确认，可用 `-y` 跳过），按权威 PV 规格创建 PVC 后用 RV 乐观锁将 PV `claimRef` 精准绑定到新建 PVC 的 UID（失败时用独立超时与 UID+RV 前置条件自动回滚未绑定 PVC），通过 Watch 等待绑定并核验 `claimRef.UID` 与 `VolumeName` | `--to-namespace <ns>`（必填）, `--claim-name <name>`, `--label k=v`, `--annotation k=v`, `--force`, `-y`/`--yes`, `--wait`, `--timeout`（默认 `60s`） |
| `version` | 输出 `kubectl-voltrash` 版本、Commit 与构建时间 | `-o table\|json\|yaml`（不支持 `-n`、`-A`、`-o wide`） |

常用示例：

```bash
# 租户：按 StorageClass 过滤查看回收站、延期 7 天、改名恢复并等待绑定
kubectl voltrash ls -n demo --storage-class standard
kubectl voltrash extend data-0-8f9e1a2b -n demo --by 7d --wait
kubectl voltrash restore data-0-8f9e1a2b -n demo --as data-0-restored --label app=demo --wait

# 租户：安全硬删临时 PVC（跳过回收站且无竞态窗口）
kubectl voltrash hard-delete scratch-pvc -n demo --yes

# 集群管理员：排查被误删命名空间遗留的孤儿卷，并将其恢复到新命名空间
kubectl voltrash list --orphans
kubectl voltrash recover-orphan pvc-8f9e1a2b-... --to-namespace demo-recovery --claim-name data-0 --wait
```

## 元数据契约

| 位置 | Key | 含义 |
| --- | --- | --- |
| Namespace Annotation | `voltrash.scclabs.dev/retention` | 覆盖该命名空间的回收站保留时长（优先级最高；支持 `72h`、`7d`、`1d12h`；非法值触发 `InvalidRetention` 并回退下一级；超限时受 `--max-retention` 截断） |
| StorageClass Annotation | `voltrash.scclabs.dev/retention` | 覆盖该 StorageClass 的回收站保留时长（次于 Namespace、高于 `--default-retention`；非法值触发 `InvalidRetention` 并回退默认；超限时受 `--max-retention` 截断） |
| Namespace Annotation | `voltrash.scclabs.dev/allow-purge` | 命名空间级立即清空开关（`"true"` / `"false"`）；实时监听生效、只能收紧全局 `--allow-purge`（全局默认拒绝，注解无法放宽），设为 `"false"` 或非法值均禁用清空（非法值触发 `InvalidAllowPurge` Warning Event） |
| Namespace Annotation | `voltrash.scclabs.dev/max-trashed-volumes` | 覆盖该命名空间的最大回收站卷数（若全局 `--max-trashed-volumes-per-namespace > 0` 则受全局上限约束；非法值触发 `InvalidQuota` 并回退全局值） |
| Namespace Annotation | `voltrash.scclabs.dev/max-trashed-bytes` | 覆盖该命名空间的最大回收站总容量（Kubernetes Quantity，如 `200Gi`；若全局 `--max-trashed-bytes-per-namespace > 0` 则受全局上限约束；非法值触发 `InvalidQuota` 并回退全局值） |
| PVC / Namespace / StorageClass Label | `voltrash.scclabs.dev/trash=skip` | 跳过回收站：将关联托管 PV 恢复为原回收策略并取消托管 |
| TrashedVolume Label | `voltrash.scclabs.dev/storageclass` / `claim` / `volume` | 控制器自动写入的可检索标准化标签（当对应值非空且为合法标签值时附加） |
| PV Label | `voltrash.scclabs.dev/managed=true` | 该 PV 由 `voltrash` 托管（已从 `Delete` 改为 `Retain`） |
| PV Label | `voltrash.scclabs.dev/trash=true` | 该 PV 处于回收站中 |
| PV Annotation | `voltrash.scclabs.dev/original-reclaim-policy` | 托管前的回收策略；还原时仅精确 `Delete` 才还原为 `Delete`，缺失、为空或非法值一律 fail-safe 保持 `Retain` 并发出 `OriginalReclaimPolicyUnknown` Warning Event，避免注解被清空/污染后由 CSI 误销毁底层存储 |
| PV Annotation | `voltrash.scclabs.dev/trashed-at` / `expire-at` | 进入回收站时间与过期时间（RFC3339） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume` | 已创建的 `TrashedVolume` 名称（用于确保仅创建一次） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume-uid` | 控制器创建的 `TrashedVolume` UID（或跳过/拦截时的哨兵 UID），防止删除重建或跨命名空间伪造恢复 |
| PV Annotation | `voltrash.scclabs.dev/namespace-uid` | 托管时 PVC 所在命名空间的 UID；删后重建（UID 不同）时不创建 `TrashedVolume`，防止越权 |
| PV Annotation | `voltrash.scclabs.dev/claim-uid` | 被删除 PVC 的 UID；恢复中途 `TrashedVolume` 消失时用于将 PV 退回 `Released` |
| PV Annotation | `voltrash.scclabs.dev/purging` | 显式清空已通过策略校验的崩溃安全标记（确保 `--pause-expiry=true` 或删除视图后中断时仍能完成回收） |
| PVC Annotation | `voltrash.scclabs.dev/restored-from` | 恢复重建出的 PVC 幂等标识（控制器自助恢复写入 `<TrashedVolume 名称>`；`kubectl voltrash recover-orphan` 写入 `<PV 名称>`） |

## 事件（Events）

控制器通过 `events.k8s.io/v1` 发出以下生命周期事件：

| Reason | 类型 | 关联对象 | 说明 |
| --- | --- | --- | --- |
| `Protected` / `Unprotected` | Normal | PV | 首次托管改为 `Retain` 或因保护范围排除 / `trash=skip` 取消托管 |
| `Trashed` | Normal | TrashedVolume（无视图时为 PV） | 卷进入回收站并记录过期时间 |
| `InvalidRetention` | Warning | Namespace 或 StorageClass（关联 PV） | `retention` 注解格式非法，已回退下一级保留期 |
| `RetentionCapped` | Warning | Namespace 或 StorageClass（关联 PV） | 解析出的保留期超过 `--max-retention` 有效上限，已自动截断 |
| `InvalidAllowPurge` | Warning | Namespace（关联 PV） | Namespace `allow-purge` 注解值非法，已按 fail-closed 禁用清空 |
| `InvalidQuota` | Warning | Namespace（关联 PV） | Namespace `max-trashed-volumes` 或 `max-trashed-bytes` 注解格式非法，已回退全局配额 |
| `TrashQuotaExceeded` | Warning | Namespace（不存在时为 PV） | 命名空间回收站配额已满，按 `skip` 策略（或 `evict-oldest` 无法腾出空间时降级）直接回收新释放 PV |
| `TrashQuotaEvicted` | Normal | PV | 命名空间回收站配额已满，按 `evict-oldest` 策略驱逐最早到期的非恢复中回收站 PV |
| `ExpiringSoon` | Warning | TrashedVolume（关联 PV） | 剩余保留时间进入 `--expiring-soon-threshold` 预警窗口（每个过期时间戳仅发送一次） |
| `RetentionExtended` / `ExtendRejected` | Normal / Warning | TrashedVolume（关联 PV） | 延期成功或因超过 `--max-retention` 上限被拒绝 |
| `Restoring` / `Restored` | Normal | TrashedVolume / PV | 已创建恢复 PVC 或恢复绑定完成 |
| `RestoreConflict` | Warning | TrashedVolume（关联 PV） | 恢复目标 PVC 名称已存在其他 PVC、处于 `Lost`/删除中状态或创建被 RBAC/配额拒绝，请处理冲突或修改 `spec.restoreClaimName` |
| `RestoreInvalid` / `PurgeInvalid` | Warning | TrashedVolume（关联 PV） | `TrashedVolume` 与 PV 记录的命名空间 UID / 视图 UID / 规格不匹配，或 `restoreLabels`/`restoreAnnotations` 非法 |
| `PurgeDisabled` / `Purged` | Warning / Normal | TrashedVolume / PV | 全局或命名空间策略禁用立即清空，或已完成立即清空释放 |
| `Expired` | Normal | PV | 保留期到期并还原原回收策略交由 CSI 清理 |
| `OriginalReclaimPolicyUnknown` | Warning | PV | 托管 PV 的 `original-reclaim-policy` 注解缺失、为空或非法，已 fail-safe 保持 `Retain`（绝不还原为 `Delete`），需人工核验底层存储 |

## 注意事项与行为边界

- **恢复后的 PVC 元数据**：恢复所需规格（容量、`storageClassName`、`accessModes`、`volumeMode`）均来自底层 PV，重建出的 PVC 不会自动继承被删除 PVC 的历史 labels/annotations；如需在恢复时附带业务元数据（如 `app` 标签或备份注解），请通过 `spec.restoreLabels` / `spec.restoreAnnotations` 或 `kubectl voltrash restore --label ... --annotation ...` 显式传入。
- **配额影响**：`Released` 状态的 PV 不计入命名空间 Kubernetes `ResourceQuota`；如需防止误删风暴或滥用回收站耗尽底层存储池，请启用单命名空间回收站配额（`--max-trashed-volumes-per-namespace` / `--max-trashed-bytes-per-namespace` 与 `quota.exceededPolicy`）。
- **已知窗口期**：新建 PV 从绑定到被控制器标记托管之间存在短暂窗口，期间删除仍会按原策略硬删；手工给 PVC 打 `trash=skip` 后立即 `kubectl delete pvc` 可能产生竞态（偏向安全方向进入回收站），使用 `kubectl voltrash hard-delete <pvc>` 可自动等待取消托管完成后再删除，消除竞态窗口。
