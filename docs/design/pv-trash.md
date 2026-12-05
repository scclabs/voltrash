# 设计：基于 PV `Retain` 的原生回收站（v2）

> 状态：已实现（替代 v1 的「PVC Finalizer 拦截 DELETE」方案）

## 1. 目标

用户直接 `kubectl delete pvc`、`helm uninstall`、GitOps Prune、`kubectl delete ns` 时，数据都进入回收站，而不是依赖用户先打标签。

- 删除动作保持原生语义：PVC 立即释放名称，可重建同名 PVC
- 租户只靠 Namespace 权限就能看到回收站内容并自助恢复
- 误删整个 Namespace 也能兜底，到期自动回收，不留孤儿盘
- **控制器故障或被卸载时，结果是多保留数据，而不是删除被卡住或误删数据**

## 2. 审阅 v1 后的主要修改

| # | v1 的问题 | 影响 | v2 的处理 |
| --- | --- | --- | --- |
| 1 | 给集群内所有 Bound PVC 加 `voltrash.scclabs.dev/protection` Finalizer | 控制器宕机、升级或被卸载时，全集群 PVC 删除（含 `kubectl delete ns`）一直卡在 Terminating；kube-system 等系统命名空间也会受影响 | **去掉 PVC Finalizer**。改为提前把托管 PV 的回收策略改为 `Retain`；PVC 被删后 PV 自然进入 `Released`，控制器再接管。故障时数据保留，删除不会卡住 |
| 2 | 删除时由控制器自己检查 Pod 占用（`activeUsers` 与 Pod Watch） | 和原生 `kubernetes.io/pvc-protection` 职责重复 | PVC 只有在没有 Pod 使用时才会真正消失，PV 也随之变为 `Released`；Terminating 的 PVC 本来就不能被新 Pod 调度使用。**不再需要 Pod Watch 和 admission policy** |
| 3 | `TrashedVolume` 在 PVC 删除时创建，Namespace 被删后若重建同名 Namespace，未明确是否补建 | 新租户可能看到并恢复旧租户的数据（**越权**） | `TrashedVolume` **只创建一次**，在 PV 上记录 `trashed-volume`；之后即使 CR 丢失也不再补建，只能由管理员恢复 |
| 4 | 恢复步骤先把 PV 预绑定到目标名，失败或取消后 PV 停在 `Available` | `Available` 的 PV 即使改为 `Delete` 也不会被 PV 控制器回收，导致**永久泄漏**；修改 `restoreClaimName` 后 claimRef 也会和新目标名不一致 | `spec.restore` **只能设置一次**（CEL：`oldSelf.restore implies self.restore`）；恢复中的卷不按到期清理；每轮调谐都把 claimRef 校正到当前目标名 |
| 5 | 恢复完成后把 PV 改回 `Delete` | 该卷下次被删除时又会绕过回收站 | 恢复后的 PV **保持托管状态（`Retain`）**，只清理回收站相关的标记 |
| 6 | CRD 放在 `templates/` 中 | `helm uninstall` 会删除 CRD，所有 `TrashedVolume` 随之丢失 | CRD 放到 Chart 的 `crds/` 目录；卸载流程见 §7 |
| 7 | 旧平台标签路径要等 Pod 结束后才删除 PVC，因此仍需保留 admission policy | 两套机制并存 | 检测到 `trash=true` 后，先把 PVC 上的 `expire-at` 复制到 PV，再立即删除 PVC（带 UID/RV 前置条件）；Pod 占用由 pvc-protection 处理 |
| 8 | 旧平台的「去掉标签即恢复」语义被静默破坏 | 上层平台的恢复功能失效 | 列为**破坏性变更**，平台需改用 `TrashedVolume.spec.restore`（§8） |
| 9 | `trash=true` 但状态为 `Pending` 的 PVC 被忽略 | 永远不会被清理 | 直接删除（没有数据） |
| 10 | 快照了 PVC 的 labels 和 annotations | 增加复杂度，还要过滤系统注解 | 恢复所需的信息都从 PV 读取（容量、accessModes、volumeMode、storageClassName）。恢复后的 PVC 不保留原 labels，在文档中说明 |
| 11 | 没有说明配额影响 | `Released` 的 PV 不计入 ResourceQuota，回收站可能被用来绕过存储配额 | 在文档中说明；后续可按需增加指标或告警（不在本期范围） |

## 3. 生命周期

```mermaid
flowchart LR
    A["Bound PVC"] -->|"控制器：PV 改为 Retain 并标记托管"| B["托管 PV (Bound)"]
    B -->|"kubectl delete pvc / ns / helm uninstall<br/>(pvc-protection 等待 Pod 结束)"| C["PV Released"]
    C -->|"写 trashed-at/expire-at<br/>创建 TrashedVolume（仅一次）"| D["回收站中"]
    D -->|"租户设置 spec.restore=true"| E["校正 claimRef → 重建 PVC → Bound<br/>清理回收站标记，删除 TrashedVolume"]
    E --> B
    D -->|"到达 expire-at"| F["PV 改为 Delete，删除 TrashedVolume<br/>→ CSI 回收磁盘与 PV"]
```

## 4. 元数据约定（`internal/trash`）

| 位置 | Key | 含义 |
| --- | --- | --- |
| PVC / Namespace Label | `voltrash.scclabs.dev/trash=skip` | 不进入回收站：托管 PV 恢复为原回收策略并取消托管 |
| PVC Label | `voltrash.scclabs.dev/trash=true` | 旧平台兼容：控制器把 `expire-at` 复制到 PV 后删除 PVC |
| PV Label | `voltrash.scclabs.dev/managed=true` | 该 PV 由 voltrash 托管（已从 `Delete` 改为 `Retain`） |
| PV Label | `voltrash.scclabs.dev/trash=true` | 该 PV 在回收站中（用于 `kubectl get pv -l` 和缓存过滤） |
| PV Annotation | `voltrash.scclabs.dev/original-reclaim-policy` | 托管前的回收策略（只托管原策略为 `Delete` 的 PV） |
| PV Annotation | `voltrash.scclabs.dev/trashed-at` / `expire-at` | 进入回收站的时间和过期时间（RFC3339） |
| PV Annotation | `voltrash.scclabs.dev/trashed-volume` | 已创建的 `TrashedVolume` 名称；存在即表示「已创建过，不再补建」 |
| PV Annotation | `voltrash.scclabs.dev/namespace-uid` | 托管时 PVC 所在 Namespace 的 UID；入站时与现有 Namespace 的 UID 不一致（删后重建）就不创建 TV |
| PV Annotation | `voltrash.scclabs.dev/claim-uid` | 入站时记录的原 PVC UID；恢复中途 TV 消失时，用它把 PV 的 claimRef 改回去，使 PV 重新变为 `Released` |
| PVC Annotation | `voltrash.scclabs.dev/restored-from` | 恢复出的 PVC 的幂等标识 |

原 PVC 的 Namespace、名称和 UID 直接读取 `Released` PV 的 `spec.claimRef`，不再额外写入注解。

**托管边界**：只托管原回收策略为 `Delete` 的 PV。静态 `Retain` 卷保持原生行为，到期时也不会改为 `Delete`。

## 5. `TrashedVolume` CRD

- `voltrash.scclabs.dev/v1alpha1`，Namespaced，shortName `vt`
- CRD 放在 `charts/voltrash/crds/`，没有 status 子资源
- 名称：`<claimName 截断>-<claimUID 前 8 位>`，长度不超过 63

```yaml
apiVersion: voltrash.scclabs.dev/v1alpha1
kind: TrashedVolume
metadata:
  name: data-0-8f9e1a2b
  namespace: ws-demo
spec:
  # 控制器创建；CEL self == oldSelf 锁定
  claimName: data-0
  volumeName: pvc-8f9e1a2b-...
  capacity: 10Gi
  storageClassName: standard
  accessModes: [ReadWriteOnce]
  volumeMode: Filesystem
  trashedAt: "2026-12-05T02:00:00Z"
  expireAt: "2026-12-12T02:00:00Z"
  # 租户可修改
  restore: false            # 只能 false → true（CEL: oldSelf.restore implies self.restore）
  restoreClaimName: ""      # 可选，DNS-1123 校验；未填时使用 claimName
```

`additionalPrinterColumns`：`CLAIM`、`CAPACITY`、`STORAGECLASS`、`EXPIRES`、`RESTORE`、`AGE`。

```bash
kubectl get vt
kubectl patch vt data-0-8f9e1a2b --type=merge -p '{"spec":{"restore":true}}'
kubectl patch vt data-0-8f9e1a2b --type=merge -p '{"spec":{"restore":true,"restoreClaimName":"data-0-old"}}'
kubectl label pvc scratch voltrash.scclabs.dev/trash=skip   # 等 PV 回收策略变为 Delete 后再删除
```

## 6. 控制器

### 6.1 `ProtectReconciler`（以 PVC 为调谐对象，替换现有 `volume-trash` 控制器）

PVC 处于删除中（有 `deletionTimestamp`）时直接返回。

1. **Pending 状态**：如果带 `trash=true`，以 UID/RV 为前置条件删除 PVC；否则直接返回。
2. **Bound 状态**：读取 `spec.volumeName` 对应的 PV。
   - **跳过**：PVC 或所在 Namespace 带 `trash=skip` 时，如果 PV 已托管，则把回收策略改回 `original-reclaim-policy`，并移除 `managed` 和 `original-reclaim-policy`。
   - **托管**：PV 未托管且回收策略为 `Delete` 时，用 `Update`（带 RV）把回收策略改为 `Retain`，同时写入 `managed=true`、`original-reclaim-policy=Delete` 和 `namespace-uid`。已托管但 `namespace-uid` 缺失或不一致时补写。
   - **旧平台兼容**：PVC 带 `trash=true` 且 PV 已托管时：
     1. 把 PVC 上的 `expire-at` 和 `trashed-at`（如果有）复制到 PV 注解。
     2. 以 UID/RV 为前置条件删除 PVC。
   - **旧平台兼容（PV 未托管）**：PV 是静态 `Retain` 卷或所在 Namespace 带 `skip` 时，保持旧语义：到达 PVC 的 `expire-at` 后删除 PVC（没有 `expire-at` 时立即删除）。

调谐触发：Watch PVC，以及 Namespace 的 label 变化（映射到该 Namespace 下的所有 PVC）。

### 6.2 `TrashReconciler`（以 `managed=true` 的 PV 为调谐对象，同时 Watch `TrashedVolume` 并映射到 `spec.volumeName`）

1. 如果 `phase != Released` 或 `claimRef == nil`，直接返回。恢复完成的情况除外，见第 4 步。
2. **入站**（PV 上还没有 `trash=true`）：
   - 如果 PV 上没有 `expire-at`，用 `trash.Retention(claimRef.Namespace)` 计算；Namespace 不存在时回退到平台默认值。
   - 写入 `trash=true`、`trashed-at`、`expire-at` 和 `claim-uid`。
3. **建立视图**（PV 上还没有 `trashed-volume`）：
   - 如果 `claimRef.Namespace` 存在、不在删除中，且其 UID 等于 PV 上的 `namespace-uid`，创建 `TrashedVolume`（忽略 `AlreadyExists`）。UID 不一致说明 Namespace 被删后重建过，不创建 TV。
   - 无论是否创建成功，都写入 `trashed-volume=<name>`，确保**只尝试一次**。
4. **恢复**（读取 `trashed-volume` 对应的 TV，且 `tv.Spec.Restore` 为 true）：
   1. 校验 `tv.Namespace == claimRef.Namespace` 且 `tv.Spec.VolumeName == pv.Name`；不一致时发 Warning Event 并返回。
   2. 目标名 `target = restoreClaimName || claimName`。如果同名 PVC 已存在且不是由该 TV 恢复的（`restored-from` 不匹配），在 TV 上发 Warning Event `RestoreConflict` 并返回。
   3. 删除之前为其他 `restoreClaimName` 创建、但尚未 Bound 的 PVC（`restored-from` 指向该 TV）。
   4. 如果 `claimRef` 和 `{ns, target, uid:""}` 不一致，用 Update（带 RV）改写 claimRef。PV 会变为 `Available`，并预留给 `target`。
   5. 如果目标 PVC 不存在，按 TV 中的信息创建 PVC，设置 `volumeName=pv.Name` 和 `restored-from=tv.Name`。
   6. PVC 进入 `Bound` 后（该 PV 的事件会再次触发调谐，因此第 1 步需对带 `trash=true` 的 PV 放行），移除 PV 上的 `trash`、`trashed-at`、`expire-at` 和 `trashed-volume`，**保持 `Retain` 与托管状态**；然后以 UID/RV 为前置条件删除 TV。
5. **放弃的恢复**：PV 为 `Available`（已预留给目标名）但 TV 不存在（例如随 Namespace 一起被删）时，把 claimRef 的 UID 改回 `claim-uid`，PV 控制器会把它重新标为 `Released`。这样既避免重建的同名 Namespace 中同名 PVC 绑定到旧数据，也保证 PV 到期后照常回收。
6. **到期**（没有进入恢复流程时）：
   - 未到期：`RequeueAfter: expire - now`。
   - 已到期，且 `phase == Released`：用 Update（带 RV，防止和恢复流程并发冲突）把回收策略改回 `original-reclaim-policy`，并移除 `managed` 和 `trash`；如果 TV 存在，再以前置条件删除 TV。之后由 PV 控制器和 CSI 删除磁盘与 PV。

不变式：控制器从不删除 PV 对象，也不调用存储接口。

## 7. RBAC 与部署

- **控制器 ClusterRole**：
  - `persistentvolumes`：get/list/watch/update/patch（不包含 delete）
  - `persistentvolumeclaims`：get/list/watch/create/delete
  - `trashedvolumes`：全部
  - `events`：create/patch
  - `namespaces`、`workspaces`：只读
  - 移除对 `pods` 的权限
- **租户聚合角色**：
  - `aggregate-to-view`：`trashedvolumes` 的 get/list/watch
  - `aggregate-to-edit` 和 `aggregate-to-admin`：额外授予 patch/update
  - 不授予 create 和 delete
- **移除** `admission-policy.yaml` 及 `admissionPolicy.*` values，同时取消对 Kubernetes 1.30+ 的依赖。
- **卸载**：`helm uninstall` 不会删除 CRD；托管 PV 会继续保持 `Retain`，这是安全方向。如需彻底卸载，README 中提供一条命令，把 `managed=true` 的 PV 恢复为原回收策略。`Released` 的 PV 会因此被立即回收，执行前需要确认。
- **已知窗口期**：新 PV 从绑定到被托管有数秒窗口，这期间删除 PVC 仍会硬删除。`trash=skip` 和删除操作之间也存在竞争，但结果是数据进入回收站，属于安全方向。

## 8. 迁移与兼容

- 升级后，存量的 `trash=true` PVC 会被一次性转入新流程，并保留原 `expire-at`。
- **破坏性变更**：上层平台不能再通过「去掉标签」恢复数据，需要改为设置 `TrashedVolume.spec.restore`，并通过 `kubectl get vt` 或 TV 的 API 展示回收站。需要和平台侧同步排期。
- 需要同步更新 `AGENTS.md` 的核心规则：
  - 删除数据的动作从删除 PVC 变为「到期后把 PV 改为 `Delete`」
  - Pod 占用保护交由 pvc-protection 处理

## 9. 实施步骤

1. `api/v1alpha1`：`TrashedVolume` 类型及 CEL 校验，执行 `make manifests generate`，在 `cmd/main.go` 中注册 scheme。
2. `internal/trash`：新增常量、`ExpireAtFrom(annotations)`、TV 命名函数；保留 `Retention`。
3. `internal/controller`：
   - `protect_controller.go` 替换 `persistentvolumeclaim_controller.go`
   - 新增 `trash_controller.go`
   - 在 `main.go` 中注册两个控制器和 EventRecorder
4. Chart 与 Kustomize：
   - 新增 `crds/`、`aggregated-roles.yaml`
   - 更新 `clusterrole.yaml` 和 `config/rbac`
   - 删除 admission policy
   - 更新 values、README 和 AGENTS.md
5. envtest 场景。envtest 中没有 PV 控制器，需要用 `Status().Update` 模拟 `Released`、`Bound`、`Available` 等状态：
   1. Bound 时自动托管；跳过静态 `Retain` 卷
   2. 删除后 `Released` → TV 创建一次；Namespace 删除后重建不会补建 TV
   3. 恢复：原名恢复、改名恢复、同名冲突发 Event、claimRef 随目标名校正
   4. 到期改为 `Delete`，恢复中的卷不会过期
   5. `trash=skip` 时还原回收策略；旧 `trash=true` 迁移时保留 `expire-at`
   6. 最后执行 `make test lint helm-lint helm-template`，并在 bz1-dev1 上用真实 CSI 做端到端验证：删除、恢复、到期、删除 Namespace
