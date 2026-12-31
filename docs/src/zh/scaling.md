# 扩缩容

## 为每个字段指定一个写入方

使用 Kubernetes 服务端应用时，各客户端通过 `fieldManager` 标识自己。为 GitOps 指定独立名称，从清单中删除已委托的字段，即使值为零也要删除。迁移现有实例前先检查 `metadata.managedFields`。唯一的所有者放弃字段时，Kubernetes 可能将其恢复为默认值。

| 写入方 | 负责的字段 |
| --- | --- |
| GitOps，例如 `argocd-controller` | Pod、存储、调度、配置、扩缩容策略、核心副本数、Cluster 的 `spec.readersPerShard` 和未委托的其他数量字段 |
| 获得授权的运维人员或定时任务 | 仅在 Sentinel 上通过 `/scale` 写入 `spec.readReplicas` |
| `valkey-shard-autoscaler` | 只写入 `ValkeyCluster` 的 `spec.shards` |
| `valkey-operation-executor` | 写入 `status.operation`、`status.topologyRetries` 和 `status.completedRestoreUid`，并校验资源版本 |
| `valkey-cluster-controller` 和 `valkey-sentinel-controller` | 状态中的成员、数量、阶段、条件和编号计数器 |

`valkey-cluster-role-labels` 和 `valkey-sentinel-role-labels` 负责更新 Pod 角色。GitOps 不应写入这些标签。执行器按实例串行处理拓扑变更、ACL 更新、备份期间的拓扑锁定和恢复操作。

## 调整只读副本数

在 preview.9 中，两种拓扑的专用只读副本数都默认为 0，此时由核心副本提供读服务。只读副本不能晋升为主节点。每个只读副本都需要一个 Pod 和一个 PVC。

### Cluster 按分片配置

用 `spec.readersPerShard` 为每个分片指定相同的只读副本数。Cluster 不提供 `/scale` 子资源。例如，3 个分片各配 2 个只读副本，共需 6 个只读副本。调整分片数时，只读副本总数也会随之变化。规划容量时，确保成员总数满足 `shards * (1 + replicasPerShard + readersPerShard) <= 2048`。启用分片自动扩容时，也要按 `maxShards` 核算。

### Sentinel 按总数调整

`spec.readReplicas` 指定整个 Sentinel 拓扑的只读副本总数（0 至 100）。只有 Sentinel 提供 `/scale` 子资源。可以用 `kubectl scale` 手动调整，也可以安排定时任务在高峰前扩容。调整只读副本数不会改变核心副本数或投票节点数。

```sh
kubectl scale valkeysentinel/prod-sentinel --replicas=3
kubectl get vks prod-sentinel -o yaml --show-managed-fields
kubectl get pods -l valkey-cube.io/target=prod-sentinel,valkey-cube.io/tier=reader
```

通过 RBAC 委托扩缩容时，可在命名空间内用 Role 授予对 `valkey.valkey-cube.io` API 组中 `valkeysentinels/scale` 的 `get` 和 `update` 权限。使用补丁的客户端还需要 `patch` 权限。无需授予修改整个拓扑的权限。若由定时任务接管，请在 GitOps 清单中省略 `spec.readReplicas`。

`/scale` 写入 `spec.readReplicas`，通过 `status.readReplicas` 返回尚未进入终止流程的只读副本数。`status.readerSelector` 按 `valkey-cube.io/kind`、`valkey-cube.io/target` 和 `valkey-cube.io/tier=reader` 筛选 Pod。就绪数量见 `status.readyReadReplicas`。

不建议用 HPA 根据 CPU 利用率的短期波动调整只读副本数。创建卷和同步数据都需要时间，同步本身也会增加负载。

**预留存储空间。** 两种拓扑的 `spec.storage.retentionPolicy.whenScaled` 都默认为 `Retain`。缩容后，已下线的只读副本仍会留下 PVC。再次扩容时，新副本会使用新的编号，反复扩缩容会积累带编号的 PVC，持续占用存储空间。设置定时任务前，请检查[保留策略](operations.md)和存储配额。

## Service 切换与就绪条件

- 从零扩容时，读 Service 继续选择已验证的核心副本。至少一个只读副本必须已就绪，正在跟随已确认的主节点，复制链路正常且同步已完成。Operator 在后续观测中确认该 Pod 已带有提供服务所需的标签后，才切换选择器。
- 缩至零时，读 Service 切回已验证且带有服务标签的核心副本。此时可能仍有只读 Pod 在运行。等待核心副本端点发布期间，可能显示 `AwaitingCoreReplicaEndpoint`。

**每次计划下线只读副本时**，包括缩容后仍保留部分只读副本的情况，控制器都要确认 EndpointSlice 已发布通过验证的接替端点（保留的只读副本或核心副本），且待下线副本的端点已撤下。两项都确认后，控制器才开始计时，至少等待 2 秒再驱逐 Pod。

`ReadServiceAvailable=True` 表示当前读 Service 选择器至少匹配一个已验证且就绪的副本，且该 Service 拥有的 EndpointSlice 已发布对应端点。EndpointSlice 须提供名为 `valkey` 的 TCP 6379 端口。端点的命名空间、名称、UID 和 IP 须与 Pod 一致，且须满足 `ready: true`，不能标记为 `terminating: true` 或 `serving: false`。仍指向旧 Service 或旧 Pod UID 的记录不计入。

拓扑从首次启动起就要等目标副本池发布读端点才能报告 `Ready`。Operator 还会独立检查 Sentinel 的 `<name>-vks-primary` 或 Cluster 的 `<name>-vkc-client` 是否已在 EndpointSlice 中发布通过验证的端点。即使 `ReadServiceAvailable=True`，该 Service 缺少合格端点时拓扑仍为 `Ready=False`。切换期间，原副本池也可能仍能提供读服务。

选择器和 EndpointSlice 分别更新，读服务可能短暂中断。端点发布和控制器的 2 秒宽限期都无法保证每个节点的数据平面已更新，也无法保证已有连接完成请求或保持连接。客户端应支持重试和重连。

| `ReadServiceAvailable` 原因 | 观测结果 |
| --- | --- |
| `ServingCore` 或 `ServingReaders` | 目标副本池已有通过验证的读端点。 |
| `AwaitingReader` 或 `AwaitingCoreReplica` | 原副本池仍有通过验证的端点，正在等待目标副本满足选择条件。 |
| `SwitchingToReaders` 或 `SwitchingToCore` | 正在等待确认选择器已切换至目标副本池。 |
| `AwaitingReadEndpoint` | 选择器已匹配，但尚无已发布的端点通过检查。 |
| `NoVerifiedReplica` | 暂无已验证且带有服务标签的副本。 |
| `UnsafeTopology` | Operator 无法确认流量安全。槽位归属冲突或 Sentinel 失去共识时，两个 Service 都可能暂时没有端点。 |

## Sentinel 投票节点清理

Sentinel 投票节点可能继续上报已下线的读副本。`SENTINEL RESET` 在清理过期记录时也会清空对等节点列表。每次重置一个节点前，Operator 都会确认其余健康投票节点达到法定票数且能相互发现。重新发现期间，`CKQUORUM` 可能因为计入下一个待重置节点而成功。此时可查看 `Progressing` 状况的 `AwaitingSentinelQuorum` 原因。

当 `spec.quorum` 等于 `spec.sentinelReplicas` 时，所有投票节点都必须在线。Operator 跳过重置，在过期记录仍存在时通过 `Degraded` 状况报告 `SentinelCleanupDeferred`，并在正常协调周期内复查。健康的拓扑可以保持 `Ready`。数据 Pod 升级、证书重载和回切仍按各自的安全条件执行。重启投票节点仍须确保其余节点达到法定票数。

## 调整 Cluster 分片数

可以自行指定 `spec.shards`，也可以启用 `spec.shardAutoscaling` 并在 GitOps 清单中省略 `spec.shards`。自动扩缩容控制器不会强制接管字段。遇到冲突时，控制器保留当前值并发出 `ShardAutoscalingConflict` 事件，请求成功时发出 `ShardAutoscaled` 事件。以下示例启用自动扩缩容并沿用默认阈值。

```yaml
spec:
  config:
    maxmemory: 2gb
  shardAutoscaling:
    enabled: true
    minShards: 3
    maxShards: 12
    memoryScaleOutPercent: 75
    memoryScaleInPercent: 35
    targetMemoryUtilizationPercent: 70
    scaleOutStabilizationSeconds: 600
    scaleInStabilizationSeconds: 3600
    cooldownSeconds: 1800
    allowAutomaticScaleIn: false
```

策略默认关闭。启用后，准入检查要求 `minShards <= shards <= maxShards`，且缩容阈值低于扩容阈值。控制器只在 Cluster 健康且没有进行中的操作时评估策略。

控制器取每个主节点已用内存和常驻内存中的较大值，除以正数 `maxmemory` 和 Pod 内存上限中的较小值。只设置一项上限时就用该项。两项都未设置或读数不完整时，控制器会清空采样记录。最终按所有主节点中的最高利用率判断。

按默认阈值，内存利用率连续 600 秒达到或超过 75% 时，控制器建议扩容。自动缩容要求 `allowAutomaticScaleIn: true`，且利用率连续 3600 秒不超过 35%。最新利用率乘以原分片数再除以目标分片数，结果须不超过 70%。冷却时间为 1800 秒。管理器重启会清空内存中的采样记录。

## 迁移前检查法定多数和内存余量

启用 `strictZoneQuorum: true` 后，即使失去主节点最多的一个可用区，剩余主节点也须超过半数。Webhook 按指定可用区均匀分布的情况计算。迁移前，规划器还会检查主节点实际所在的可用区。

| 3 个区内的主节点分布 | 剩余数量 | 所需票数 | 结果 |
| --- | --- | --- | --- |
| 1、1、1 | 2 | 2 | 允许 3 个分片 |
| 2、1、1 | 2 | 3 | 跳过 4 个分片 |
| 2、2、1 | 3 | 3 | 允许 5 个分片 |

因此，自动扩容时分片数可由 3 直接增加到 5。要允许这次变更，`maxShards` 至少应设为 5。规划器还会检查槽覆盖情况，等待进行中的迁移结束。

缩容涉及槽迁移时，规划器按迁出槽数占源节点槽总数的比例估算迁入数据占用的内存和常驻内存。计算时累加所有迁入量，不扣除计划迁出的部分。每个目标节点两项预测值中较大值的 110% 不得超过内存上限的 85%。读数缺失或容量不足时，规划器会以 `MemoryCeilingExceeded` 为由阻止迁移。此时若调高 `spec.config.maxmemory`，Operator 会等新采样确认余量充足后再迁移槽。删除分片前请检查 [PVC 保留策略](operations.md)。

稳定窗口只判断实际采集的样本，采样空洞不代表持续满足阈值。`targetMemoryUtilizationPercent` 默认 70，限制扩缩后的预计利用率。
