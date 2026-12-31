# 扩缩容

## 为每个字段指定一个写入方

使用 Kubernetes 服务端应用时，各客户端通过 `fieldManager` 标识自己。为 GitOps 指定独立名称，从清单中删除已委托的字段，即使值为零也要删除。迁移现有实例前先检查 `metadata.managedFields`。唯一的所有者放弃字段时，Kubernetes 可能将其恢复为默认值。

| 写入方 | 负责的字段 |
| --- | --- |
| GitOps，例如 `argocd-controller` | Pod、存储、核心副本数、调度、配置、扩缩容策略和固定数量 |
| HorizontalPodAutoscaler，通常为 `kube-controller-manager` | 通过 `/scale` 写入 `spec.readReplicas` |
| `valkey-shard-autoscaler` | 只写入 `ValkeyCluster` 的 `spec.shards` |
| `valkey-operation-executor` | 写入 `status.operation`、`status.topologyRetries` 和 `status.completedRestoreUid`，并校验资源版本 |
| `valkey-cluster-controller` 和 `valkey-sentinel-controller` | 状态中的成员、数量、阶段、条件、只读副本选择器和编号计数器 |

`valkey-cluster-role-labels` 和 `valkey-sentinel-role-labels` 负责更新 Pod 角色。GitOps 不应写入这些标签。执行器按实例串行处理拓扑变更、ACL 更新、备份期间的拓扑锁定和恢复操作。

## 调整只读副本数

两种拓扑默认使用 `readerScaleMode: Fixed` 和 `readReplicas: 0`。Cluster 支持 0 至 200 个只读副本，Sentinel 支持 0 至 100 个。接入 HPA 前可先测试扩缩容子资源。每增加一个只读副本都需要一个 PVC。

```sh
kubectl scale valkeycluster/prod-cluster --replicas=3
kubectl get vkc prod-cluster -o yaml --show-managed-fields
kubectl get pods -l valkey-cube.io/target=prod-cluster,valkey-cube.io/tier=reader
```

Cluster 和 Sentinel 在 `Fixed` 和 `HpaDelegated` 两种模式下采用相同的读 Service 切换流程。

- 从零扩容时，读 Service 继续选择已验证的核心副本。至少一个只读副本必须已就绪，正在跟随已确认的主节点，复制链路正常且同步已完成。Operator 在后续观测中确认该 Pod 已带有提供服务所需的标签后，才切换选择器。
- 缩至零时，已验证的核心副本带上服务标签后，Operator 就会切换选择器。只有再次确认选择器已指向核心副本，且已有核心副本端点发布后，才会撤下待回收且仍通过验证的只读副本的服务标签。等待期间可能显示 `AwaitingCoreReplicaEndpoint`。不可达的只读副本会失去服务标签，但可能延迟驱逐。即使 `status.readReplicas` 仍大于零，读 Service 也可能已切回核心副本。

`ReadServiceAvailable=True` 表示当前读 Service 选择器至少匹配一个已验证且就绪的副本，且该 Service 拥有的 EndpointSlice 已发布对应端点。EndpointSlice 须提供名为 `valkey` 的 TCP 6379 端口。端点的命名空间、名称、UID 和 IP 须与 Pod 一致，且须满足 `ready: true`，不能标记为 `terminating: true` 或 `serving: false`。仍指向旧 Service 或旧 Pod UID 的记录不计入。

从首次启动开始，拓扑都要等目标副本池发布符合条件的端点后才会报告 `Ready`。切换期间原副本池可能仍可用。选择器和 EndpointSlice 分别更新，读服务可能短暂中断。发布端点无法保证所有端点都可用，也无法证明每个节点的 kube-proxy 或其他代理已完成更新。客户端应能重试并重新连接。

| 原因 | 观测结果 |
| --- | --- |
| `ServingCore` 或 `ServingReaders` | 目标副本池已有通过验证的读端点。 |
| `AwaitingReader` 或 `AwaitingCoreReplica` | 原副本池仍有通过验证的端点，正在等待目标副本满足选择条件。 |
| `SwitchingToReaders` 或 `SwitchingToCore` | 正在等待确认选择器已切换至目标副本池。 |
| `AwaitingReadEndpoint` | 选择器已匹配，但尚无已发布的端点通过检查。 |
| `NoVerifiedReplica` | 暂无已验证且带有服务标签的副本。 |
| `UnsafeTopology` | Operator 无法确认流量安全。槽位归属冲突或 Sentinel 失去共识时，两个 Service 都可能暂时没有端点。 |

Sentinel 投票节点可能继续上报已下线的读副本。`SENTINEL RESET` 在清理过期记录时也会清空对等节点列表。每次重置一个节点前，Operator 都会确认其余健康投票节点达到法定票数且能相互发现。重新发现期间，`CKQUORUM` 可能因为计入下一个待重置节点而成功。此时可查看 `Progressing` 状况的 `AwaitingSentinelQuorum` 原因。

当 `spec.quorum` 等于 `spec.sentinelReplicas` 时，所有投票节点都必须在线。Operator 跳过重置，在过期记录仍存在时通过 `Degraded` 状况报告 `SentinelCleanupDeferred`，并在正常协调周期内复查。健康的拓扑可以保持 `Ready`。数据 Pod 升级、证书重载和回切仍按各自的安全条件执行。重启投票节点仍须确保其余节点达到法定票数。

交由 HPA 管理前，先启动至少一个只读副本。在 GitOps 清单中设置 `spec.readerScaleMode: HpaDelegated`，省略 `spec.readReplicas`，并单独创建 HPA。按 CPU 利用率扩缩容时，须为只读 Pod 的容器配置 CPU 请求量，集群也须提供资源指标 API。示例将 CPU 利用率目标设为 60%，只读副本数限制在 1 至 6 个。

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: prod-cluster-readers
spec:
  scaleTargetRef:
    apiVersion: valkey.valkey-cube.io/v1alpha1
    kind: ValkeyCluster
    name: prod-cluster
  minReplicas: 1
  maxReplicas: 6
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 60
```

`/scale` 写入 `spec.readReplicas`，通过 `status.readReplicas` 返回尚未进入终止流程的只读副本数。`status.readerSelector` 按 `valkey-cube.io/kind`、`valkey-cube.io/target` 和 `valkey-cube.io/tier=reader` 筛选 Pod。就绪数量见 `status.readyReadReplicas`。操作不会改变核心副本数、分片数或投票节点数。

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
    cpuScaleOutPercent: 80
    targetMemoryUtilizationPercent: 70
    scaleOutStabilizationSeconds: 600
    scaleInStabilizationSeconds: 3600
    cooldownSeconds: 1800
    allowAutomaticScaleIn: false
```

策略默认关闭。启用后，准入检查要求 `minShards <= shards <= maxShards`，且缩容阈值低于扩容阈值。控制器只在 Cluster 健康且没有进行中的操作时评估策略。

控制器取每个主节点已用内存和常驻内存中的较大值，除以正数 `maxmemory` 和 Pod 内存上限中的较小值。只设置一项上限时就用该项。两项都未设置或读数不完整时，控制器会清空采样记录。最终按所有主节点中的最高利用率判断。分片扩缩容目前不采集 CPU 数据，`cpuScaleOutPercent` 不会触发扩容。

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
