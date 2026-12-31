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

Sentinel 仅将专用只读副本缩至零时，即使有只读副本不可达，Operator 也会先将 `<name>-vks-read` 切换到已验证的核心副本。`Fixed` 和 `HpaDelegated` 两种模式均适用。Operator 会再次检查选择器并等待成员就绪后再驱逐只读副本。因此，`status.readReplicas` 仍大于零时，读服务就可能已经恢复。若没有通过验证的核心副本，读 Service 将没有端点。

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
