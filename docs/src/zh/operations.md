# 运维

## 查看拓扑状态

```sh
kubectl describe vkc prod-cluster
kubectl get vkc prod-cluster -o yaml
kubectl get pods,pvc -l valkey-cube.io/target=prod-cluster -L valkey-cube.io/tier,valkey-cube.io/role
kubectl -n valkey-cube-system logs deployment/valkey-cube-controller-manager
```

比较 `status.observedGeneration` 和 `metadata.generation`，查看 `status.conditions` 中的原因和消息。如果有操作正在执行，检查 `status.operation` 下的 `kind`、`phase`、`currentStepId` 和 `message`。即使 Pod 通过 TCP 探测，拓扑仍可能缺少主节点或存在未分配的槽。

Cluster 需要比较 `status.readyShards` 与 `spec.shards`。Sentinel 需要检查 `status.currentPrimary`、`status.readyDataNodes` 和 `status.readySentinels`。两种拓扑都通过 `status.readyReadReplicas` 报告已就绪的只读副本数。

## 监控管理器

默认部署通过 `valkey-cube-system` 命名空间中的 `valkey-cube-controller-manager-metrics-service` 提供 HTTPS 指标接口，端口为 8443，路径为 `/metrics`。管理器会检查身份和权限。可将 `valkey-cube-metrics-reader` 集群角色绑定到采集账号，授予对非资源路径 `/metrics` 的 `get` 权限。HTTP 存活探针和就绪探针使用 8081 端口的 `/healthz` 和 `/readyz`。注册 Webhook 后，就绪探针还会检查 Webhook 服务是否已启动。

| 指标 | 含义 |
| --- | --- |
| `valkey_cube_target_healthy` | 观测结果健康时为 1，否则为 0 |
| `valkey_cube_target_phase_info` | 值为 1，`phase` 标签记录当前阶段 |
| `valkey_cube_desired_shards` | Cluster 目标分片数 |
| `valkey_cube_ready_shards` | Cluster 已就绪分片数 |
| `valkey_cube_ready_members` | 按 `tier` 统计已就绪成员，取值为 `core`、`reader` 或 `sentinel` |
| `valkey_cube_read_replicas` | 当前只读副本数 |
| `valkey_cube_ready_read_replicas` | 已就绪只读副本数 |
| `valkey_cube_max_replication_lag_bytes` | 已知最大复制延迟，单位为字节 |
| `valkey_cube_operation_in_progress` | 有操作正在执行时为 1，否则为 0 |
| `valkey_cube_operations_total` | 按 `kind`、`operation_kind` 和 `status` 统计执行次数 |
| `valkey_cube_unplanned_failovers_total` | 观测到的计划外主节点切换次数 |

实例指标带有 `namespace`、`name` 和 `kind` 标签。两个分片数指标省略 `kind`。所有副本的延迟都未知时，不输出延迟指标样本。

## 采集 Valkey Pod 指标

将 `spec.metrics.enabled` 设为 `true`，为每个成员添加 `redis_exporter` 容器。以下配置还会创建 `monitoring.coreos.com/v1` 的 `ServiceMonitor`。启用前请安装对应 CRD。

```yaml
spec:
  metrics:
    enabled: true
    image: oliver006/redis_exporter:v1.101.1
    includeClusterSlotStats: false
    serviceMonitor:
      enabled: true
      interval: 30s
      scrapeTimeout: 10s
      additionalLabels:
        release: monitoring
```

无头 Service 名为 `<name>-vkc-metrics` 或 `<name>-vks-metrics`。ServiceMonitor 按实例及 `valkey-cube.io/component=metrics` 标签选择服务，采集名为 `metrics` 的 9121 端口。请按 Prometheus 的选择器调整 `additionalLabels`。用 `spec.metrics.resources` 设置采集容器的资源请求和上限。逐槽统计默认关闭，只对 Cluster 生效。

## 暂停自动变更

```sh
kubectl patch vkc prod-cluster --type=merge -p '{"spec":{"maintenance":{"paused":true,"reason":"CSI maintenance"}}}'
kubectl wait --for=condition=Paused vkc/prod-cluster --timeout=2m
```

控制器继续观测实例，保留已下发操作的进度，暂停计划内变更。Valkey 自身的故障转移和已经下发的操作仍可继续。用户、备份和恢复控制器等待目标恢复。恢复前请核对期望配置，避免 Operator 覆盖需要保留的手动修改。

```sh
kubectl patch vkc prod-cluster --type=merge -p '{"spec":{"maintenance":{"paused":false,"reason":null}}}'
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m
```

## 恢复成员卷

当 `status.phase` 为 `RecoveryRequired` 时，先检查 `status.members`、Pod 日志和 PVC。启动脚本会核对卷上的实例 UID、Pod 名称和卷代次，还会检查 Cluster 节点 ID 和 Sentinel 投票节点 ID。退出码 78 表示卷未通过安全检查，79 表示节点身份无效。

1. 确认其他成员仍有可用副本，或确认可以[从备份恢复](backup-and-restore.md)。新空卷无法找回已丢失的最后一份数据。继续前检查 `whenReplaced`。
2. 找到故障成员的 `name`、`incarnation`、`pvcName` 和 `pvcUid`。如果 PVC 仍存在，请核对其 UID。规划器优先使用当前 PVC 的 UID，申领丢失时使用记录中的 UID。
3. 将核实后的值填入下方注解。控制器会校验成员身份，将卷代次加一并申请新卷。备份或恢复操作锁定拓扑时，控制器会等待。

```sh
kubectl annotate vkc prod-cluster 'valkey-cube.io/replace-member-volume=<member-name>:<incarnation>:<pvc-uid>' --overwrite
kubectl get vkc prod-cluster -w
```

新成员就绪后，核对 PVC 和复制状态。运行 `kubectl annotate vkc prod-cluster valkey-cube.io/replace-member-volume-` 移除请求。

## 保留卷和备份

在 `spec.storage.retentionPolicy` 中，`whenScaled` 控制缩容时的卷处理，`whenDeleted` 控制删除拓扑时的卷处理，`whenReplaced` 控制替换卷时如何处理旧卷。三项均默认为 `Retain`，也可设为 `Delete`。投票节点可单独设置 `spec.sentinelStorage.retentionPolicy`。操作进行期间，Webhook 会拒绝将保留策略改为 `Delete`。设置 `whenDeleted: Retain` 时，Operator 不会在 PVC 上设置级联删除的所有者引用。

`ValkeyBackup.spec.ttlSeconds` 指定备份完成后多久删除记录，默认不设置，最小值为 3600 秒。`artifactRetentionPolicy` 默认为 `Retain`。选用 `Delete` 时，删除备份记录也会触发对应 S3 前缀下的对象或快照删除。清理定时备份记录时也适用此策略。管理器的 `--backup-job-ttl-seconds` 单独控制已结束 Job 的保留时间。
