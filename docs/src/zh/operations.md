# 运维

## 查看拓扑状态

```sh
kubectl describe vkc prod-cluster
kubectl get vkc prod-cluster -o yaml
kubectl get pods,pvc -l valkey-cube.io/target=prod-cluster -L valkey-cube.io/tier,valkey-cube.io/role
kubectl -n valkey-cube-system logs deployment/valkey-cube-controller-manager
```

比较 `status.observedGeneration` 和 `metadata.generation`，查看 `status.conditions` 中的原因和消息。如果有操作正在执行，检查 `status.operation` 下的 `kind`、`phase`、`currentStepId` 和 `message`。即使 Pod 通过 TCP 探测，拓扑仍可能缺少主节点或存在未分配的槽。

Cluster 需要比较 `status.readyShards` 与 `spec.shards`。Sentinel 需要检查 `status.currentPrimary`、`status.readyDataNodes` 和 `status.readySentinels`。已就绪的只读副本数在 Cluster 中由 `status.readyReaders` 表示，在 Sentinel 中由 `status.readyReadReplicas` 表示。

若 `Ready=False`，请分别检查两个 Service。`ReadServiceAvailable=True` 只表示当前读 Service 有可用端点。若 `Progressing` 的原因为 `AwaitingReadEndpoint`，请核对目标副本池与读 Service 选择器。由核心副本提供读服务时，只读副本数为零也属正常。拓扑就绪还要求 Cluster 的客户端 Service 或 Sentinel 的主节点 Service 已发布通过验证的端点。详见 [Service 切换与就绪条件](scaling.md#service)。

```sh
kubectl get service prod-cluster-vkc-client prod-cluster-vkc-read -o yaml
kubectl get endpointslices -l 'kubernetes.io/service-name in (prod-cluster-vkc-client,prod-cluster-vkc-read)' -o yaml
```

检查 Sentinel 时，将上面的两个名称换成 `<name>-vks-primary` 和 `<name>-vks-read`。核对 EndpointSlice 所属 Service 的 UID、Pod 的 UID 和 IP、端口及端点状态。若管理器日志显示列举请求被拒绝，请检查其对 `endpointslices.discovery.k8s.io` 的 `list` 权限。若端点已发布但请求失败，请从客户端所在网络测试连接，并检查代理是否已更新。

若 Sentinel 报告 `AwaitingSentinelQuorum`，请确认除待重置节点外，其余投票节点之间能相互通信。若 `spec.quorum` 要求全部节点投票，即使 `Ready=True`，过期记录也可能触发 `SentinelCleanupDeferred`。干预前请查看 `Degraded` 消息。手动执行 `SENTINEL RESET` 也会清空对等节点列表，可能导致票数暂时不足。

### 检查积压的拒绝登录事件

```sh
kubectl get vku app-reader -o yaml
kubectl get events --field-selector involvedObject.kind=ValkeyUser,reason=AclAuthenticationDenied -o yaml
```

若 ACL 已生效但创建事件失败，已禁用的用户会保持 `Ready=False`，原因为 `AclEventPending`，`status.appliedRevision` 暂不更新。删除用户时，终结器会等待事件送达。此时仍可更新 ACL。重新启用用户或发起删除请求后，待写入的记录仍会保留。`status.pendingDenials` 最多保留 2048 条，超限时丢弃最早记录并写警告日志。

在管理器日志中查找 `Will retry AclAuthenticationDenied`。恢复 API 访问和创建核心 API 事件的权限，减少后续变更，观察积压记录是否逐步清空。请勿手动清除状态或终结器。按 UID 和版本核对[每个成员的确认记录](security.md)。

Kubernetes 仅在有限时间内保留事件。请在集群的事件保留期结束前导出审计记录。已确认送达的事件过期后，控制器不会重新创建。用户状态用于跟踪投递进度，用户删除后状态也随之消失。

### 拓扑操作失败后何时重试

若单独管理 CRD，请在升级管理器前更新 Cluster 和 Sentinel 的 CRD，以便 Kubernetes 保存 `status.topologyRetries`。

Cluster 和 Sentinel 的 `status.operation` 显示当前或最近一次操作。`status.topologyRetries` 按拓扑操作类型记录最近一次可重试的失败。若目标 UID、资源代次、计划和步骤均未改变，首次失败后等待 5 秒，随后依次等待 10、20、40、80、160 秒，最长 300 秒。等待时间从该条记录的 `updatedAt` 算起。收到监听事件或管理器重启时，等待时间和尝试次数 `attempt` 均会保留。重试成功后，Operator 会清除该条记录。

例如，若 ResourceQuota 拒绝重建丢失的 Cluster 副本 Pod，即使 `status.operation` 已显示 `AclSync`，仍可查看 `ConfigSync` 的重试记录。此时撤销权限仍能断开用户在可达成员上的连接。腾出足够的配额后，Operator 会在下次重试时再次核对原 PVC 的身份，再创建 Pod。若创建请求的响应丢失，操作会保持 `Dispatched`，直到 Operator 能确认结果。仅凭超时不会再次创建 Pod。

### 配置更新成功后为何仍显示 Stabilizing

即使 `ConfigSync` 操作成功，`Ready` 也可能仍为 `False`。请查看状态条件的消息。若原因为 `Stabilizing` 且消息为 `Waiting for continuous target health`，说明 Operator 正在观察候选副本，判断能否自动回切。默认要求连续健康 300 秒，因此等待超过 90 秒也属正常。重试前先在每个数据节点上用 `CONFIG GET` 核对修改的参数。

等待时长由[回切配置](topologies.md)控制。主节点切换、健康检查失败或副本重启都可能使观察时间重新计算。管理器只在内存中保存观察记录。若同样显示 `Stabilizing`，但消息为 `Waiting for certificate reload`，则等待时间由 `spec.tls.autoReloadIntervalSeconds` 控制，默认为 60 秒。

## 监控管理器

默认部署通过 `valkey-cube-system` 命名空间中的 `valkey-cube-controller-manager-metrics-service` 提供 HTTPS 指标接口，端口为 8443，路径为 `/metrics`。管理器会检查身份和权限。可将 `valkey-cube-metrics-reader` 集群角色绑定到采集账号，授予对非资源路径 `/metrics` 的 `get` 权限。HTTP 存活探针和就绪探针使用 8081 端口的 `/healthz` 和 `/readyz`。注册 Webhook 后，就绪探针还会检查 Webhook 服务是否已启动。

Helm Chart 默认使用管理器自行生成的指标证书。若需为指标 Service 的 DNS 名称签发证书，请在 `metrics.enabled=true` 和 `certManager.enabled=true` 时设置 `metrics.useCertManager=true`。Chart 会创建 `metrics-certs` 证书，将对应的 `metrics-server-cert` Secret 以只读方式挂载到 `/tmp/k8s-metrics-server/metrics-certs`，并通过 `--metrics-cert-path` 指定此目录。两个资源名均带有 Helm 发布名前缀。请配置采集端信任该自签名证书。如果已在 `manager.env` 中引用该 Secret，请在升级时启用此选项以保留证书。

Webhook 单独使用 `serving-cert` 证书。关闭 `webhook.enabled` 不影响指标证书。关闭 `certManager.enabled` 会禁用验证 Webhook，已启用的指标接口则改用管理器自行生成的证书。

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

首次观测 Cluster 或 Sentinel 时，计划外主节点切换计数从零开始，首次更新状态前观测到的切换也会计入。删除实例后，对应的指标序列消失。以新 UID 重建实例或重启管理器会重置计数。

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

控制器继续观测实例，保留已下发操作的进度，暂停计划内变更。控制器仍会根据已核验的角色和复制链路更新 Pod 路由标签，让 Service 及时移除不安全的端点。Valkey 自身的故障转移和已经下发的操作仍可继续。用户、备份和恢复控制器等待目标恢复。恢复前请核对期望配置，避免 Operator 覆盖需要保留的手动修改。

```sh
kubectl patch vkc prod-cluster --type=merge -p '{"spec":{"maintenance":{"paused":false,"reason":null}}}'
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m
```

## 处理 Sentinel 多主冲突

故障转移后，Sentinel 通过法定票数确定新主节点。旧主节点重新作为副本加入前，Operator 须确认新主节点的复制历史涵盖旧主节点的历史，或确认旧主节点的复制偏移量为零且所有数据库均为空。偏移量非零时，仅凭空键空间无法证明复制历史一致。重新加载 AOF 后，即使偏移量为零，也可能仍有数据。

若旧主节点可能保留新主节点缺失的写入，请查看 `RecoveryRequired=True` 条件和 Warning 事件。Operator 会撤下主节点和读 Service 的端点。停止客户端写入，包括通过直连发起的写入。**授权换卷前，务必保全两份数据。** 换卷会让旧卷退出当前拓扑。若设置了 `whenReplaced: Delete`，旧 PVC 也可能被删除。

1. 运行 `kubectl describe vks prod-sentinel`，核实法定票数、当选主节点、两个 Pod 和复制历史。比对两份数据，先处理仅存于一方的写入。若无法确定以哪份数据为准，请保留两个卷并继续排查。
2. 仅当冲突成员只有一个、没有下游副本且条件消息给出换卷建议时，才可继续。核对 `status.members` 中的成员名、卷代次和 PVC UID，以及实际 PVC 的身份。若身份不符或下一代 PVC 已存在，请保留相关卷并排查。
3. 确认以当选主节点的数据为准且另一份数据可以舍弃后，将条件消息中的完整注解写入 **ValkeySentinel**。维护暂停、备份锁或恢复锁可能推迟换卷。

```sh
kubectl annotate vks prod-sentinel 'valkey-cube.io/replace-member-volume=<member-name>:<incarnation>:<pvc-uid>' --overwrite
kubectl get vks prod-sentinel -w
```

检查新卷代次和 PVC UID，确认成员已从当选主节点复制数据、服务端点已恢复且 `Ready=True`。执行 `kubectl annotate vks prod-sentinel valkey-cube.io/replace-member-volume-` 移除换卷请求。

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

在 `spec.storage.retentionPolicy` 中，`whenScaled` 控制缩容时的卷处理，`whenDeleted` 控制删除拓扑时的卷处理，`whenReplaced` 控制替换卷时如何处理旧卷。三项均默认为 `Retain`，也可设为 `Delete`。投票节点可单独设置 `spec.sentinelStorage.retentionPolicy`。操作进行期间，Webhook 会拒绝将保留策略改为 `Delete`。PVC 不再依赖拓扑所有者引用。终结器删除卷前核对当前保留策略及 PVC UID，退役卷也适用。

`ValkeyBackup.spec.ttlSeconds` 指定备份完成后多久删除记录，默认不设置，范围为 3600 至 315360000 秒。`artifactRetentionPolicy` 默认为 `Retain`。选用 `Delete` 时，删除备份记录也会触发对应 S3 前缀下的对象或快照删除。清理定时备份记录时也适用此策略。

管理器默认不为备份 Job 设置 TTL。使用 `EphemeralPvc` 时，每个保留的备份 Pod 仍会占用暂存磁盘。若要清理已结束的 Job 和 Pod，同时保留备份记录和 S3 对象，可在管理器参数中追加 `--backup-job-ttl-seconds=3600`。此例预留一小时供控制器验证结果和运维人员查看日志。TTL 过短可能导致 Job 在验证前就被删除。通过 Helm 设置 `manager.args` 时，请一并保留原有参数。

## Cluster 全停

若出现 `AllCorePodsMissing`，请只读核对 `status.members`、`status.coldBaseline` 和卷 UID。禁止换卷、清空 nodes.conf 或执行 ADDSLOTS。对象仍在但探测失败时，检查网络、证书、ACL 和探针。只有具备完整基线、开启 AOF、无额外成员且全部原卷 Bound 的 Cluster 才能申请冷启动。先停止写入，隔离旧进程和写权限，备份全部原卷，再按 Condition 中的精确值设置 `valkey-cube.io/cold-restart-cluster`。令牌十分钟内有效，只能使用一次。检查 `status.coldRestart` 批次和恢复条件。若出现冲突，保持隔离，禁止手工清除锁。

Core 与 Reader 共用存储和 Pod 策略。Sentinel 的 strictZoneQuorum 无法排除三票同区。默认 failback 按编号选择成员，不指定目标节点。每个拓扑共用 ACL Secret，单个非法用户规则可能影响整个目标。
