# 拓扑配置

`metadata.name` 只能包含小写字母、数字和连字符，须以字母开头，以字母或数字结尾。Cluster 名称最多 48 个字符，Sentinel 名称最多 47 个字符。Operator 在名称后加上成员类型和编号，生成 Pod 名称。

## ValkeyCluster

`spec.shards` 取值为 3 至 1000，默认 3。`spec.replicasPerShard` 取值为 1 至 5，默认 1。每个分片有 1 个主节点和独立的核心副本。按以下配置，6 个核心 Pod 和 3 个只读副本各需一个卷。

```yaml
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyCluster
metadata:
  name: cache
spec:
  shards: 3
  replicasPerShard: 1
  readersPerShard: 1
  placement:
    preferredZones: [az-a, az-b, az-c]
    strictZoneQuorum: true
  tls:
    secretName: cache-tls
  config:
    maxmemory: 2gb
    maxmemory-policy: allkeys-lru
```

`spec.readersPerShard` 默认为 0，每个分片的只读副本数相同。按上例配置，每增加一个分片，就会增加一个主节点、一个核心副本和一个只读副本。成员总数须满足 `shards * (1 + replicasPerShard + readersPerShard) <= 2048`。Cluster 不提供 `/scale` 子资源。

Cluster 只读副本使用 `cluster-replica-no-failover yes`，不能晋升为主节点。Operator 用 `cluster-allow-replica-migration no` 禁用副本自动迁移。

## ValkeySentinel

`spec.primaryName` 是 Sentinel 监控的主节点组名，默认为 `mymaster`，创建后不能更改。用 `spec.sentinelPod` 和 `spec.sentinelStorage` 单独配置投票节点。省略其中一项时，投票节点沿用对应的 `spec.pod` 或 `spec.storage`。

| `spec` 字段 | 默认值 | 范围或限制 |
| --- | --- | --- |
| `dataReplicas` | 2 | 1 至 7 个可晋升的核心副本，不含主节点 |
| `readReplicas` | 0 | 只读副本总数为 0 至 100，可通过 [`/scale`](scaling.md#sentinel) 调整 |
| `sentinelReplicas` | 3 | 3、5、7 或 9 个投票节点 |
| `quorum` | 2 | 超过投票节点总数的一半，且不超过总数 |
| `downAfterMilliseconds` | 5000 | 1000 至 300000 |
| `failoverTimeoutMilliseconds` | 60000 | 5000 至 600000 |
| `parallelSyncs` | 1 | 1 至 16 |

如果数据 Pod 以独立主节点的身份重新上线，Operator 会先检查键空间是否为空或复制历史是否兼容。无法确认安全时，Operator 会暂缓将该节点重新接入复制组。

将投票节点增加到 5 个时，须在同一次更新中将 `quorum` 设为至少 3。Sentinel 的核心副本使用 `replica-priority 100`，只读副本使用 `replica-priority 0`，不参与主节点选举。

## Pod 与 Service

将 `<name>` 替换为拓扑名称。当前成员编号和角色见 `status.members`。副本晋升后角色会变，Pod 名称保持不变。

| 资源 | Cluster | Sentinel |
| --- | --- | --- |
| 核心 Pod | `<name>-vkc-s<shard>-<id>` | `<name>-vks-data-<id>` |
| 只读 Pod | `<name>-vkc-r<id>` | `<name>-vks-read-<id>` |
| 投票 Pod | 无 | `<name>-vks-sent-<id>` |
| 数据节点无头 Service | `<name>-vkc-peers`，端口 6379 和 16379 | `<name>-vks-peers`，端口 6379 |
| 客户端入口，端口 6379 | `<name>-vkc-client` 选择通过验证的数据 Pod | `<name>-vks-primary` 只选择主节点 |
| 读请求，端口 6379 | `<name>-vkc-read` | `<name>-vks-read` |
| 投票节点，端口 26379 | 无 | `<name>-vks-sent-hl` 用于无头服务解析，`<name>-vks-sentinel` 用于发现主节点 |

Operator 根据已验证的角色和复制链路更新客户端和读 Service 的端点。若无法确认主节点或副本到主节点的复制链路，即使处于维护期，Operator 也会撤下相关端点。Service 可能暂时没有可用端点。读 Service 在核心副本和专用只读副本之间切换前，Operator 会验证目标副本并确认其服务标签已生效。Cluster 客户端仍需按键所属的分片路由读请求。详见[只读副本扩缩容](scaling.md)。

## 调度与存储

`spec.placement.topologyKey` 默认为 `topology.kubernetes.io/zone`。`preferredZones` 中的值不能重复或为空白。启用 `strictZoneQuorum: true` 时，请省略该字段或列出至少三个可用区，显式填写空列表会被拒绝。对于 Cluster，准入检查还要求主节点均匀分布时，失去任一指定可用区后仍能保留多数主节点。设置 `strictZoneQuorum: true` 且指定多个可用区时，拓扑分布约束使用 `DoNotSchedule`，其他情况使用 `ScheduleAnyway`。`spreadMaxSkew` 默认为 1。Cluster 还会检查[主节点的实际分布](scaling.md)。

在 `spec.placement` 中用 `nodeSelector`、`tolerations` 和 `priorityClassName` 控制调度。`spec.pod` 支持 `image`、`imagePullPolicy`、`imagePullSecrets`、`resources.requests`、`resources.limits`、`podLabels` 和 `podAnnotations`。拉取策略默认为 `IfNotPresent`。准入 Webhook 会拒绝在 `metadata.labels`、`spec.pod.podLabels`、`spec.sentinelPod.podLabels` 和 `spec.metrics.serviceMonitor.additionalLabels` 中使用 `valkey-cube.io/` 前缀的自定义标签。

每个成员的卷申领名为 `<pod>-pvc-<incarnation>`。用 `spec.storage.storageClassName` 指定存储类。`size` 默认为 `10Gi`，`accessMode` 默认为 `ReadWriteOncePod`，也可设为 `ReadWriteOnce`。减少成员数量前先检查[保留策略](operations.md)。

### 没有可用区标签的节点

生产环境应按实际故障域为节点打标签。若失去一个可用区后主节点仍能保持多数，请保留默认值 `strictZoneQuorum: true`。用 `kubectl get nodes -L topology.kubernetes.io/zone,kubernetes.io/hostname` 检查标签。

如果只有主机名标签，请用以下配置替换样例中的调度设置。省略 `preferredZones`，避免调度器用可用区名称匹配主机名。

```yaml
spec:
  placement:
    topologyKey: kubernetes.io/hostname
    strictZoneQuorum: false
```

这样调度器会尽量将 Pod 分散到不同主机。若节点没有可用区标签且沿用默认的拓扑键，只要 `strictZoneQuorum` 为 `false` 且 `preferredZones` 为空或省略，拓扑在其他健康检查通过后仍可达到 `Ready`。Operator 不会自动改用主机名。这两种配置都无法保证失去一个可用区后仍有多数主节点存活。

## 配置管理

`spec.persistence.appendOnly` 控制是否写入 AOF 文件，默认为 `true`，创建后不可更改。数据节点的实际 AOF 设置与声明不一致时，Operator 会报告 `Ready=False`，保留运行中的设置。若要切换模式，请按所需设置[恢复到新拓扑](backup-and-restore.md)。

`appendFsync` 可选 `always`、`everysec` 或 `"no"`，默认 `everysec`。`saveSchedules` 的每一项包含秒数和变更次数，均为正整数，中间用一个空格分隔，例如 `"900 1"`。Operator 会先清空 RDB 保存计划再添加条目。列表为空或省略时，Valkey 会关闭 RDB 定时保存。

Webhook 只允许在 `spec.config` 中用字符串设置下列数据节点参数和静态参数 `databases`。`databases` 的配置默认值为 `16`，修改静态参数会触发滚动升级。对于动态参数，Operator 用 `CONFIG GET` 读取当前值，通过 `CONFIG SET` 修正差异。除 `maxclients` 外，删除覆盖值后会恢复表中的默认值。准入检查忽略参数名的大小写，拒绝重复配置。下表中互为别名的参数每组只能选一个。

只有显式设置 `spec.config.maxclients` 时，Operator 才管理连接数上限。若进程可打开的文件数上限（`nofile`）较低，Valkey 可能在启动时下调连接数上限。省略该字段可保留运行时的值。若需指定上限，请在每个数据 Pod 中检查 `CONFIG GET maxclients` 的结果和文件描述符上限，再在 `spec.config` 下填写带引号的值，例如 `maxclients: "512"`。请为内部文件和套接字留出余量，值过高可能导致 `CONFIG SET` 失败。

| 数据节点动态参数 | 配置默认值 |
| --- | --- |
| `maxmemory` | `0` |
| `maxmemory-policy` | `noeviction` |
| `maxmemory-samples` | `5` |
| `maxmemory-eviction-tenacity` | `10` |
| `maxclients` | 按需管理，Valkey 默认值为 `10000` |
| `timeout` | `0` |
| `tcp-keepalive` | `300` |
| `hz` | `10` |
| `io-threads` | `1` |
| `activedefrag` | `no` |
| `active-defrag-ignore-bytes` | `100mb` |
| `active-defrag-threshold-lower` | `10` |
| `active-defrag-threshold-upper` | `100` |
| `lazyfree-lazy-eviction` | `yes` |
| `lazyfree-lazy-expire` | `yes` |
| `lazyfree-lazy-server-del` | `yes` |
| `lazyfree-lazy-user-del` | `yes` |
| `lazyfree-lazy-user-flush` | `yes` |
| `hash-max-listpack-entries` | `512` |
| `hash-max-listpack-value` | `64` |
| `list-max-listpack-size` | `-2` |
| `set-max-intset-entries` | `512` |
| `set-max-listpack-entries` | `128` |
| `set-max-listpack-value` | `64` |
| `zset-max-listpack-entries` | `128` |
| `zset-max-listpack-value` | `64` |
| `notify-keyspace-events` | `""` |
| `commandlog-execution-slower-than` 或 `slowlog-log-slower-than` | `10000` |
| `commandlog-slow-execution-max-len` 或 `slowlog-max-len` | `128` |
| `repl-backlog-size` | `10mb` |
| `repl-backlog-ttl` | `3600` |
| `repl-diskless-sync` | `yes` |
| `repl-diskless-sync-delay` | `5` |
| `repl-timeout` | `60` |
| `cluster-node-timeout` | `15000` |
| `cluster-manual-failover-timeout` | `5000` |
| `cluster-slot-migration-log-max-len` | `1000` |
| `loglevel` | `notice` |
| `aof-use-rdb-preamble` | `yes` |
| `auto-aof-rewrite-percentage` | `100` |
| `auto-aof-rewrite-min-size` | `64mb` |

投票节点的 `spec.sentinelConfig` 只接受 `loglevel` 和 `sentinel deny-scripts-reconfig`。配置表将前者列为动态参数，默认 `notice`，后者为静态参数，默认 `yes`。运行时通过 `SENTINEL SET` 校正法定票数、故障检测时间、故障转移超时和并行同步数。端口、TLS、ACL 文件和复制设置由 Operator 单独管理。

## 滚动升级与主节点回切

修改 `spec.pod.image` 可升级数据 Pod。Operator 依次处理只读副本、核心副本、投票节点和主节点。驱逐 Pod 前会检查投票节点是否达到法定票数。切换主节点前，同组所有核心副本都须完成升级并追上复制进度。Cluster 通过 `CLUSTER FAILOVER` 晋升副本。Sentinel 执行 `SENTINEL FAILOVER <primaryName> COORDINATED`，由 Sentinel 选择新主节点。

`spec.placement.failback.enabled` 默认为 `true`。若各区主节点分布偏差超过限制，Cluster 优先减少偏差。其他情况下，调度条件允许时，Operator 会考虑将主节点切回编号为 0 的核心成员。默认回切条件如下。

```yaml
spec:
  placement:
    failback:
      enabled: true
      stabilizationSeconds: 300
      cooldownSeconds: 900
      maxLagBytes: 1048576
      maxAckAgeSeconds: 2
      flapWindowSeconds: 3600
      maxFlapsInWindow: 2
```

候选副本须连续健康 300 秒，复制延迟有明确读数且不超过 1048576 字节，最近一次确认距今不超过 2 秒。故障转移后须等待 900 秒。若 3600 秒内发生两次计划外主节点切换，须等较早的一次移出统计窗口后才能回切。

用 `spec.placement.failback.stabilizationSeconds`（30 至 86400 秒）调整连续健康时长，用 `cooldownSeconds`（60 至 86400 秒）调整上次故障转移后的冷却时间。两段时间可重叠。设置 `spec.placement.failback.enabled: false` 可关闭自动回切，保留原生故障转移。参见[配置更新成功后为何仍显示 Stabilizing](operations.md#stabilizing)。
