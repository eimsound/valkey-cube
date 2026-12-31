# valkey-cube

valkey-cube 是管理 Valkey 9.2 及以上版本的 Kubernetes Operator。它为每个成员管理 Pod 和持久卷申领，默认镜像为 `valkey/valkey:9.2.2`。不支持 Redis 镜像或更早的 Valkey 版本。

## 选择拓扑

| 比较项 | Cluster | Sentinel |
| --- | --- | --- |
| 数据分布 | 16,384 个哈希槽分布在至少 3 个分片上 | 一份数据集，只有一个主节点 |
| 默认部署 | 3 个主节点，每个主节点有 1 个核心副本 | 1 个主节点、2 个核心副本和 3 个 Sentinel 投票节点 |
| 客户端 | 使用能处理槽重定向的 Cluster 客户端 | 连接主节点 Service，或通过 Sentinel 发现主节点 |
| [只读副本](scaling.md) | `spec.readersPerShard` 指定每个分片的数量，默认 0 | `spec.readReplicas` 指定总数，默认 0，可通过 `/scale` 调整 |
| 容量规划 | 增加分片，分摊写入和数据存储 | 每个数据 Pod 都要容纳完整数据集 |

两种拓扑都把可晋升为主节点的核心副本与可选的只读副本池分开管理。调整只读副本数量不会改变可参与故障转移的副本数。默认启用 TLS 和客户端证书认证，创建拓扑时须指定签发者或证书 Secret。

参阅[部署 Operator 并连接客户端](getting-started.md)或[成员调度与 Service 配置](topologies.md)。

## Kubernetes 资源

6 种命名空间级自定义资源的 API 版本均为 `valkey.valkey-cube.io/v1alpha1`。请在数据 Pod 所在的命名空间内创建资源。

| 类型 | 简称 | 用途 |
| --- | --- | --- |
| `ValkeyCluster` | `vkc` | [管理分片和副本](scaling.md) |
| `ValkeySentinel` | `vks` | [配置复制与 Sentinel 法定票数](topologies.md) |
| `ValkeyUser` | `vku` | [授予应用访问权限](security.md) |
| `ValkeyBackup` | `vkb` | [生成 RDB 文件或卷快照](backup-and-restore.md) |
| `ValkeyScheduledBackup` | `vksb` | [定时创建备份](backup-and-restore.md) |
| `ValkeyRestore` | `vkr` | [用 RDB 备份初始化新实例](backup-and-restore.md) |

后 4 种资源通过 `spec.targetRef.kind` 和 `spec.targetRef.name` 指定目标拓扑，创建后不能更改引用。控制器记录 `status.targetUid`，同名重建的实例不会接手旧请求。

Operator 通过 `status.operation` 记录操作，同一实例的变更按顺序执行。默认保留卷和备份文件。[运维指南](operations.md)介绍健康检查和故障恢复，[命令行参考](reference.md)列出了管理器和备份工具的参数。
