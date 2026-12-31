# valkey-cube

valkey-cube is a Kubernetes operator for Valkey 9.2+. It manages Pods and persistent volume claims for each member. The default image is `valkey/valkey:9.2.2`. Redis images and earlier Valkey releases are unsupported.

## Choose a topology

| Decision | Cluster | Sentinel |
| --- | --- | --- |
| Data layout | 16,384 hash slots across at least 3 shards | One dataset with one primary |
| Default deployment | 3 primaries and 1 core replica per primary | 1 primary, 2 core replicas and 3 Sentinel voters |
| Client | Use a Cluster client that follows slot redirects. | Connect to the primary Service or discover the primary through Sentinel. |
| [Readers](scaling.md#scale-readers) | `spec.readersPerShard` per shard, default 0 | `spec.readReplicas` in total, default 0, adjustable through `/scale` |
| Capacity | Add shards to distribute writes and data. | Size each data Pod for the full dataset. |

Both topologies reserve core replicas for high availability. Only core replicas can become primaries. Scaling readers leaves failover capacity unchanged. The operator enables TLS and client certificate authentication by default. Provide an issuer or a certificate Secret when you create the topology.

[Deploy the operator and connect a client](getting-started.md) or compare [member placement and Services](topologies.md).

## Kubernetes resources

All six namespaced custom resources use `valkey.valkey-cube.io/v1alpha1`. Create each resource in the namespace of its data Pods.

| Kind | Short name | Purpose |
| --- | --- | --- |
| `ValkeyCluster` | `vkc` | [Manage shards and replicas](scaling.md) |
| `ValkeySentinel` | `vks` | [Configure replication and Sentinel quorum](topologies.md) |
| `ValkeyUser` | `vku` | [Grant application access](security.md) |
| `ValkeyBackup` | `vkb` | [Capture RDB files or volume snapshots](backup-and-restore.md) |
| `ValkeyScheduledBackup` | `vksb` | [Schedule backup runs](backup-and-restore.md) |
| `ValkeyRestore` | `vkr` | [Initialize a new target with an RDB backup](backup-and-restore.md) |

The last four resources identify a topology by `spec.targetRef.kind` and `spec.targetRef.name`. The reference is immutable. Controllers record `status.targetUid` so a replacement with the same name cannot inherit an old request.

The operator serializes changes through `status.operation`. It retains volumes and backup artifacts by default. See [operations](operations.md) for health checks and recovery, and the [command reference](reference.md) for manager and backup tool options.
