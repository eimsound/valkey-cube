# Topologies

Use lowercase letters, digits and hyphens for `metadata.name`. Start with a letter and end with a letter or digit. Use up to 48 characters for Cluster names and 47 for Sentinel names. The operator appends the member type and ID to form Pod names.

## ValkeyCluster

Set `spec.shards` to 3 through 1000 and `spec.replicasPerShard` to 1 through 5. The defaults are 3 and 1. Each shard has one primary and its own core replicas. With the settings below, 6 core Pods and 3 readers each need a volume.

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

`spec.readersPerShard` defaults to 0. Each shard gets the same number of readers, so adding a shard here adds one primary, one core replica and one reader. The total number of members must satisfy `shards * (1 + replicasPerShard + readersPerShard) <= 2048`. Cluster has no `/scale` subresource.

Cluster readers run with `cluster-replica-no-failover yes` and cannot become primaries. The operator disables automatic replica migration with `cluster-allow-replica-migration no`.

## ValkeySentinel

`spec.primaryName` identifies the monitored primary group. It defaults to `mymaster` and cannot change after creation. Use `spec.sentinelPod` and `spec.sentinelStorage` for voter settings. Voters use `spec.pod` and `spec.storage` when you omit the corresponding block.

| Field under `spec` | Default | Range or constraint |
| --- | --- | --- |
| `dataReplicas` | 2 | 1 to 7 promotable replicas in addition to the primary |
| `readReplicas` | 0 | 0 to 100 readers in total, adjustable through [`/scale`](scaling.md#scale-the-sentinel-reader-pool) |
| `sentinelReplicas` | 3 | 3, 5, 7 or 9 voters |
| `quorum` | 2 | A strict majority up to the full voter count |
| `downAfterMilliseconds` | 5000 | 1000 to 300000 |
| `failoverTimeoutMilliseconds` | 60000 | 5000 to 600000 |
| `parallelSyncs` | 1 | 1 to 16 |

When a data Pod returns as an independent primary, the operator checks for an empty keyspace or a compatible replication history before reattaching it. If it cannot establish that reattachment is safe, it waits.

For five voters, set `quorum` to at least 3 in the same update. Sentinel data replicas have `replica-priority 100`. Readers have `replica-priority 0`, which excludes them from promotion.

## Pods and Services

Replace `<name>` with the topology name. Read the current IDs and roles in `status.members`. A promotion changes the role while the Pod name stays the same.

| Resource | Cluster | Sentinel |
| --- | --- | --- |
| Core Pod | `<name>-vkc-s<shard>-<id>` | `<name>-vks-data-<id>` |
| Reader Pod | `<name>-vkc-r<id>` | `<name>-vks-read-<id>` |
| Voter Pod | None | `<name>-vks-sent-<id>` |
| Headless data Service | `<name>-vkc-peers` on 6379 and 16379 | `<name>-vks-peers` on 6379 |
| Client on 6379 | `<name>-vkc-client` selects verified data Pods | `<name>-vks-primary` selects the primary |
| Reads on 6379 | `<name>-vkc-read` | `<name>-vks-read` |
| Voters on 26379 | None | `<name>-vks-sent-hl` for headless DNS and `<name>-vks-sentinel` for discovery |

Client and read Services use verified roles and replication links. Even during maintenance, the operator can withdraw endpoints when it cannot confirm the primary or a replica’s link to it. A Service can temporarily have no endpoints. The read Service switches between core replicas and dedicated readers only after the operator verifies the destination and observes its serving labels. Cluster clients still need to route reads to the shard that owns the key. See [reader scaling](scaling.md).

## Placement and storage

`spec.placement.topologyKey` defaults to `topology.kubernetes.io/zone`. Values in `preferredZones` must be distinct and nonblank. With `strictZoneQuorum: true`, omit the field or list at least three zones. An explicit empty list fails admission. For Cluster, a balanced distribution must also leave a majority of primaries after losing any one listed zone. With `strictZoneQuorum: true` and multiple preferred zones, the topology spread constraint uses `DoNotSchedule`. Otherwise it uses `ScheduleAnyway`. `spreadMaxSkew` defaults to 1. Cluster also checks [actual primary distribution](scaling.md).

Use `placement.nodeSelector`, `tolerations` and `priorityClassName` to control scheduling. In `spec.pod`, set `image`, `imagePullPolicy`, `imagePullSecrets`, `resources.requests`, `resources.limits`, `podLabels` and `podAnnotations`. The default pull policy is `IfNotPresent`. Admission rejects user labels under `valkey-cube.io/` in `metadata.labels`, `spec.pod.podLabels`, `spec.sentinelPod.podLabels` and `spec.metrics.serviceMonitor.additionalLabels`.

Each member gets a claim named `<pod>-pvc-<incarnation>`. Set `spec.storage.storageClassName` to select a StorageClass. `size` defaults to `10Gi` and `accessMode` defaults to `ReadWriteOncePod`. The other supported mode is `ReadWriteOnce`. Check [retention policies](operations.md) before reducing member counts.

### Nodes without zone labels

For production, label nodes with their real failure domains and keep `strictZoneQuorum: true` (the default) where the primary distribution can survive a zone loss. Check the available labels with `kubectl get nodes -L topology.kubernetes.io/zone,kubernetes.io/hostname`.

If only host labels are available, replace the sample's placement settings with the following. Omit `preferredZones` so the scheduler does not look for zone names in the hostname label.

```yaml
spec:
  placement:
    topologyKey: kubernetes.io/hostname
    strictZoneQuorum: false
```

This requests best-effort spreading across hosts. If you leave the default topology key on unlabeled nodes, an otherwise healthy topology can still reach `Ready` when `strictZoneQuorum` is false and `preferredZones` is absent or empty. The operator does not automatically switch to hostname. Neither configuration guarantees that a quorum survives a zone loss.

## Managed configuration

Choose `spec.persistence.appendOnly` at creation. It defaults to `true` and is immutable. If a data node’s live AOF setting differs, the operator reports `Ready=False` and leaves the running setting unchanged. To change modes, [restore into a new topology](backup-and-restore.md) with the desired setting.

`appendFsync` accepts `always`, `everysec` or `"no"` and defaults to `everysec`. Each `saveSchedules` entry specifies seconds and a change count, such as `"900 1"`. Separate the two positive integers with one space. The operator clears the RDB save schedule before adding entries. An empty or omitted list disables scheduled saves.

The webhook accepts string values in `spec.config` for the data directives below. The only static data directive is `databases` with schema default `16`. Changes to static directives trigger a rolling upgrade. For dynamic directives the operator compares `CONFIG GET` with the requested value and corrects differences with `CONFIG SET`. Removing an override restores the schema default except for `maxclients`. Admission rejects duplicate directives regardless of case. Use only one name from each alias pair below.

`maxclients` is opt-in. A low open-file limit (`nofile`) can cause Valkey to lower its client limit at startup. Omit `spec.config.maxclients` to accept the runtime value. To enforce a limit, check `CONFIG GET maxclients` and the file descriptor limit on each data Pod. Set a quoted value such as `maxclients: "512"` under `spec.config`, leaving room for internal files and sockets. Valkey can reject a higher value during `CONFIG SET`.

| Dynamic data directive | Schema default |
| --- | --- |
| `maxmemory` | `0` |
| `maxmemory-policy` | `noeviction` |
| `maxmemory-samples` | `5` |
| `maxmemory-eviction-tenacity` | `10` |
| `maxclients` | Opt-in, Valkey default `10000` |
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
| `commandlog-execution-slower-than` or `slowlog-log-slower-than` | `10000` |
| `commandlog-slow-execution-max-len` or `slowlog-max-len` | `128` |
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

For voters, `spec.sentinelConfig` accepts `loglevel` and `sentinel deny-scripts-reconfig`. The schema classifies `loglevel` as dynamic with default `notice` and the second directive as static with default `yes`. The live `SENTINEL SET` checks cover quorum, detection time, failover timeout and parallel syncs. The operator controls ports, TLS, ACL files and replication settings outside these maps.

## Rolling upgrades and failback

Change `spec.pod.image` to upgrade data Pods. The operator handles readers first, then core replicas, voters and primaries. It checks voter quorum before eviction. Before switching a primary it waits for all core replicas in the group to run the desired version and catch up. Cluster promotes a replica with `CLUSTER FAILOVER`. Sentinel uses `SENTINEL FAILOVER <primaryName> COORDINATED`. Sentinel chooses the new primary.

`spec.placement.failback.enabled` defaults to `true`. Cluster first tries to reduce excess skew between zones. Otherwise the planner considers core member 0 for failback when placement permits. The following defaults limit when it can request a switch.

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

The candidate needs 300 seconds of continuous health, known replication lag within the byte limit and an acknowledgement within 2 seconds. The operator waits 900 seconds after a failover. Two unplanned primary changes within 3600 seconds block failback until the older change leaves the window.

Tune `spec.placement.failback.stabilizationSeconds` (30–86400) for the continuous health window and `cooldownSeconds` (60–86400) for the time since the last failover. The two intervals can overlap. Set `spec.placement.failback.enabled: false` to skip automatic failback while retaining native failover. See [why failback can delay readiness after a dynamic configuration update](operations.md#why-a-successful-config-change-can-still-show-stabilizing).
