# Scaling

## Assign each field to one writer

With Kubernetes server-side apply, each client identifies itself with a `fieldManager`. Give GitOps a distinct name. Remove delegated fields from its manifests, including explicit zeroes. Check `metadata.managedFields` before switching an existing deployment. If the sole owner drops a field, Kubernetes can restore its default.

| Writer | Fields |
| --- | --- |
| GitOps, for example `argocd-controller` | Pod and storage settings, placement, configuration, scaling policies, core replica counts, Cluster `spec.readersPerShard` and other counts you manage directly |
| Authorized user or scheduled job | `spec.readReplicas` through `/scale` on Sentinel only |
| `valkey-shard-autoscaler` | Only `spec.shards` on `ValkeyCluster` |
| `valkey-operation-executor` | `status.operation`, `status.topologyRetries` and `status.completedRestoreUid` with resource version checks |
| `valkey-cluster-controller` and `valkey-sentinel-controller` | Members, counts, phase, conditions and allocation counters in status |

`valkey-cluster-role-labels` and `valkey-sentinel-role-labels` update Pod roles. Leave the generated role labels out of GitOps. The executor serializes topology changes, ACL updates, backup barriers and restores for each target.

## Scale readers

In preview.9, both topologies default to zero dedicated readers. Core replicas serve reads at zero. Readers cannot become primaries. Each reader needs one Pod and one PVC.

### Set the count per Cluster shard

Set `spec.readersPerShard` to request the same number of readers on every shard. Cluster has no `/scale` subresource. For example, three shards with two readers each need six reader Pods. Changing the shard count also changes the total reader count. The total member count must satisfy `shards * (1 + replicasPerShard + readersPerShard) <= 2048`. When using shard autoscaling, check the calculation at `maxShards` too.

### Scale the Sentinel reader pool

`spec.readReplicas` sets the total number of Sentinel readers (0 to 100). Only Sentinel exposes `/scale`. Use `kubectl scale` for a manual change or schedule a job to scale ahead of a known peak. Scaling readers leaves core replicas and voters unchanged.

```sh
kubectl scale valkeysentinel/prod-sentinel --replicas=3
kubectl get vks prod-sentinel -o yaml --show-managed-fields
kubectl get pods -l valkey-cube.io/target=prod-sentinel,valkey-cube.io/tier=reader
```

To delegate scaling with RBAC, grant `get` and `update` on `valkeysentinels/scale` in API group `valkey.valkey-cube.io` using a namespaced Role. Add `patch` for clients that send patches. You can leave write access to the parent resource out of the Role. If a scheduled job owns the count, omit `spec.readReplicas` from GitOps.

`/scale` writes `spec.readReplicas` and reports `status.readReplicas` for readers that have not started termination. `status.readerSelector` matches `valkey-cube.io/kind`, `valkey-cube.io/target` and `valkey-cube.io/tier=reader`. Check `status.readyReadReplicas` for readiness.

Avoid a reactive CPU-based HPA for readers. Provisioning a volume and synchronizing data take time, and synchronization itself adds load.

**Budget for retained storage.** On both topologies, `spec.storage.retentionPolicy.whenScaled` defaults to `Retain`. Scaling down leaves each retired reader's PVC behind. New readers get new IDs, so repeated scaling accumulates numbered PVCs that still consume storage. Check [retention settings](operations.md#retain-volumes-and-backups) and storage quotas before scheduling changes.

## Service handoff and readiness

- When scaling from zero, the Service keeps selecting verified core replicas until at least one Ready reader follows the confirmed primary, has an active link, has finished syncing and already carries the serving labels. The operator checks those labels on a later observation before switching the selector.
- When scaling to zero, the read Service switches back to verified core replicas with serving labels. Reader Pods can still be running at this point. You may see `AwaitingCoreReplicaEndpoint` while publication is pending.

**For every planned reader retirement**, including a scale-down that leaves other readers in service, the controller waits for EndpointSlices to show both a verified replacement endpoint (a remaining reader or a core replica) and the withdrawal of the retiring reader's endpoint. Only after observing both does the controller start a 2-second grace period before Pod eviction.

`ReadServiceAvailable=True` means the current read selector matches at least one verified Ready replica published in an EndpointSlice owned by the current read Service. The slice must expose `valkey` on TCP 6379. The endpoint must match the Pod's namespace, name, UID and IP, have `ready: true` and have neither `terminating: true` nor `serving: false`. Stale Service or Pod UIDs do not count.

Topology `Ready` waits for publication in the intended read pool, including at bootstrap. The operator independently checks EndpointSlices for a verified endpoint on the Sentinel primary Service (`<name>-vks-primary`) or Cluster client Service (`<name>-vkc-client`). A missing endpoint on that Service can leave `Ready=False` even with `ReadServiceAvailable=True`. The old read pool can also remain available during a switch.

Selector and EndpointSlice updates happen separately, so a brief gap is possible. Neither endpoint publication nor the controller's 2-second grace period guarantees that every node's data plane has updated or that existing connections will drain or survive. Allow clients to retry and reconnect.

| `ReadServiceAvailable` reason | What the operator observed |
| --- | --- |
| `ServingCore` or `ServingReaders` | The intended pool has a verified read endpoint. |
| `AwaitingReader` or `AwaitingCoreReplica` | The previous pool still has a verified endpoint while the destination becomes selectable. |
| `SwitchingToReaders` or `SwitchingToCore` | The operator is waiting to observe the intended selector. |
| `AwaitingReadEndpoint` | The selector matches, but no published endpoint passes the checks yet. |
| `NoVerifiedReplica` | No verified replica has the required serving labels yet. |
| `UnsafeTopology` | The operator cannot safely authorize traffic. Conflicting slot claims or loss of Sentinel consensus can leave both Services empty. |

## Sentinel voter cleanup

Sentinel voters can keep reporting retired readers. `SENTINEL RESET` clears the peer list as well as stale entries. Before resetting one voter, the operator checks that the other healthy voters meet quorum and can see one another. During rediscovery, `CKQUORUM` can succeed by counting the next reset target. Check `Progressing` for `AwaitingSentinelQuorum`.

When `spec.quorum` equals `spec.sentinelReplicas`, every voter is required. The operator skips the reset and reports `SentinelCleanupDeferred` on the `Degraded` condition while stale entries remain. A healthy topology can stay `Ready`. The operator rechecks during normal reconciliation. Data Pod upgrades, certificate reloads and failback keep their usual safety checks. A voter restart still requires a surviving quorum.

## Scale Cluster shards

Set `spec.shards` yourself or enable `spec.shardAutoscaling` and omit `spec.shards` in GitOps. The autoscaler applies the count without force. A conflict preserves the current value and emits `ShardAutoscalingConflict`. A successful request emits `ShardAutoscaled`. The following example enables the policy with its default thresholds.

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

The policy defaults to disabled. Admission requires `minShards <= shards <= maxShards` when enabled. Keep the scale-in threshold below the scale-out threshold. The controller evaluates a healthy Cluster with no active operation.

For each primary, the controller takes the larger of used memory and resident memory. It divides that value by the smaller of a positive `maxmemory` and the Pod memory limit. If only one limit exists, the controller uses it. A missing limit on both sides or incomplete readings clear the sample history. The controller uses the highest percentage across primaries.

At the defaults, 600 seconds at or above 75% trigger a scale-out recommendation. Automatic scale-in requires `allowAutomaticScaleIn: true` and 3600 seconds at or below 35%. The latest percentage multiplied by the old shard count and divided by the proposed count must stay at or below 70%. After a change, the controller waits 1800 seconds before recommending another. The manager keeps the samples in memory and loses them on restart.

## Check quorum and memory before migration

With `strictZoneQuorum: true`, losing the largest zone must leave a strict majority of voting primaries. The webhook checks a balanced spread across the requested zones. The planner checks observed primary locations before migration.

| Primaries in 3 zones | Survivors | Required | Decision |
| --- | --- | --- | --- |
| 1, 1, 1 | 2 | 2 | Allow 3 |
| 2, 1, 1 | 2 | 3 | Skip 4 |
| 2, 2, 1 | 3 | 3 | Allow 5 |

The autoscaler can therefore request 5 shards after 3. Set `maxShards` to at least 5 to allow this change. The planner also checks slot coverage and waits for active migrations to finish.

Before any scale-in that moves slots, the planner estimates incoming memory and RSS by the fraction of each source's slots moving to the destination. It counts all incoming transfers and gives no credit for outgoing ones. For each destination, 110% of the larger projected value must fit within 85% of its limit. Missing measurements or insufficient capacity block the drain with `MemoryCeilingExceeded`. If you raise `spec.config.maxmemory` during a blocked drain, the operator waits for fresh measurements showing enough headroom before moving slots. Check [PVC retention](operations.md) before removing shards.

Stabilization checks only recorded samples. Gaps cannot prove sustained demand. `targetMemoryUtilizationPercent` defaults to 70 and limits projected utilization after resizing.
