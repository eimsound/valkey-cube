# Operations

## Inspect a topology

```sh
kubectl describe vkc prod-cluster
kubectl get vkc prod-cluster -o yaml
kubectl get pods,pvc -l valkey-cube.io/target=prod-cluster -L valkey-cube.io/tier,valkey-cube.io/role
kubectl -n valkey-cube-system logs deployment/valkey-cube-controller-manager
```

Compare `status.observedGeneration` with `metadata.generation`. Read the reasons and messages under `status.conditions`. For an active operation, check `status.operation.kind`, `phase`, `currentStepId` and `message`. A passing TCP probe tells you the Pod accepts connections. Check topology status for missing primaries or unassigned slots.

For Cluster, compare `status.readyShards` with `spec.shards`. For Sentinel, check `status.currentPrimary`, `status.readyDataNodes` and `status.readySentinels`. To see how many readers are ready, check `status.readyReaders` for Cluster and `status.readyReadReplicas` for Sentinel.

If `Ready=False`, check both Services. `ReadServiceAvailable=True` covers only the current read Service. If `Progressing` reports `AwaitingReadEndpoint`, compare the read selector with the intended pool. A reader count of zero is normal when core replicas serve reads. [Topology readiness](scaling.md#service-handoff-and-readiness) also requires a verified endpoint on the Cluster client Service or Sentinel primary Service.

```sh
kubectl get service prod-cluster-vkc-client prod-cluster-vkc-read -o yaml
kubectl get endpointslices -l 'kubernetes.io/service-name in (prod-cluster-vkc-client,prod-cluster-vkc-read)' -o yaml
```

For Sentinel substitute `<name>-vks-primary` and `<name>-vks-read`. Check the Service owner UID, Pod UID and IP, port and endpoint conditions. If the manager logs a forbidden list request, check its `list` permission on `endpointslices.discovery.k8s.io`. If the endpoint is published but requests fail, test from the client network and check proxy updates.

If Sentinel reports `AwaitingSentinelQuorum`, check that the remaining voters can reach one another without the voter due for reset. If `spec.quorum` requires every voter, stale entries can trigger `SentinelCleanupDeferred` even with `Ready=True`. Check the `Degraded` message before intervening. A manual `SENTINEL RESET` also clears peer discovery and can interrupt quorum.

### Check pending denial Events

```sh
kubectl get vku app-reader -o yaml
kubectl get events --field-selector involvedObject.kind=ValkeyUser,reason=AclAuthenticationDenied -o yaml
```

If ACLs have converged but Event creation fails, a disabled user stays at `Ready=False` with reason `AclEventPending`. The controller waits for delivery before advancing `status.appliedRevision` or removing a deleting user’s finalizer. ACL changes can still proceed. Pending records survive re-enablement and deletion requests, up to 2048 pending records. Overflow drops the oldest entries and logs a warning.

Check manager logs for `Will retry AclAuthenticationDenied`. Restore API access and permission to create core Events, limit further changes and watch the backlog drain. Leave status and finalizers intact. Compare [member confirmations](security.md#verify-revocation) by UID and version.

Kubernetes retains Events for a limited time. Export them before the cluster's retention period expires. The controller does not recreate acknowledged Events after expiry. User status tracks delivery and disappears on deletion.

### When a topology step fails

If you manage CRDs separately, update the Cluster and Sentinel CRDs before upgrading the manager so Kubernetes can store `status.topologyRetries`.

On both Cluster and Sentinel, `status.operation` shows the current or most recent operation. Check `status.topologyRetries` for the last retryable failure of each topology operation kind. For the same target UID, generation, plan and step, the operator waits 5 seconds after the first failure, then 10, 20, 40, 80, 160 and at most 300 seconds. Count from the entry’s `updatedAt`. Watch events and manager restarts preserve the delay and `attempt` count. A successful retry clears the entry.

For example, if a ResourceQuota rejects creation of a missing Cluster replica Pod, check the `ConfigSync` entry even if `status.operation` now shows `AclSync`. Revocation can still disconnect users on reachable members. Free enough quota for the Pod. At the next eligible retry the operator checks the original PVC identity again before creating the Pod. If the create response was lost, the operation stays `Dispatched` until the operator can verify the outcome. A timeout alone never authorizes a second create.

### Why a successful config change can still show Stabilizing

A `ConfigSync` operation can succeed while `Ready` remains false. Check the condition message. `Stabilizing` with `Waiting for continuous target health` means the operator is evaluating a replica for automatic failback. A wait longer than 90 seconds is normal with the default 300-second health window. Verify the changed directive on each data member with `CONFIG GET` before retrying the update.

The [failback settings](topologies.md#rolling-upgrades-and-failback) control this wait. A new primary, an unhealthy sample or a replica restart can restart the window. The manager keeps the history in memory. `Waiting for certificate reload` also uses `Stabilizing` and follows `spec.tls.autoReloadIntervalSeconds` (default 60) instead.

## Monitor the manager

The default deployment exposes HTTPS `/metrics` on port 8443 through `valkey-cube-controller-manager-metrics-service` in `valkey-cube-system`. Grant the scraper `get` access to the non-resource URL `/metrics` with the `valkey-cube-metrics-reader` ClusterRole. The manager checks authentication and authorization. Its HTTP probes use `/healthz` and `/readyz` on 8081. Readiness also checks webhook startup when the server has handlers.

By default the Helm chart uses the manager's own certificate for metrics. To serve a certificate for the metrics Service DNS names, set `metrics.useCertManager=true` with `metrics.enabled=true` and `certManager.enabled=true`. The chart creates the `metrics-certs` Certificate and mounts its `metrics-server-cert` Secret read-only at `/tmp/k8s-metrics-server/metrics-certs`, the directory passed to `--metrics-cert-path`. Both resource names carry the release prefix. Configure the scraper to trust the self-signed certificate. If you already reference the generated Secret in `manager.env`, enable this option when upgrading to keep the Certificate.

The webhook uses a separate `serving-cert` Certificate. Disabling `webhook.enabled` leaves the metrics choice intact. Disabling `certManager.enabled` disables validating webhooks and restores the manager's own certificate for enabled metrics.

| Metric | Meaning |
| --- | --- |
| `valkey_cube_target_healthy` | 1 for a healthy observation, otherwise 0 |
| `valkey_cube_target_phase_info` | 1 with the current `phase` label |
| `valkey_cube_desired_shards` | Requested Cluster shards |
| `valkey_cube_ready_shards` | Ready Cluster shards |
| `valkey_cube_ready_members` | Ready members by `tier` of `core`, `reader` or `sentinel` |
| `valkey_cube_read_replicas` | Current reader count |
| `valkey_cube_ready_read_replicas` | Ready reader count |
| `valkey_cube_max_replication_lag_bytes` | Largest known replica lag in bytes |
| `valkey_cube_operation_in_progress` | 1 during an active operation, otherwise 0 |
| `valkey_cube_operations_total` | Execution counter by `kind`, `operation_kind` and `status` |
| `valkey_cube_unplanned_failovers_total` | Observed unplanned primary changes |

Target metrics use `namespace`, `name` and `kind`. The two shard gauges omit `kind`. The lag gauge has no sample when all lag readings are unknown.

The unplanned failover counter starts at zero on first observation of a Cluster or Sentinel target. It includes changes observed before the first status update. Deletion removes the series. Recreating the target with a new UID or restarting the manager resets the count.

## Scrape Valkey Pods

Set `spec.metrics.enabled` to add a `redis_exporter` sidecar to each member. The following settings also request a `monitoring.coreos.com/v1` `ServiceMonitor`. Install its CRD before enabling the monitor.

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

The headless Service is `<name>-vkc-metrics` or `<name>-vks-metrics`. The monitor selects `valkey-cube.io/component=metrics` for this target and scrapes port `metrics` on 9121. Match `additionalLabels` to your Prometheus selector. Use `spec.metrics.resources` to set exporter requests and limits. Per-slot statistics default to off and apply only to Cluster.

## Pause the operator for maintenance

```sh
kubectl patch vkc prod-cluster --type=merge -p '{"spec":{"maintenance":{"paused":true,"reason":"CSI maintenance"}}}'
kubectl wait --for=condition=Paused vkc/prod-cluster --timeout=2m
```

The controller continues observation and preserves the checkpoint for dispatched work. It pauses planned changes. Pod routing labels still follow verified roles and replication links so Services can withdraw unsafe endpoints during maintenance. Native failover and previously dispatched work can continue. User, backup and restore controllers wait for the target to resume. Check the desired configuration before resuming because the operator will correct drift.

```sh
kubectl patch vkc prod-cluster --type=merge -p '{"spec":{"maintenance":{"paused":false,"reason":null}}}'
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m
```

## Resolve competing Sentinel primaries

After failover, Sentinel quorum identifies the elected primary. A returning primary can rejoin as a replica only when its replication history fits within the elected primary's history or it has offset zero and all databases are empty. An empty keyspace alone cannot prove that a nonzero history is safe. AOF reload can also leave data at offset zero.

If the returning member may hold unique writes, check the `RecoveryRequired=True` condition and Warning event. The operator withholds primary and read endpoints. Stop client writes, including direct connections. **Preserve both copies before authorizing replacement.** Replacing a volume discards that copy from the live topology. With `whenReplaced: Delete`, the old claim can be deleted too.

1. Inspect `kubectl describe vks prod-sentinel`. Verify quorum, the elected primary, both Pods and replication histories. Compare data and reconcile any unique writes before proceeding. If the authoritative copy is uncertain, keep both volumes and investigate.
2. Only proceed when the condition proposes a replacement for one conflicting member with no downstream replicas. Check its name, incarnation and PVC UID in `status.members` against the live claim. If the identities differ or the next claim already exists, preserve the claims and investigate.
3. If the elected copy is authoritative and the other copy can safely be discarded, use the exact annotation from the condition on the **ValkeySentinel**. Maintenance and backup or restore locks can delay replacement.

```sh
kubectl annotate vks prod-sentinel 'valkey-cube.io/replace-member-volume=<member-name>:<incarnation>:<pvc-uid>' --overwrite
kubectl get vks prod-sentinel -w
```

Verify the new incarnation and PVC UID, replication from the elected primary, restored endpoints and `Ready=True`. Remove the request with `kubectl annotate vks prod-sentinel valkey-cube.io/replace-member-volume-`.

## Recover a member volume

When `status.phase` is `RecoveryRequired`, inspect `status.members`, Pod logs and claims before requesting a replacement. The startup guard checks the volume marker against the target UID, Pod name and incarnation. It also checks Cluster node IDs and Sentinel voter IDs. Exit code 78 indicates an unsafe volume. Exit code 79 indicates an invalid native identity.

1. Verify another member holds a usable copy or confirm that you can [restore a backup](backup-and-restore.md). A new empty volume cannot recover the last lost copy. Check `whenReplaced` before proceeding.
2. Find the affected member's `name`, `incarnation`, `pvcName` and `pvcUid`. Compare the UID with the live claim if it exists. The planner uses the current PVC UID when available and the recorded UID for a missing claim.
3. Substitute the verified values in the annotation below. The controller checks the member identity, increments the incarnation and provisions a new claim. It waits while a backup or restore holds the topology.

```sh
kubectl annotate vkc prod-cluster 'valkey-cube.io/replace-member-volume=<member-name>:<incarnation>:<pvc-uid>' --overwrite
kubectl get vkc prod-cluster -w
```

After the new member is ready, verify its PVC and replication state. Remove the request with `kubectl annotate vkc prod-cluster valkey-cube.io/replace-member-volume-`.

## Retain volumes and backups

Under `spec.storage.retentionPolicy`, `whenScaled` controls member removal, `whenDeleted` controls topology deletion and `whenReplaced` controls volume replacement. Each defaults to `Retain` and accepts `Delete`. Voters can use a separate `spec.sentinelStorage.retentionPolicy`. The webhook rejects changes to `Delete` during an active operation. PVCs have no topology owner reference. The finalizer checks the latest policy and PVC UID before deletion, including retired volumes.

`ValkeyBackup.spec.ttlSeconds` expires the record after completion. Omit it to disable expiry or set it to 3600–315360000 seconds. `artifactRetentionPolicy` defaults to `Retain`. With `Delete`, removing a backup also requests deletion of its S3 prefix or snapshots. This applies to scheduled record pruning too.

By default the manager sets no TTL on backup Jobs. Each retained `EphemeralPvc` backup Pod keeps its spool disk allocated. To clean up finished Jobs and their Pods while keeping the backup records and S3 objects, append `--backup-job-ttl-seconds=3600` to the manager arguments. This example allows an hour for the controller to verify the result and for you to inspect logs. A very short TTL can remove the Job before verification. When setting `manager.args` in Helm, include the existing arguments too.

## Cluster outage

On `AllCorePodsMissing`, inspect `status.members`, `status.coldBaseline` and PVC UIDs read-only. Never replace volumes, clear nodes.conf or run ADDSLOTS. For unreachable existing Pods check networking, certificates, ACLs and probes. Cold restart requires a complete baseline, AOF, no extra members and every original volume Bound. Stop writes, fence old processes and write access, then back up every volume before setting `valkey-cube.io/cold-restart-cluster` to the exact value in the condition. The single-use token expires in ten minutes. Monitor `status.coldRestart` and recovery conditions. Keep isolation on conflicts and leave the lock intact.

Core and Reader members share storage and Pod settings. Sentinel strictZoneQuorum can permit three voters in one zone. Default failback chooses by ordinal without pinning a destination node. One invalid user rule can affect the whole topology through its shared ACL Secret.
