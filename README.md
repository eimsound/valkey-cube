# valkey-cube

valkey-cube manages **Valkey 9.2+** on Kubernetes. Use Cluster for sharded data or Sentinel for a single replicated dataset. Both modes support a separate elastic reader pool, ACL users, mTLS, scheduled backups and bootstrap restores. The .NET 11 Native AOT manager and short-lived `valkey-tool` share a RESP3 client and the backup format.

Valkey 9.2 provides authenticated online slot migration, coordinated Sentinel failover, TLS reload and the `VALKEY081` RDB format. The live suite checks 9.2.2. Pin the server image in production. Redis images and older Valkey versions are unsupported.

## Deploy and connect

Prepare a Kubernetes cluster with a CSI driver and enough capacity for one PVC per member. The samples use `ReadWriteOncePod`. The Cluster sample assumes three zones named `az-a`, `az-b` and `az-c`. Adjust those names to match node labels. Allow Pod-to-Pod traffic on 6379, Cluster bus traffic on 16379 and Sentinel traffic on 26379. The [default overlay](config/default/kustomization.yaml) uses cert-manager for webhook serving certificates. Install it before deploying the overlay.

Build and publish both images to a registry accessible to your cluster. Set the tool image on the manager Deployment when using your own registry. In the following examples, replace the registry and run namespaced commands in the same namespace.

```sh
export IMG=registry.example.org/valkey-cube:0.1.0
export TOOL_IMG=registry.example.org/valkey-tool:0.1.0
make docker-build-all
docker push "$IMG"
docker push "$TOOL_IMG"
make deploy
kubectl -n valkey-cube-system set env deployment/valkey-cube-controller-manager VALKEY_TOOL_IMAGE="$TOOL_IMG"
```

The six namespaced resources use `valkey.valkey-cube.io/v1alpha1`. Apply the [samples](config/samples/) individually after preparing their Secrets. The four operational resources use an immutable `spec.targetRef` with a kind and name. The controller binds the target UID to prevent an operation from following a recreated resource.

| Resource | Example |
|---|---|
| [ValkeyCluster](config/samples/valkey_v1alpha1_valkeycluster.yaml) | Create `prod-cluster` with three shards and one core replica per shard. Use a cluster-aware client with seed `prod-cluster-vkc-client:6379`. |
| [ValkeySentinel](config/samples/valkey_v1alpha1_valkeysentinel.yaml) | Create `prod-sentinel` with two core replicas and three voters. Discover `mymaster` via `prod-sentinel-vks-sentinel:26379` or use `prod-sentinel-vks-primary:6379`. |
| [ValkeyUser](config/samples/valkey_v1alpha1_valkeyuser.yaml) | Provide `app-reader-credentials` with key `password`. The example grants read access to `app:*`. Wait for a Ready condition and `status.appliedRevision`. |
| [ValkeyBackup](config/samples/valkey_v1alpha1_valkeybackup.yaml) | Capture a per-shard RDB backup to the `valkey-backups` bucket using `backup-s3-creds`. Check `status.phase` and `status.manifestSha256`. |
| [ValkeyScheduledBackup](config/samples/valkey_v1alpha1_valkeyscheduledbackup.yaml) | Run at 02:00 UTC, forbid overlap, skip missed runs and keep seven child backup records. |
| [ValkeyRestore](config/samples/valkey_v1alpha1_valkeyrestore.yaml) | Bind a new target named `prod-cluster-restored` to `prod-cluster-restore-01` before bootstrapping it. The restore references `prod-cluster-backup-01`. |

```sh
kubectl apply -f config/samples/valkey_v1alpha1_valkeycluster.yaml
kubectl wait --for=condition=Ready valkeycluster/prod-cluster --timeout=10m
kubectl apply -f config/samples/valkey_v1alpha1_valkeyuser.yaml
kubectl get pods -L valkey-cube.io/tier,valkey-cube.io/role
```

## Ownership and scaling

| Actor | Fields and behavior |
|---|---|
| GitOps, e.g. `argocd-controller` | Apply the Pod template, storage, config, core replicas and policies with server-side apply (SSA). Omit delegated fields, including explicit zeroes from examples. |
| HPA, `kube-controller-manager` | Set `readerScaleMode: HpaDelegated` and omit `spec.readReplicas`. Both topologies expose this field through `/scale`. HPA reads `status.readReplicas` and `status.readerSelector`. Core HA members and voters are excluded. |
| `valkey-shard-autoscaler` | Enable `spec.shardAutoscaling` (`ValkeyShardAutoscalingSpec`) and omit `spec.shards`. The controller applies only the shard count without force. An ownership conflict leaves the declared count intact. |
| `valkey-operation-executor` | Uses resource-version compare-and-swap on `status.operation` and `status.completedRestoreUid`. It serializes topology changes, ACL writes, backup barriers and restores per target. |
| Cluster and Sentinel controllers | Own topology status including members, counts, phase, conditions, selector and allocation counters. Separate managers synchronize role labels. |

Use `kubectl scale valkeycluster/prod-cluster --replicas=3` to exercise the reader pool before attaching an HPA. The read Service selects the pool when configured and core replicas otherwise. Readers do not participate in promotion. Track `status.readyReadReplicas` separately from the pool size.

For example, set `spec.shardAutoscaling` to `{enabled: true, minShards: 3, maxShards: 9, memoryScaleOutPercent: 75}`. Set a memory limit or `maxmemory` so utilization can be calculated. The controller tracks the busiest primary using memory and RSS, waits for sustained demand and checks zone quorum. With three zones and strict quorum, four primaries could lose two in one zone, so the next safe count after three is five. Automatic scale-in requires explicit opt-in and a memory headroom check.

## Security and day-two operations

- **TLS and mTLS.** Use `spec.tls.issuerRef` for cert-manager or `spec.tls.secretName` for an existing Secret with `ca.crt`, `tls.crt` and `tls.key`. Include Pod DNS SANs under the peers Service and, for Sentinel, the voter headless Service. For example, use `*.db-vks-peers.ns.svc.cluster.local` and `*.db-vks-sent-hl.ns.svc.cluster.local`. Include client-facing Service names as needed. With `requireClientAuth: true`, supply trusted client certificates. `autoReloadIntervalSeconds` configures `tls-auto-reload-interval`. The observer disables TLS resumption and checks the served leaf serial and SHA-256 on a full handshake, including voters.
- **Credentials.** Use Secret references for application passwords. Set `disconnectOnRevoke: true` to kill existing sessions when access is revoked. Rotate the internal operator password with a new token for each request. The controller keeps the old password as a secondary, reloads ACLs, verifies new primary logins everywhere, then removes the retired hash. Check the rotation events and Ready condition.
- **Maintenance.** Set `spec.maintenance.paused: true` before manual changes. Record the reason and reconcile desired settings before resuming. Native quorum still handles failures. Managed configuration, permissions and topology converge again after resume.
- **Recovery.** Inspect `status.members`, logs and the surviving data before replacing a lost or mismatched volume. In `RecoveryRequired`, request a new incarnation with `valkey-cube.io/replace-member-volume='<member-name>:<incarnation>:<pvc-uid>'` using the recorded identity. The guard checks the incarnation and native node ID before starting. A replacement cannot reconstruct a lost last copy.
- **Retention.** `storage.retentionPolicy.whenScaled`, `whenDeleted` and `whenReplaced` default to `Retain`. Retained PVCs have no cascading owner reference. Backups also default to `artifactRetentionPolicy: Retain`. Budget for retained storage and verify recoverability before explicitly choosing `Delete` or cleaning up orphaned data.

```sh
kubectl annotate valkeycluster prod-cluster valkey-cube.io/rotate-operator-credentials=rot-2026-12-31 --overwrite
kubectl describe valkeycluster prod-cluster
```

## Backup and cold restore

For S3, provide a dedicated credentials Secret with `accessKeyId`, `secretAccessKey` and optional `sessionToken`. Configure bucket, region, prefix and, for compatible services, endpoint and path style. Size the EmptyDir or ephemeral PVC spool for all shard files. A backup barrier protects topology during capture. Each shard has its own point in time, so applications needing a common write boundary must coordinate writers.

1. The Job runs `valkey-tool capture` against each selected replica using diskless PSYNC. Primary fallback requires explicit permission. Capture checks format, CRC64 and the byte limit.
2. The official Valkey image runs `valkey-check-rdb` on the read-only spool without storage or database credentials.
3. `valkey-tool upload` uploads files under a backup-specific prefix and commits the manifest last. The controller checks the upload summary and manifest before declaring success.

To restore, copy the Cluster sample to a new name, provide matching TLS credentials, and set `spec.bootstrap.restoreName: prod-cluster-restore-01` **at creation**. Apply the restore sample. The restore barrier protects the new target while the controller verifies the manifest digest and `valkey-tool restore` stages each source shard into an empty primary PVC. With AOF enabled, the RDB becomes the base file of a new AOF manifest. The controller assigns missing slot ranges, records the completed restore UID and can rebalance onto additional shards online. Wait for both restore success and target readiness. Recreate application users for the new target.

For physical backups, use `method: VolumeSnapshot` and `destination.volumeSnapshot.volumeSnapshotClassName` with a snapshot-capable CSI driver and the snapshot CRDs/controller. The operator checks snapshot readiness. The automated cold-restore path consumes RDB manifests. Plan CSI recovery separately.

## Observability

The default overlay exposes authenticated HTTPS `/metrics` on 8443. Scrape `valkey_cube_target_healthy`, `valkey_cube_target_phase_info`, `valkey_cube_ready_shards`, `valkey_cube_ready_members` and `valkey_cube_operations_total` alongside `controller_runtime_*` metrics. Target gauges disappear during finalization. Check `/healthz` and `/readyz` on 8081 for manager health and webhook readiness.

For Valkey-level metrics enable `spec.metrics.enabled` to run `oliver006/redis_exporter` on port 9121. With Prometheus Operator installed, set `spec.metrics.serviceMonitor.enabled` and labels matching your Prometheus selector. The [manager monitor](config/prometheus/) is configured independently.

## Build and test

Use the .NET 11 SDK, clang, zlib development headers and Make. Deployment also needs kubectl and kustomize. [NuGet.Config](NuGet.Config) points to a local Cubebuilder feed and cache. Make the three local packages available at those paths or adapt the configuration, including inside the manager Docker build stage. Set `CONTROLLER_GEN` to a matching controller-gen executable or let Make install the pinned tool.

```sh
unset NUGET_PACKAGES
export CONTROLLER_GEN=/home/user/dev/csharp/valkey-cube/bin/controller-gen
dotnet restore ValkeyCube.slnx
make generate manifests
dotnet build ValkeyCube.slnx -warnaserror
dotnet test ValkeyCube.slnx
VALKEY_DOCKER_TEST=1 dotnet test ValkeyCube.slnx -m:1
make publish-all
make docker-build-all
```

The regular suite runs real loopback HTTPS admission and HTTP metrics/health requests plus generated-schema FakeClient tests. Live tests require Linux Docker with host access to bridge IPs and bind mounts, a non-root user with Docker access and `valkey/valkey:9` resolving to 9.2.2. They run real guard scripts, servers, Sentinel and RDB checks. Kubernetes scheduling and status updates are simulated. The tool runs in process with mount paths mapped to temporary directories and a loopback S3 test server. These tests do not exercise API server CEL, actual PDB enforcement or a CSI driver.

Native outputs are `bin/publish/ValkeyCube` and `bin/publish-tool/valkey-tool`. The container targets package them as `/manager` and `/valkey-tool`. Use `make docker-build` or `make docker-build-tool` to build one image.

### Manager options

Use `--help` for syntax, or pass flags through `make run RUN_ARGS='--webhook-port=-1'` for local development with webhooks disabled.

| Flags | Defaults and use |
|---|---|
| `--valkey-tool-image` | Overrides nonblank `VALKEY_TOOL_IMAGE`, then falls back to `ghcr.io/valkey-cube/valkey-tool:0.1.0`. Applies to backup and restore. |
| `--backup-job-ttl-seconds` | Unset by default. A nonnegative integer sets the finished Job TTL. Allow time for the controller to collect the upload summary. Zero permits immediate cleanup. Backup CR expiry uses `spec.ttlSeconds`. |
| `--metrics-bind-address`, `--metrics-secure`, `--enable-http2` | Metrics disabled at `0`, secure serving on, HTTP/2 off. |
| `--metrics-cert-path`, `--metrics-cert-name`, `--metrics-cert-key` | Serving certificate directory and file names (`tls.crt`, `tls.key`). |
| `--health-probe-bind-address`, `--leader-elect`, `--leader-election-namespace` | Probes on `:8081`, election off by default. The Deployment enables election. |
| `--webhook-port`, `--webhook-drain-delay` | Port 9443, drain delay zero. Accepts durations such as `500ms`, `5s`, `1m` and `00:00:05`. |
| `--webhook-cert-path`, `--webhook-cert-name`, `--webhook-cert-key`, `--webhook-client-ca-name` | Webhook serving directory, certificate and key names, and optional client CA file. |

## Design

The [project principles](.agents/PRINCIPLES.md) give native quorum responsibility for unexpected failover and the controller responsibility for planned changes (P01). The operator directly manages Pods and PVCs (P02), integrates Kubernetes ecosystem APIs (P03), separates resources by lifecycle and permissions (P04), reconciles drift within declared ownership boundaries (P05) and preserves storage by default (P06).

The [FR–DP matrix](docs/axiomatic-design.md) is lower triangular. API contracts and transports form the base. Workload builders project resources, observers read them, pure planners choose transitions, and a serialized executor applies changes. Controllers coordinate the loop. The separate tool reuses the transport and storage contracts without a Kubernetes dependency.
