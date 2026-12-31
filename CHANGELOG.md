# Changelog

## Unreleased

## 0.1.0-preview.9 - 2027-01-01

### Breaking changes

- Removed the Reader scaling mode from both topologies. Cluster replaces the flat Reader count and scale subresource with `readersPerShard` and per-shard coverage. Sentinel retains `readReplicas` and scale. Both requested and maximum shard counts must fit 2048 members.
- Removed snapshot clone export, backup consistency class, schedule concurrency policy, restore mode, the CPU autoscaling threshold, the unused probe account, the topology Pending phase and the unused operation cooldown phase. Backup method determines consistency. Scheduled runs remain mutually exclusive.
- Restore requires sourceTopology and expectedShardCount and complete slot coverage. Older manifests are rejected. TTL is capped at ten years. Pending denial events are bounded. Admission validates quantities, schedules, time zones, reserved metadata, scrape durations and mutually exclusive destinations.
- Cluster status gains coldBaseline and coldRestart. ColdRestart is a separate operation with an expiring single-use authorization. PVC deletion uses the topology finalizer and UID checks. The operator accepts `--cluster-domain` and ephemeral spool PVCs accept accessMode.
- Readiness checks both Service publications. Planned Reader retirement waits for endpoint withdrawal and a two-second grace period. Successful and failed backups have separate retention counts.

### Upgrade from preview.8

1. Suspend scheduled backups and wait for Jobs, restores, migrations and operations to finish. Stop writers to the custom resources. Save the current Helm values and manifests, record PVC UIDs and back up the volumes. Keep topology deletion disabled until you verify PVC ownership.
2. Remove obsolete fields from your manifests. Choose an explicit Cluster `readersPerShard` count. The old total has no automatic conversion. Stop all preview.8 manager replicas so they cannot reconcile the new schema.
3. Apply all six preview.9 CRDs from `config/crd/bases` and wait for Established. Verify the Cluster scale endpoint is gone and the Sentinel scale endpoint remains. Apply the release RBAC before starting the manager. Grant update on `valkeyclusters/status` for recovery checkpoints. Retain EndpointSlice list, PVC patch/delete and Event create permissions.
4. Upgrade the chart to `0.1.0-preview.9` with reviewed values. Restore the manager replica count and check the image digest override, `--valkey-tool-image` and `VALKEY_TOOL_IMAGE`. Both binaries must use preview.9. Wait for the Deployment and webhook endpoints. Webhook paths are unchanged.
5. Apply revised resources. Check all active and retired PVCs for topology owner references, verify service endpoints and check `status.coldBaseline` on eligible Clusters. Take a fresh backup with the new manifest fields before resuming schedules. Do not use a manager-only rollback.

## 0.1.0-preview.8 - 2027-01-01

### Upgrade from preview.7

1. Apply the preview.8 `ValkeyUser` CRD first. Verify that its status schema includes `denialVersion`, `denialOnDelete`, `deniedMembers` and `pendingDenials`. The old schema can discard pending audit records.
2. Update manager RBAC before rollout. Grant `list` on `endpointslices.discovery.k8s.io` and verify `create` on core API `events` in every managed namespace.
3. Roll out the preview.8 manager and wait for all replicas. Verify the separate `valkey-tool` image also uses preview.8. Check `manager.image.digest`, `--valkey-tool-image` and `VALKEY_TOOL_IMAGE` (Helm `manager.env`). Existing Jobs and Pods keep their images. Webhook rules and the tool contract are unchanged.
4. Check `Ready`, `Degraded` and `ReadServiceAvailable` on each topology. Verify that `ValkeyUser.status.pendingDenials` drains and collect denial Events before they expire.

### Fixed

- On disable or deletion, each `ValkeyUser` records a named `AclAuthenticationDenied` Event per verified data member and revocation version. It records when the live ACL confirmed denial of new logins, independently of session disconnection. A delayed Secret projection can still allow logins until the member reloads the file. A test delayed projection by about 86.7 seconds on one Pod. Manual in-memory ACL changes can be overwritten by a reload.
- Pending deliveries survive manager restarts and lost responses. An Event API outage can grow the backlog, delay `appliedRevision` with `AclEventPending` and hold the deletion finalizer even after access is revoked. Export Events for longer retention.
- Cluster and Sentinel report `Ready` only after an EndpointSlice publishes a ready endpoint for a verified replica in the intended read pool. At zero readers, retirement waits for a published core replica endpoint. `AwaitingReadEndpoint` indicates publication is still pending. Proxies may take longer to route traffic.

## 0.1.0-preview.7 - 2026-12-31

### Upgrade from preview.6

1. Check replication links and Sentinel quorum. If you manage RBAC separately, verify that the manager can create core API Events in each topology namespace. CRDs, webhook rules and the tool contract are unchanged.
2. Roll out the preview.7 manager and verify that the separate `valkey-tool` image also uses preview.7. Review `manager.image.digest`, `--valkey-tool-image` and `VALKEY_TOOL_IMAGE` (Helm `manager.env`). Existing Jobs and Pods keep their original images.
3. Check `Ready`, `Degraded` and the new `ReadServiceAvailable` condition. It reports whether the observed read Service selector matches a verified Ready replica. EndpointSlice updates can lag.

### Fixed

- Cluster and Sentinel wait for a verified replica with observed serving labels before switching reads to dedicated readers. When scaling to zero, verified readers can keep serving until a core replica is selectable. Retirement waits for a fresh check of the core selector.
- Before clearing stale Sentinel entries with `SENTINEL RESET`, the operator checks that the remaining healthy voters meet quorum and see one another. Look for `AwaitingSentinelQuorum` during rediscovery. If quorum requires every voter, the operator skips the reset and reports `SentinelCleanupDeferred` under `Degraded`. The topology can remain `Ready`.
- When several users are disabled or deleted together, the operator issues one `ACL LOAD` per affected member on each retry for the same file. Each requested `CLIENT KILL USER` can run separately without restarting the delay. A disconnect alone cannot confirm revocation.
- The operator records pending credential rotation Event IDs in the internal ACL Secret and retries delivery in order across manager restarts. If the API blocks Event creation, the current ACL change can finish. The next rotation waits until the operator confirms delivery of `OperatorCredentialRotationCompleted`.

## 0.1.0-preview.6 - 2026-12-31

### Upgrade from preview.5

1. Check TLS Secrets and Service DNS names, Sentinel quorum, replication and PVC identities. Preserve a verified backup and review `whenReplaced`. Check scheduled backup time zones and S3 manifest and shard keys. Suspend schedules and let active backups and restores finish.
2. Roll out the preview.6 manager first. CRDs and webhook rules are unchanged from preview.5. Wait for all manager replicas before starting work with the new tool. Older managers cannot interpret its new restore exit code.
3. Verify the separately versioned `valkey-tool` image is also on preview.6. Update any `--valkey-tool-image` or `VALKEY_TOOL_IMAGE` override, including Helm `manager.env`. Existing Jobs and Pods keep their images. Check readiness and resume schedules.

### Compatibility

- Cluster and Sentinel validate the TLS Secret independently of the certificate running on each Pod. An invalid key, certificate, trust chain or missing Service DNS SAN blocks readiness even if all Pods loaded the leaf. Cover at least one DNS alias per client-facing Service as well as the Pod names.
- A returning Sentinel primary needs verified replication history or proof that all databases are empty at offset zero before automatic reattachment. If the copies may have diverged, `RecoveryRequired` withdraws data endpoints. Preserve and compare both copies before authorizing replacement of the exact member, incarnation and PVC UID with `valkey-cube.io/replace-member-volume=<member>:<incarnation>:<pvc-uid>`.

### Fixed

- Missing S3 manifests or shards fail restores with `RestoreObjectNotFound` (tool exit code 8). Transient S3 GET failures get up to three attempts. Exhausted manifest reads report `ManifestReadFailed`. Storage or timeout failures after three init container restarts report `RestoreInitRetriesExhausted`.
- The manager image includes IANA time zone data. Scheduled backups distinguish `InvalidSchedule` from `UnknownTimezone`.
- Concurrent user deletions share ACL reload backoff while Secret updates propagate. Each user still gets a separate disconnect request when enabled.
- `valkey_cube_unplanned_failovers_total` reports zero from the first target observation, preserves early failovers and resets for a new target UID.
- When Sentinel scales only readers to zero, the read Service switches to verified core replicas even if a reader is unreachable. Eviction waits for a fresh selector check and member readiness.

## 0.1.0-preview.5 - 2026-12-31

### Upgrade from preview.4

1. Check existing settings below. CRD schemas are unchanged from preview.4. For older schemas, apply current CRDs first to preserve `status.topologyRetries`.
2. Roll out the preview.5 manager and matching `valkey-tool` with existing webhook rules. Wait for every manager replica to serve the new routes. Enabling them earlier can block creates and updates.
3. Upgrade the Helm chart with `webhook.enabled=true` and `certManager.enabled=true`, or apply the updated `install.yaml` or default Kustomize manifests. Image changes alone miss the new rules and manager memory limit (`256Mi`, up from `128Mi`, with a `64Mi` request). Remove stale overrides.

### Compatibility

- Cluster and Sentinel webhooks reject changes to `spec.persistence.appendOnly`. Live AOF drift blocks readiness without an online toggle. Remove `valkey-cube.io/` labels from user settings and duplicate `spec.config` directives, including case variants and `slowlog`/`commandlog` aliases.
- Use distinct, nonblank `preferredZones`. With `strictZoneQuorum: true`, omit the list or specify at least three zones. Cluster must retain a primary majority after losing one zone.
- New webhooks validate S3 endpoints for `ValkeyBackup`, `ValkeyScheduledBackup` and `ValkeyRestore`. Omit the endpoint or use an absolute HTTP(S) URL without user information, whitespace, query or fragment. Backup and restore check Secrets before capture or manifest download. Only nonblank `accessKeyId` and `secretAccessKey` plus optional `sessionToken` are allowed, all UTF-8.

### Fixed

- Definitive Pod creation denials release the topology lock for ACL revocation during retry backoff. Sentinel retries recheck Pod absence and PVC identity. Resource requests defaulted from limits no longer trigger spurious rollouts.
- Sentinel checks for empty data or compatible replication history before reattachment. Client and read Services withdraw unverified endpoints even during maintenance. Scaling readers to zero restores reads from core replicas. Cluster scale-in can resume after a verified `maxmemory` increase.
- Revocation events distinguish killed or absent sessions from login denial inferred from each member’s ACL. If Valkey reports a missing user during deletion, the operator checks both account and session absence. Clients can reconnect until ACL propagation completes. Unreachable members delay confirmation. Operator rotation waits for every member to accept the new password and show the single-password ACL.

## 0.1.0-preview.4 - 2026-12-31

### Fixed

- When ResourceQuota rejects creation of a Cluster member Pod, ACL sync no longer resets the exponential backoff for retries. User revocation can still proceed.

### Upgrade note

If you manage CRDs separately, update the Cluster and Sentinel CRDs before upgrading the manager so Kubernetes can store `status.topologyRetries`.

## 0.1.0-preview.3 - 2026-12-31

### Fixed

- Topology inventory now ignores backup Job Pods, including those created by preview.2. New backup Jobs keep `valkey-cube.io/target-uid` only on the Job. Use `valkey-cube.io/backup-uid` to select a backup's Pods.
- The operator can recreate a lost Cluster primary Pod on its original PVC after confirming the new primary owns the shard's slots and verifying the bound PVC's UID.
- User and topology controllers coordinate ACL reload retries while Kubernetes projects Secret updates to members, reducing repeated reloads.

## 0.1.0-preview.2 - 2026-12-31

### Fixed

- All six CRDs now declare the required condition fields, so Kubernetes accepts the Helm chart and installation manifest.
- Valkey can adjust its default client limit to the container's open-file limit. The operator only enforces `maxclients` when you set it in `spec.config`. Rejected configuration changes trigger exponential backoff and report the failing command and member in status, events and logs.
- Clusters without zone labels can reach `Ready` when `strictZoneQuorum` is false and `preferredZones` is empty. Each condition now reports its own reason. Interrupted setup can resume without treating lost observations as a new bootstrap.
- Concurrent user changes share ACL synchronization and verification. The renderer emits each final safety denial once.

### Changed

- The manager retains less informer data and ships less Native AOT serialization metadata. Its default memory limit remains `128Mi`.
- Primary and reader placement favors spreading across available failure domains. On two hosts, use `placement.topologyKey: kubernetes.io/hostname` with `strictZoneQuorum: false` for best-effort spreading.
- The Helm chart uses the manager's own metrics certificate by default. Set `metrics.useCertManager=true` if you rely on the generated metrics Secret. Webhook certificate issuance is unchanged.
- Releases now require a successful Kind deployment with three ready shards, no zone labels and a low file descriptor limit.

## 0.1.0-preview.1 - 2026-12-31

### Added

- Install the operator with the [Helm chart](dist/chart/) published to `oci://ghcr.io/eimsound/charts/valkey-cube` or the consolidated `install.yaml` release manifest.
- The operator defines six namespaced resources under `valkey.valkey-cube.io/v1alpha1`. [Samples](config/samples/) cover `ValkeyCluster`, `ValkeySentinel`, `ValkeyUser`, `ValkeyBackup`, `ValkeyScheduledBackup` and `ValkeyRestore`.
- The operator creates and manages member Pods and persistent volume claims for Cluster shards and Sentinel replication groups. Valkey quorum handles unexpected failover. The operator serializes planned upgrades, primary switches and slot migrations per topology. It retains claims by default on scale-down, replacement and deletion.
- Both topologies expose `spec.readReplicas` through `/scale` for a separate reader pool. A HorizontalPodAutoscaler can manage that field.
- The Cluster shard autoscaler uses memory samples and zone quorum checks to adjust `spec.shards`. It leaves the count unchanged on a field ownership conflict. Omit [delegated fields](docs/src/scaling.md#assign-each-field-to-one-writer) from GitOps manifests.
- The operator supports TLS and mutual TLS with a certificate Secret or a cert-manager issuer. It applies ACL rules for application users and checks the new operator password on each member before retiring the previous password.
- Backup Jobs capture an RDB file per shard through diskless replication and upload the manifest to S3 after the files. Users can schedule recurring backups or request CSI `VolumeSnapshot` backups. A cold restore loads RDB files into empty primary volumes on a new topology.
- The manager exposes Prometheus metrics for member readiness, replication lag, failovers and operations. Users can enable `redis_exporter` sidecars and a `ServiceMonitor` for Valkey metrics.
- The .NET 11 Native AOT build produces the `ValkeyCube` manager and the standalone `valkey-tool` binary. The build uses `Cubebuilder.KubeMachinery`, `Cubebuilder.ControllerRuntime` and `Cubebuilder.ControllerTools.Cli` version `0.1.0-preview.1` from NuGet.org.
- The Zensical site covers deployment, operations and command options in [English](https://eimsound.github.io/valkey-cube/) and [Simplified Chinese](https://eimsound.github.io/valkey-cube/zh/).

### Known limitations

- The operator requires Valkey 9.2 or later. It does not support Redis OSS.
- The [default overlay](config/default/kustomization.yaml) requires cert-manager for the admission webhook certificate even when you supply your own Valkey certificate.
- Each shard has its own RDB capture time. Coordinate application writes if you need a consistent point in time across shards.
- `ValkeyRestore` requires an RDB manifest. Recover [CSI snapshots](docs/src/backup-and-restore.md#take-csi-snapshots) through your storage driver.
- The [live Docker tests](CONTRIBUTING.md#live-valkey-with-docker) run Valkey 9.2.2 with a simulated Kubernetes API. The test suite does not check API server evaluation of CEL rules, PodDisruptionBudget enforcement or CSI driver behavior.
