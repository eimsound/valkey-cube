# Changelog

## Unreleased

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
