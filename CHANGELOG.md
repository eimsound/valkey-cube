# Changelog

## Unreleased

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
