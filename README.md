<p align="center">
  <img src="docs/overrides/assets/logo.svg" width="80" alt="">
</p>

<h1 align="center">valkey-cube</h1>

> [!WARNING]
> This is an experimental vibe coding project. We do not recommend using it.
>
> 本项目是 Vibe Coding 实验性项目，不建议使用。

<p align="center">
  <a href="https://github.com/eimsound/valkey-cube/actions/workflows/lint.yml"><img src="https://github.com/eimsound/valkey-cube/actions/workflows/lint.yml/badge.svg?branch=main" alt="Lint on main"></a>
  <a href="https://github.com/eimsound/valkey-cube/actions/workflows/test.yml"><img src="https://github.com/eimsound/valkey-cube/actions/workflows/test.yml/badge.svg?branch=main" alt="Tests on main"></a>
  <a href="https://github.com/eimsound/valkey-cube/actions/workflows/docs.yml"><img src="https://github.com/eimsound/valkey-cube/actions/workflows/docs.yml/badge.svg?branch=main" alt="Documentation on main"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="Apache-2.0 license"></a>
</p>

<p align="center">
  <a href="https://eimsound.github.io/valkey-cube/">Documentation</a> ·
  <a href="https://eimsound.github.io/valkey-cube/zh/">中文文档</a> ·
  <a href="CONTRIBUTING.md">Contributing</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

valkey-cube is a Kubernetes operator for Valkey 9.2+. It manages Valkey Cluster for sharded data and Valkey Sentinel for a single replicated dataset. It does not support Redis OSS or Valkey versions before 9.2.

The operator uses [Cubebuilder](https://github.com/eimsound/Cubebuilder). The .NET 11 Native AOT build produces the `ValkeyCube` manager and a standalone `valkey-tool` binary for backup and restore.

## What the operator manages

- The operator manages each member's Pod and persistent volume claim directly. It retains claims by default when you scale down, replace a member or delete a topology.
- Valkey Cluster and Sentinel use native quorum for unexpected failover. The operator runs one planned operation at a time per topology. It checks health and replication progress before switching primaries.
- In preview.9, Cluster uses `spec.readersPerShard` to give each shard the same number of readers. Only Sentinel exposes `spec.readReplicas` through `/scale` for manual or scheduled scaling. Both counts default to zero. Readers cannot become primaries.
- [Topology readiness](docs/src/scaling.md#service-handoff-and-readiness) checks EndpointSlices for the Sentinel primary or Cluster client Service independently of `ReadServiceAvailable`. For every planned reader retirement, the controller waits 2 seconds after observing a replacement endpoint and withdrawal of the retiring endpoint. Node routing can still lag and existing connections can break.
- The Cluster shard autoscaler uses memory readings and zone quorum checks to adjust the shard count.
- The operator supports TLS and mutual TLS. It applies ACL rules for application users and rotates its own credentials on request.
- `valkey-tool` captures RDB files through diskless replication, uploads them to S3 and restores them into a new topology. The operator also supports CSI `VolumeSnapshot` backups.
- The manager exposes Prometheus metrics for topology health and operations. Set `spec.metrics.enabled` to `true` to run the `redis_exporter` sidecar for Valkey metrics.

## Quick start

### Deploy the operator

Install `kubectl` and cert-manager first. Use a Kubernetes account that can install CRDs, cluster roles and webhooks. Choose one method to install the operator and all six CRDs.

**Upgrading from preview.8?** Follow the [ordered CRD, RBAC and image upgrade](docs/src/getting-started.md#upgrade-from-preview8) before changing any topology.

- [Read readiness](docs/src/scaling.md#service-handoff-and-readiness) now waits for a verified replica in the read Service's EndpointSlices. Proxies can still lag during a switch.
- [Revocation Events](docs/src/security.md#verify-revocation) distinguish session disconnects from confirmed login denial on each member. One test delayed Secret projection by about 86.7 seconds. Manual in-memory ACL edits can be lost on reload. Export Events before they expire and [check pending deliveries](docs/src/operations.md#check-pending-denial-events) if deletion stalls.

**Helm (OCI chart)**

```sh
helm install valkey-cube oci://ghcr.io/eimsound/charts/valkey-cube \
  --version 0.1.0-preview.9 -n valkey-cube-system --create-namespace
```

Use a values file or [`--set-string` overrides](docs/src/getting-started.md#install-with-helm) to change the manager or tool image. Helm replaces the entire `manager.env` list, so include `VALKEY_TOOL_IMAGE` when overriding it.

**Single-file manifest**

```sh
kubectl apply -f https://github.com/eimsound/valkey-cube/releases/download/v0.1.0-preview.9/install.yaml
```

The [GitHub Release](https://github.com/eimsound/valkey-cube/releases/tag/v0.1.0-preview.9) also includes `valkey-cube-0.1.0-preview.9.tgz` and SHA-256 checksums for both files.

**Kustomize from source**

With the .NET 11 SDK, GNU Make and Kustomize, deploy the [default overlay](config/default/kustomization.yaml) from the repository root.

```sh
make deploy IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.9
```

If you [build and push your own images](docs/src/reference.md#build-from-source), set `IMG` to the manager image and [override `VALKEY_TOOL_IMAGE`](docs/src/getting-started.md#override-the-tool-image-optional) for backup and restore.

After installation, wait for the manager to become ready.

```sh
kubectl -n valkey-cube-system rollout status deployment/valkey-cube-controller-manager
```

### Create a Cluster and grant read access

Run the sample commands from the repository root. The [Cluster sample](config/samples/valkey_v1alpha1_valkeycluster.yaml) creates three shards with one replica each. Replace `az-a`, `az-b` and `az-c` with your nodes' `topology.kubernetes.io/zone` values. The default StorageClass must support six `10Gi` volumes with `ReadWriteOncePod`.

On nodes without zone labels, replace the sample's entire `spec.placement` block with the [hostname example](docs/src/topologies.md#nodes-without-zone-labels). Set `topologyKey: kubernetes.io/hostname`, set `strictZoneQuorum: false` and omit `preferredZones`. This spreads Pods across hosts when possible. It provides no guarantee against zone loss.

Use the same application namespace for both samples and their Secrets. The Cluster sample requires mTLS. Prepare [a certificate for the Pod and Service names](docs/src/security.md#check-subject-alternative-names) with both server and client authentication.

Set `SECRET_DIR` to a directory outside the repository with `ca.crt`, `tls.crt`, `tls.key` and a file named `password`. Use a nonempty UTF-8 password without a trailing newline.

```sh
kubectl create secret generic prod-cluster-tls \
  --from-file="$SECRET_DIR/ca.crt" --from-file="$SECRET_DIR/tls.crt" --from-file="$SECRET_DIR/tls.key"
kubectl apply -f config/samples/valkey_v1alpha1_valkeycluster.yaml
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m

kubectl create secret generic app-reader-credentials --from-file="$SECRET_DIR/password"
kubectl apply -f config/samples/valkey_v1alpha1_valkeyuser.yaml
kubectl wait --for=condition=Ready vku/app-reader --timeout=5m
```

The `app-reader` user can read keys that match `app:*`. [Test the connection](docs/src/getting-started.md#test-the-connection) to `prod-cluster-vkc-client:6379` with `valkey-cli`, a trusted client certificate and the password.

## Custom resources

All six resources use `valkey.valkey-cube.io/v1alpha1`. Create users, backups, schedules and restores in the namespace of the topology they reference.

| Kind and sample | Short name | Purpose |
| --- | --- | --- |
| [ValkeyCluster](config/samples/valkey_v1alpha1_valkeycluster.yaml) | `vkc` | Manage shards, core replicas and readers. |
| [ValkeySentinel](config/samples/valkey_v1alpha1_valkeysentinel.yaml) | `vks` | Manage one primary, its replicas, readers and Sentinel voters. |
| [ValkeyUser](config/samples/valkey_v1alpha1_valkeyuser.yaml) | `vku` | Set ACL rules and reference a password Secret. |
| [ValkeyBackup](config/samples/valkey_v1alpha1_valkeybackup.yaml) | `vkb` | Capture RDB files or take volume snapshots. |
| [ValkeyScheduledBackup](config/samples/valkey_v1alpha1_valkeyscheduledbackup.yaml) | `vksb` | Schedule backups and set how many completed records to keep. |
| [ValkeyRestore](config/samples/valkey_v1alpha1_valkeyrestore.yaml) | `vkr` | Initialize a new topology with an RDB backup. |

## Documentation

- [Compare Cluster and Sentinel](docs/src/index.md) and [deploy either topology](docs/src/getting-started.md).
- [Configure placement, storage and rolling upgrades](docs/src/topologies.md).
- [Scale readers and shards, delegate Sentinel scaling and check Service readiness](docs/src/scaling.md).
- [Configure certificates, ACL users and credential rotation](docs/src/security.md).
- [Schedule backups and restore a new topology](docs/src/backup-and-restore.md).
- [Monitor health, pause reconciliation and recover a member volume](docs/src/operations.md).
- [Look up manager and valkey-tool options](docs/src/reference.md).

## Build from source

Use the .NET 11 SDK and GNU Make. The build gets Cubebuilder `0.1.0-preview.1` packages from NuGet.org. On Debian and Ubuntu, install `clang` and `zlib1g-dev` for Native AOT.

```sh
make lint
make test
make publish-all
```

See the [contribution guide](CONTRIBUTING.md) for focused tests and the [build reference](docs/src/reference.md#build-from-source) for container images.

## Contributing

[Open an issue](https://github.com/eimsound/valkey-cube/issues) for a bug or feature request. Read the [contribution guide](CONTRIBUTING.md) before submitting a pull request.

## Security

Follow the [security policy](SECURITY.md) to report a suspected vulnerability in private.

## License

valkey-cube uses the [Apache License, Version 2.0](LICENSE).
