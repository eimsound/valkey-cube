# Backup and restore

Use `ValkeyBackup` for one run and `ValkeyScheduledBackup` for recurring runs. Choose `Rdb` for an S3 backup that `ValkeyRestore` can load into a new topology. Choose `VolumeSnapshot` for physical copies of CSI volumes. Keep the requests and Secrets in the target namespace.

## Prepare S3 and temporary storage

Create the bucket and a dedicated Secret. The only allowed keys are `accessKeyId` and `secretAccessKey` (both required and nonblank) and optional `sessionToken`. Use UTF-8 for all values. Do not reuse the target’s ACL or TLS Secret. For temporary credentials, add `--from-file=sessionToken`.

```sh
kubectl create secret generic backup-s3-creds --from-file=accessKeyId --from-file=secretAccessKey
```

Set `spec.destination.s3.bucket` and `credentialsSecretName`. The default region is `us-east-1`. Set `forcePathStyle: true` if the service expects the bucket in the URL path. It defaults to `false`.

Omit `endpoint` to use the default. A custom endpoint must be an absolute HTTP or HTTPS URL with a host and no whitespace, user information, query or fragment. Admission checks backup destinations, scheduled backup templates and external restore sources on create and update. Controllers also check endpoints during reconciliation.

Before capture or restore manifest download, the controller checks the referenced Secret. A missing Secret leaves the request pending with `AwaitingS3Credentials` before it acquires the topology lock. Invalid contents fail the request with `InvalidS3Credentials`. These checks cannot establish bucket access.

The backup Job shares one spool across all captures. Budget for the sum of all RDB sizes plus the manifest. `spec.destination.spool` defaults to `storageType: EmptyDir` and `sizeLimit: 20Gi`. Choose `EphemeralPvc` with `storageClassName` for a temporary `ReadWriteOncePod` claim. `maxBytes` limits each capture and defaults to the byte value of `sizeLimit`. An explicit limit must be at least 1048576 bytes.

With `EphemeralPvc`, the Pod owns the `ReadWriteOncePod` (RWOP) claim. While the completed Job and its Pod remain, the spool still occupies disk space. Budget for every retained Pod, including failed runs. When Kubernetes deletes the Pod, it garbage-collects the claim. The volume’s reclaim policy determines whether the underlying disk is deleted. Use [`--backup-job-ttl-seconds`](operations.md#retain-volumes-and-backups) to limit how long Kubernetes keeps finished Jobs.

## Capture an RDB backup

Save the following resource as `backup.yaml`. The backup spec is immutable. Give each run a new name.

```yaml
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyBackup
metadata:
  name: prod-cluster-backup-01
spec:
  targetRef: {kind: ValkeyCluster, name: prod-cluster}
  method: Rdb
  allowPrimaryFallback: false
  destination:
    s3:
      bucket: valkey-backups
      prefix: prod-cluster/
      region: us-east-1
      credentialsSecretName: backup-s3-creds
    spool:
      storageType: EmptyDir
      sizeLimit: 20Gi
  artifactRetentionPolicy: Retain
```

The operator records the topology before capture and checks it again before reporting success. This barrier blocks planned topology changes. Each shard has its own capture time. Coordinate application writers if all shards need a common write boundary.

1. A `valkey-tool capture` init container runs for each shard in sequence. It uses diskless `PSYNC` and checks the `VALKEY081` header, CRC64 and byte limit. The operator prefers healthy core replicas, then readers. Set `allowPrimaryFallback: true` to allow capture on a healthy primary when no replica qualifies.
2. The `verify-rdb` init container runs `valkey-check-rdb` from the configured Valkey image against each file. It mounts the spool read-only and receives no Valkey or S3 credentials.
3. `valkey-tool upload` writes the shard objects under `<prefix>/<backup-uid>/` and uploads `backup-manifest.json` last. The controller checks the upload summary when present and downloads the manifest to verify it.

```sh
kubectl apply -f backup.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded vkb/prod-cluster-backup-01 --timeout=1h
kubectl get vkb prod-cluster-backup-01 -o yaml
```

Record `status.manifestPath` and `status.manifestSha256`. Check `status.shardCount` and `status.totalBytes`. If capture fails, inspect `status.jobName` and the corresponding Pod's init container logs.

## Schedule backups

The repository sample runs at 02:00 UTC. Edit `spec.template.destination` to match your bucket and spool, then apply it.

```sh
kubectl apply -f config/samples/valkey_v1alpha1_valkeyscheduledbackup.yaml
kubectl get vksb prod-cluster-nightly -o yaml
```

`spec.schedule` takes five cron fields, such as `"0 2 * * *"`. `timezone` defaults to `UTC`. Scheduled backups cannot overlap. `missedRunPolicy: Skip` skips runs at least one minute late. `RunOnce` starts one run for the latest missed time. Set `suspend: true` to stop new runs.

The manager image includes IANA time zone data. Set `spec.timezone` to a name such as `Asia/Shanghai` for local wall time. If `Degraded=True`, correct `spec.schedule` for `InvalidSchedule` or `spec.timezone` for `UnknownTimezone`. Check the Warning event for the rejected field. Scheduling stops until you fix it.

`retentionCount` keeps the newest 7 successes and 7 failures separately by default. Pruning protects the last success and sources of active restores. Check `status.activeBackupName` and `status.lastSuccessfulBackupName`. The [artifact policy](operations.md) controls what happens to the stored files when a record expires.

## Restore a new topology

Prepare the [TLS Secret](security.md) for the new DNS names. Create a new target with `spec.bootstrap.restoreName` in the initial manifest. You cannot add or change this field later. Use at least as many shards as the source manifest contains. A Sentinel target accepts one source shard.

Save this example as `restore.yaml` and adjust the zone names.

```yaml
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyCluster
metadata:
  name: prod-cluster-restored
spec:
  shards: 3
  placement:
    preferredZones: [az-a, az-b, az-c]
  tls:
    secretName: prod-cluster-restored-tls
  bootstrap:
    restoreName: prod-cluster-restore-01
---
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyRestore
metadata:
  name: prod-cluster-restore-01
spec:
  targetRef: {kind: ValkeyCluster, name: prod-cluster-restored}
  backupName: prod-cluster-backup-01
```

The immutable restore spec requires either `backupName` for a successful RDB backup or `externalSource` with `s3` and `manifestKey`. For an external backup, supply a key such as `prod-cluster/backup-id/backup-manifest.json` and pin `spec.expectedManifestSha256` to the 64 lowercase hexadecimal digits you recorded. Use `spec.spool` to size temporary storage per restore Pod.

The controller verifies the manifest and records `status.verifiedManifestSha256`. A `valkey-tool restore` init container stages each source shard on an empty primary volume. With AOF enabled, it creates an AOF manifest with the RDB as its base. Otherwise it installs `dump.rdb`. The operator assigns missing slots and records `status.completedRestoreUid` on the target. It can rebalance slots onto additional shards online.

```sh
kubectl apply -f restore.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded vkr/prod-cluster-restore-01 --timeout=1h
kubectl wait --for=condition=Ready vkc/prod-cluster-restored --timeout=1h
```

If a manifest or shard is missing, `ValkeyRestore` fails with `RestoreObjectNotFound`. Check the key in `status.conditions` against the backup prefix and manifest. The manager checks the manifest before locking the target. The [restore tool](reference.md#valkey-tool) reports missing objects with exit code 8.

Transient S3 GET failures get up to three attempts. An exhausted manifest read by the manager reports `ManifestReadFailed`. If the restore init container still reports a storage error or timeout after three restarts, the controller fails the restore with `RestoreInitRetriesExhausted`. A terminal failure releases the restore lock. Check the Pod's init container status and previous logs, S3 connectivity and storage before submitting a new restore.

Create new `ValkeyUser` resources for the restored target. Verify application keys before switching clients.

## Take CSI snapshots

Install the snapshot CRDs and controller and use a CSI driver with snapshot support. Replace the class name below with a matching `VolumeSnapshotClass`.

```yaml
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyBackup
metadata:
  name: prod-cluster-snapshot
spec:
  targetRef: {kind: ValkeyCluster, name: prod-cluster}
  method: VolumeSnapshot
  destination:
    volumeSnapshot:
      volumeSnapshotClassName: csi-snapshots
```

The operator creates a `snapshot.storage.k8s.io/v1` `VolumeSnapshot` for each selected claim. It waits for every snapshot to report `status.readyToUse: true`. Snapshots cannot restore data that was never persisted to the volume. Plan volume recovery with your CSI driver. `ValkeyRestore` requires an RDB manifest.

RDB manifests require `sourceTopology` and `expectedShardCount`. Cluster slots must cover all 16384 slots exactly once. Sentinel accepts one shard. Older manifests cannot be restored. Only capture uses `spool.maxBytes`. Ephemeral PVCs accept `spool.accessMode`. Backup Jobs have a one-hour deadline. Restore runs in init containers. After a timeout, existing target Pods or volumes require investigation and the barrier stays in place. ValkeyRestore cannot use VolumeSnapshots.
