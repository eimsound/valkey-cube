# 备份与恢复

单次备份使用 `ValkeyBackup`，定时备份使用 `ValkeyScheduledBackup`。如需通过 `ValkeyRestore` 初始化新拓扑，选择 `Rdb` 并将备份写入 S3。要保存 CSI 卷的物理快照，选择 `VolumeSnapshot`。备份请求和 Secret 均放在目标命名空间。

## 准备 S3 和临时存储

先创建存储桶和专用 Secret。`accessKeyId` 和 `secretAccessKey` 为必填项，值不能为空或只含空白字符。除可选的 `sessionToken` 外，不允许添加其他键。所有值都须使用 UTF-8 编码。不要复用目标的 ACL 或 TLS Secret。使用临时凭据时，加上 `--from-file=sessionToken`。

```sh
kubectl create secret generic backup-s3-creds --from-file=accessKeyId --from-file=secretAccessKey
```

设置 `spec.destination.s3.bucket` 和 `credentialsSecretName`。默认区域为 `us-east-1`。服务要求将存储桶放在 URL 路径中时，设置 `forcePathStyle: true`，默认值为 `false`。

使用默认地址时请省略 `endpoint`。自定义地址须为包含主机名或 IP 的完整 HTTP 或 HTTPS URL，不能含有空白字符、用户信息、查询参数或片段。创建或更新资源时，准入 Webhook 会检查备份目标、定时备份模板和外部恢复源中的地址。控制器在协调时也会检查这些地址。

采集数据或下载恢复清单前，控制器会检查引用的 Secret。若尚未取得拓扑锁且 Secret 不存在，请求会以 `AwaitingS3Credentials` 状态等待。若内容无效，请求会失败，原因为 `InvalidS3Credentials`。这些检查无法确认存储桶访问权限。

备份 Job 的所有分片共用一个暂存卷。容量须能容纳全部 RDB 文件和清单。`spec.destination.spool` 默认为 `storageType: EmptyDir` 和 `sizeLimit: 20Gi`。需要临时 `ReadWriteOncePod` 卷时，选择 `EphemeralPvc` 并指定 `storageClassName`。`maxBytes` 限制单个分片的采集大小，默认取 `sizeLimit` 换算后的字节数。显式设置时最小为 1048576 字节。

使用 `EphemeralPvc` 时，`ReadWriteOncePod`（RWOP）PVC 归 Pod 所有。备份结束后，只要 Job 和 Pod 仍保留，暂存卷就会继续占用磁盘空间。估算容量时须计入所有保留的 Pod，包括失败的任务。Pod 删除后，Kubernetes 会回收 PVC，是否删除底层磁盘取决于卷的回收策略。可通过[设置 `--backup-job-ttl-seconds`](operations.md)控制占用时长。

## 创建 RDB 备份

将以下资源保存为 `backup.yaml`。备份的 `spec` 创建后不能修改，每次运行须使用新名称。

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

Operator 在采集前记录拓扑，报告成功前再次核对。采集期间暂停计划内的拓扑变更。各分片采集时间不同。若要求所有分片的备份对应同一写入时点，须由应用协调暂停写入。

1. 每个分片对应一个执行 `valkey-tool capture` 的初始化容器，按顺序运行。工具使用无盘 `PSYNC`，检查 `VALKEY081` 文件头、CRC64 和字节上限。Operator 优先选择健康的核心副本，其次是只读副本。只有在没有合适副本且 `allowPrimaryFallback: true` 时，才可选择健康的主节点。
2. `verify-rdb` 初始化容器使用所配置的 Valkey 镜像，逐个运行 `valkey-check-rdb` 检查文件。它以只读方式挂载暂存卷，不接收 Valkey 或 S3 凭据。
3. `valkey-tool upload` 将分片文件写入 `<prefix>/<backup-uid>/`，最后上传 `backup-manifest.json`。控制器检查可用的上传摘要，并下载清单进行验证。

```sh
kubectl apply -f backup.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded vkb/prod-cluster-backup-01 --timeout=1h
kubectl get vkb prod-cluster-backup-01 -o yaml
```

保存 `status.manifestPath` 和 `status.manifestSha256`，核对 `status.shardCount` 和 `status.totalBytes`。采集失败时，通过 `status.jobName` 找到对应 Pod，查看初始化容器日志。

## 定时备份

仓库示例在每天 UTC 02:00 执行。按实际存储桶和暂存卷修改 `spec.template.destination` 后应用清单。

```sh
kubectl apply -f config/samples/valkey_v1alpha1_valkeyscheduledbackup.yaml
kubectl get vksb prod-cluster-nightly -o yaml
```

`spec.schedule` 使用五段式 cron 表达式，例如 `"0 2 * * *"`。`timezone` 默认为 `UTC`。计划备份禁止重叠运行。默认的 `missedRunPolicy: Skip` 跳过已迟到至少 1 分钟的任务。`RunOnce` 只补执行最近一次错过的任务。设置 `suspend: true` 可暂停创建新任务。

管理器镜像已包含 IANA 时区数据。将 `spec.timezone` 设为 `Asia/Shanghai` 等时区名即可按当地时间运行。若出现 `Degraded=True`，请根据原因修改对应字段。`InvalidSchedule` 表示 `spec.schedule` 无效，`UnknownTimezone` 表示无法加载 `spec.timezone`。Warning 事件会指出出错的字段，修复后才会恢复调度。

`retentionCount` 默认分别保留最近 7 次成功与 7 次失败记录。清理时保护最近成功的备份和活跃恢复的源备份。可通过 `status.activeBackupName` 和 `status.lastSuccessfulBackupName` 查看当前任务和最近成功的备份。记录过期后如何处理文件取决于[备份保留策略](operations.md)。

## 恢复到新实例

为新域名准备 [TLS Secret](security.md)。创建目标实例时就在清单中指定 `spec.bootstrap.restoreName`，之后不能补加或修改。目标分片数不得少于源清单中的分片数。Sentinel 目标只接受一个源分片。

将以下示例保存为 `restore.yaml`，按实际情况修改可用区名称。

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

恢复请求的 `spec` 创建后不能修改。指定 `backupName` 引用成功的 RDB 备份，或设置 `externalSource.s3` 和 `externalSource.manifestKey` 引用外部备份，两种方式只能选一种。外部清单键可写为 `prod-cluster/backup-id/backup-manifest.json`，建议在 `spec.expectedManifestSha256` 中填写已保存的 64 位小写十六进制摘要。通过 `spec.spool` 设置每个恢复 Pod 的暂存容量。

控制器验证清单并记录 `status.verifiedManifestSha256`。`valkey-tool restore` 初始化容器将各源分片写入主节点的空卷。启用 AOF 时，工具会生成以 RDB 为基础文件的 AOF 清单。未启用时则写入 `dump.rdb`。Operator 分配尚未归属的槽，并在目标实例上记录 `status.completedRestoreUid`。新增分片可通过在线迁移分担槽位。

```sh
kubectl apply -f restore.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded vkr/prod-cluster-restore-01 --timeout=1h
kubectl wait --for=condition=Ready vkc/prod-cluster-restored --timeout=1h
```

清单或分片对象缺失时，`ValkeyRestore` 会失败，原因为 `RestoreObjectNotFound`。请对照备份前缀和清单，检查 `status.conditions` 中的对象键。管理器在锁定目标前检查清单。[恢复工具](reference.md#valkey-tool) 遇到缺失对象时返回退出码 8。

S3 GET 请求遇到临时故障时最多尝试三次。管理器重试后仍无法读取清单时报告 `ManifestReadFailed`。恢复初始化容器重启三次后仍报告存储错误或超时，控制器会将恢复标记为失败，原因为 `RestoreInitRetriesExhausted`。恢复失败后，控制器会释放恢复锁。提交新的恢复请求前，请检查 Pod 初始化容器的状态和上次运行日志、S3 连接及存储。

为恢复后的实例创建新的 `ValkeyUser` 资源。切换客户端前先核对应用数据。

## 创建 CSI 卷快照

安装快照 CRD 和控制器，使用支持快照的 CSI 驱动。将下例中的快照类名称换成匹配的 `VolumeSnapshotClass`。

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

Operator 为每个选中的 PVC 创建 `snapshot.storage.k8s.io/v1` 的 `VolumeSnapshot`，等待所有快照报告 `status.readyToUse: true`。快照无法恢复未持久化到卷的数据。请按 CSI 驱动的流程恢复卷。`ValkeyRestore` 需要 RDB 清单。

RDB 清单必须含 `sourceTopology` 和 `expectedShardCount`。Cluster 必须恰好覆盖全部 16384 个槽，Sentinel 只接受单片。旧清单无法用于恢复。捕获阶段才使用 `spool.maxBytes`，临时 PVC 可指定 `spool.accessMode`。备份 Job 的期限为一小时。恢复使用初始化容器，若超时时目标已有 Pod 或卷，需人工核查，屏障继续保留。VolumeSnapshot 不支持 ValkeyRestore。
