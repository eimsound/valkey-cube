# 部署 valkey-cube 并读取键值

## 准备 Kubernetes 环境

以下示例在当前命名空间中创建拓扑、Secret 和用户。

- 安装 `kubectl`。Kubernetes 账号须有权安装自定义资源定义、集群角色和验证 Webhook。安装 Operator 前先安装 cert-manager。即使自行提供 Valkey 证书，Webhook 仍需 cert-manager 签发证书。
- 默认 StorageClass 的 CSI 驱动须支持 `ReadWriteOncePod`。每个拓扑示例都会申请 6 个 `10Gi` 的卷。请检查各可用区的剩余容量。
- 放行数据 Pod 之间的 TCP 6379 端口和 Cluster 总线的 16379 端口。Sentinel 投票节点使用 26379 端口。管理器须能连接数据 Pod 和投票节点，Cluster 客户端还须能访问槽重定向返回的地址。

```sh
kubectl get storageclass
kubectl get nodes -L topology.kubernetes.io/zone
```

## 安装 Operator 和 CRD

任选一种方式安装 6 个 CRD、访问权限、管理器 Deployment 和准入 Webhook。

在 preview.9 中，Helm Chart、`install.yaml` 和 Kustomize 清单为每个管理器请求 `64Mi` 内存，默认上限为 `256Mi`。preview.4 的上限为 `128Mi`。

### 从 preview.8 升级

1. 暂停定时备份，等待 Job、恢复、迁槽和其他操作结束。暂停写入自定义资源，保存 Helm 值与清单，记录 PVC UID 并备份原卷。核对卷归属前禁止删除拓扑。
2. 从清单删除旧字段，明确选择 Cluster 的 `readersPerShard`。旧总数不会自动换算。停止所有 preview.8 管理器副本，避免旧控制器读取新结构。
3. 应用 `config/crd/bases` 中全部六个 preview.9 CRD，等待 Established。核对 Cluster 已无 scale 接口、Sentinel 仍保留该接口。先更新 RBAC，授予 `valkeyclusters/status` 的 update 权限，确保可列出 EndpointSlice、修补和删除 PVC、创建 Event。
4. 用复核后的值将 Chart 升至 `0.1.0-preview.9`，恢复管理器副本数。检查镜像摘要覆盖、`--valkey-tool-image` 和 `VALKEY_TOOL_IMAGE`，两个镜像都要使用 preview.9。等待 Deployment 和 Webhook 端点就绪。Webhook 路径未变。
5. 应用修订后的资源。检查在用与退役 PVC 均已解除拓扑 ownerReference，核对服务端点以及符合条件的 Cluster 的 `status.coldBaseline`。先生成带新版清单的备份，再恢复调度。禁止单独回滚管理器。

### 从 preview.7 升级

使用 Helm、`install.yaml` 或 Kustomize 时，均按以下顺序升级。若单独管理 CRD 或 RBAC，请在更新 Deployment 前完成这两项变更。Webhook 规则和备份恢复工具协议保持不变。从更早版本升级时，请先阅读下方的额外步骤。

1. 先应用 preview.8 的 `ValkeyUser` CRD。确认 API 中已有 `status.denialVersion`、`status.denialOnDelete`、`status.deniedMembers` 和 `status.pendingDenials` 字段。旧版结构可能导致待写入的审计记录丢失。
2. 更新管理器的角色，授予对 `endpointslices.discovery.k8s.io` 的 `list` 权限，并确认管理器在各受管命名空间均有核心 API 资源 `events` 的 `create` 权限。仅更新镜像会漏掉 CRD 和角色变更。
3. 将管理器升级到 preview.8，等待所有副本完成滚动更新。检查优先于 Helm 镜像标签的 `manager.image.digest`。单独确认 `valkey-tool` 镜像也使用 preview.8。先检查 `--valkey-tool-image`，再检查 `VALKEY_TOOL_IMAGE`（Helm 的 `manager.env`）。已有的 Job 和 Pod 继续使用原镜像。
4. 检查各拓扑的 `Ready`、`Degraded` 和 [`ReadServiceAvailable`](scaling.md#service) 条件。确认[积压的拒绝登录事件](operations.md)已写入，并在事件过期前由审计系统收集。

### 从 preview.6 升级

还需检查复制链路，确认 Sentinel 达到法定票数。若 API 阻止写入 [Operator 密码轮换事件](security.md#operator)，本次 ACL 更新仍可完成，但下一次轮换须等事件写入成功后才能开始。若 Sentinel 需要全部投票节点才能达到法定票数，`SentinelCleanupDeferred` 可能与 `Ready=True` 同时出现。

### 从 preview.5 升级

执行上述升级步骤前，请先检查 preview.6 引入的变更。

- 检查 [TLS Secret](security.md) 的证书链、私钥与证书是否匹配，以及证书是否覆盖 Pod 域名和每个客户端 Service 的至少一个 DNS 别名。即使所有 Pod 都已加载证书，实例也可能无法就绪。
- 确认 Sentinel 达到法定票数，核对主节点和复制链路。记录成员的卷代次和 PVC UID。核查是否仍有 `valkey-cube.io/replace-member-volume` 换卷请求，检查 `spec.storage.retentionPolicy.whenReplaced`，保留已验证的备份。若有[多个主节点](operations.md)，先处理冲突。
- 检查[备份计划和恢复源](backup-and-restore.md)，确认 IANA 时区名称正确，清单和所有分片对象均可读取。将定时备份的 `spec.suspend` 设为 `true`，暂停提交新请求，等待正在执行的备份和恢复结束。

早于 preview.6 的管理器无法识别恢复退出码 8。分步升级时，在所有管理器副本升级完成前保留原工具镜像。若同时更新两个镜像，请继续暂停任务，直到滚动更新完成。确认拓扑就绪后恢复定时备份，检查下一个备份 Job 或恢复 Pod 使用的工具镜像和运行状态。

### 从 preview.4 或更早版本升级

若单独管理的 CRD 早于 preview.4，请先更新 CRD，以便 Kubernetes 保存 `status.topologyRetries`。检查[拓扑配置](topologies.md)以及 [S3 目标和凭据](backup-and-restore.md)，移除原来显式设置的 `128Mi` 内存上限。

按上述顺序升级管理器时，保留现有 Webhook 规则。使用 Helm 时，先沿用已安装的 Chart 更新 Deployment。等所有副本都能处理备份、定时备份和恢复请求后，再升级到 preview.8 Chart 并启用 `webhook.enabled=true` 和 `certManager.enabled=true`，或应用新版完整的 `install.yaml` 或默认 Kustomize 叠加层。过早启用新规则可能导致创建和更新请求被拒绝。仅更换镜像会保留旧的准入规则。

### 使用 Helm 安装

从 GHCR 安装 OCI 格式的 Helm Chart。默认配置需要 cert-manager 为 Webhook 签发证书。

```sh
helm install valkey-cube oci://ghcr.io/eimsound/charts/valkey-cube \
  --version 0.1.0-preview.9 -n valkey-cube-system --create-namespace
```

如需使用自己的镜像，可以在 values 文件中设置 `manager.image.repository`、`manager.image.tag` 和 `manager.env`，通过 `-f` 指定该文件，也可以在 `helm install` 命令末尾追加以下参数。Helm 会替换整个 `manager.env` 列表，请保留备份和恢复所需的 `VALKEY_TOOL_IMAGE`，并列出其他需要的环境变量。

```sh
--set-string 'manager.image.repository=registry.example.com/team/valkey-cube,manager.image.tag=0.1.0-preview.9' \
--set-string 'manager.env[0].name=VALKEY_TOOL_IMAGE,manager.env[0].value=registry.example.com/team/valkey-tool:0.1.0-preview.9'
```

### 应用单文件清单

直接应用 [GitHub Release v0.1.0-preview.9](https://github.com/eimsound/valkey-cube/releases/tag/v0.1.0-preview.9) 中的 `install.yaml`。该版本还提供 Helm Chart 压缩包 `valkey-cube-0.1.0-preview.9.tgz` 和这两个文件的 SHA-256 校验和。

```sh
kubectl apply -f https://github.com/eimsound/valkey-cube/releases/download/v0.1.0-preview.9/install.yaml
```

### 使用 Kustomize 部署仓库中的清单

安装 Kustomize，在仓库根目录运行以下命令。如果将管理器镜像同步到其他仓库或[自行构建并推送镜像](reference.md)，请将 `IMG` 设为完整的镜像地址。Kustomize 会把这个地址写入 `config/manager/kustomization.yaml`。

```sh
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.9
(cd config/manager && kustomize edit set image controller="$IMG")
kustomize build config/default | kubectl apply -f -
```

安装 .NET 11 SDK 和 GNU Make 后，也可以用 `make deploy IMG="$IMG"` 代替上面的两条 Kustomize 命令，重新生成清单并应用完整配置。`make install` 仅安装 CRD。

### 覆盖工具镜像（可选）

备份和恢复默认使用 `ghcr.io/eimsound/valkey-tool:0.1.0-preview.9`。使用 Helm 安装时，请通过上面的 Chart 配置覆盖工具镜像。使用单文件清单或 Kustomize 时，只有在覆盖 `VALKEY_TOOL_IMAGE` 或自行构建并推送两个镜像时才需要设置 `TOOL_IMG`。请将示例中的镜像地址替换为实际地址。

```sh
export TOOL_IMG=registry.example.com/team/valkey-tool:0.1.0-preview.9
kubectl -n valkey-cube-system set env deployment/valkey-cube-controller-manager VALKEY_TOOL_IMAGE="$TOOL_IMG"
```

### 检查部署

安装后，等待管理器就绪并检查已注册的资源。

```sh
kubectl -n valkey-cube-system rollout status deployment/valkey-cube-controller-manager
kubectl api-resources --api-group=valkey.valkey-cube.io
```

## 创建一个拓扑

请在仓库根目录运行示例命令。两个示例都启用双向 TLS。请为所选实例准备 `ca.crt`、`tls.crt` 和 `tls.key`，并在创建 Secret 前核对[证书中的域名](security.md)。也可以把示例中的 `secretName` 换成 `issuerRef`，交由 cert-manager 签发证书，此时跳过创建 Secret 的命令。

### Cluster

在 `config/samples/valkey_v1alpha1_valkeycluster.yaml` 中，将 `az-a`、`az-b` 和 `az-c` 替换为实际的 3 个可用区标签值。示例创建 3 个分片，每个分片有 1 个核心副本。

若节点没有可用区标签，请先用[按主机分散 Pod 的示例](topologies.md)替换样例中整个 `spec.placement` 配置块。

```sh
kubectl create secret generic prod-cluster-tls --from-file=ca.crt --from-file=tls.crt --from-file=tls.key
kubectl apply -f config/samples/valkey_v1alpha1_valkeycluster.yaml
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m
kubectl get vkc prod-cluster -o jsonpath='{.status.readyShards}'
```

就绪分片数应为 `3`。Cluster 客户端的初始连接地址为 `prod-cluster-vkc-client:6379`。

### Sentinel

Sentinel 示例创建 1 个主节点、2 个核心副本和 3 个投票节点。`mymaster` 的法定票数为 2。

```sh
kubectl create secret generic prod-sentinel-tls --from-file=ca.crt --from-file=tls.crt --from-file=tls.key
kubectl apply -f config/samples/valkey_v1alpha1_valkeysentinel.yaml
kubectl wait --for=condition=Ready vks/prod-sentinel --timeout=10m
kubectl get vks prod-sentinel -o jsonpath='{.status.currentPrimary}'
```

核对输出中的当前主节点名称。数据连接使用 `prod-sentinel-vks-primary:6379`。[Sentinel 发现服务](topologies.md)监听 26379 端口。

## 授予只读权限

将非空的 UTF-8 密码保存到本地文件 `password`，末尾不要换行，也不要将文件纳入版本控制。用户示例默认指向 `ValkeyCluster/prod-cluster`。使用 Sentinel 时，先把示例中的 `spec.targetRef.kind` 改为 `ValkeySentinel`，把 `spec.targetRef.name` 改为 `prod-sentinel`。

```sh
kubectl create secret generic app-reader-credentials --from-file=password
kubectl apply -f config/samples/valkey_v1alpha1_valkeyuser.yaml
kubectl wait --for=condition=Ready vku/app-reader --timeout=5m
kubectl get vku app-reader -o jsonpath='{.status.appliedRevision}'
kubectl get pods -L valkey-cube.io/tier,valkey-cube.io/role
```

## 测试连接

在同一命名空间的客户端 Pod 内运行对应命令。将 CA 证书、受信任的客户端证书和私钥挂载到 `/certs`。按提示输入 `app-reader` 的密码。

连接 Cluster 时用 `-c` 跟随重定向。

```sh
valkey-cli -c -h prod-cluster-vkc-client -p 6379 --tls --cacert /certs/ca.crt --cert /certs/tls.crt --key /certs/tls.key --user app-reader --askpass GET app:check
```

连接 Sentinel 管理的数据节点时，使用主节点 Service。

```sh
valkey-cli -h prod-sentinel-vks-primary -p 6379 --tls --cacert /certs/ca.crt --cert /certs/tls.crt --key /certs/tls.key --user app-reader --askpass GET app:check
```

在交互式终端中，键不存在时返回 `(nil)`。示例允许用户对 `~app:*` 范围内的键执行 `+@read` 命令。等待超时时，运行 `kubectl describe vku app-reader` 并检查[拓扑状态](operations.md)。
