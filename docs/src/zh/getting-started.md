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

从 preview.5 起，Helm Chart、`install.yaml` 和 Kustomize 清单为每个管理器请求 `64Mi` 内存，默认上限为 `256Mi`。preview.4 的上限为 `128Mi`。在一次 k3s 测试中，管理器内存峰值达到 127.52 MiB，距当时的上限仅剩 0.48 MiB。

### 从 preview.4 升级

preview.5 沿用 preview.4 的 CRD 结构。如果单独管理的 CRD 版本更早，请先更新到当前版本，以便 Kubernetes 保存 `status.topologyRetries`。升级前请检查现有的[拓扑配置](topologies.md)以及 [S3 目标和凭据](backup-and-restore.md)。

1. 保留现有 Webhook 配置。使用 Helm 时，先沿用已安装的 Chart 版本，更新管理器镜像、`VALKEY_TOOL_IMAGE` 和内存上限。使用清单时，先更新管理器 Deployment。切换到新版默认配置时，移除原来显式设置的 `128Mi` 上限。
2. 等待滚动更新结束，确认所有管理器副本都能提供 Webhook 服务。旧副本缺少 `ValkeyBackup`、`ValkeyScheduledBackup` 和 `ValkeyRestore` 的新路由。由于配置了 `failurePolicy: Fail`，发往缺失路由的创建和更新请求会被拒绝。
3. 升级到 preview.5 Chart 并启用 `webhook.enabled=true` 和 `certManager.enabled=true`，或应用新版完整的 `install.yaml` 或默认 Kustomize 叠加层。此步骤会更新 `ValidatingWebhookConfiguration`。仅更换镜像会保留旧的准入规则。

### 使用 Helm 安装

从 GHCR 安装 OCI 格式的 Helm Chart。默认配置需要 cert-manager 为 Webhook 签发证书。

```sh
helm install valkey-cube oci://ghcr.io/eimsound/charts/valkey-cube \
  --version 0.1.0-preview.5 -n valkey-cube-system --create-namespace
```

如需使用自己的镜像，可以在 values 文件中设置 `manager.image.repository`、`manager.image.tag` 和 `manager.env`，通过 `-f` 指定该文件，也可以在 `helm install` 命令末尾追加以下参数。Helm 会替换整个 `manager.env` 列表，请保留备份和恢复所需的 `VALKEY_TOOL_IMAGE`，并列出其他需要的环境变量。

```sh
--set-string 'manager.image.repository=registry.example.com/team/valkey-cube,manager.image.tag=0.1.0-preview.5' \
--set-string 'manager.env[0].name=VALKEY_TOOL_IMAGE,manager.env[0].value=registry.example.com/team/valkey-tool:0.1.0-preview.5'
```

### 应用单文件清单

直接应用 [GitHub Release v0.1.0-preview.5](https://github.com/eimsound/valkey-cube/releases/tag/v0.1.0-preview.5) 中的 `install.yaml`。该版本还提供 Helm Chart 压缩包 `valkey-cube-0.1.0-preview.5.tgz` 和这两个文件的 SHA-256 校验和。

```sh
kubectl apply -f https://github.com/eimsound/valkey-cube/releases/download/v0.1.0-preview.5/install.yaml
```

### 使用 Kustomize 部署仓库中的清单

安装 Kustomize，在仓库根目录运行以下命令。如果将管理器镜像同步到其他仓库或[自行构建并推送镜像](reference.md)，请将 `IMG` 设为完整的镜像地址。Kustomize 会把这个地址写入 `config/manager/kustomization.yaml`。

```sh
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.5
(cd config/manager && kustomize edit set image controller="$IMG")
kustomize build config/default | kubectl apply -f -
```

安装 .NET 11 SDK 和 GNU Make 后，也可以用 `make deploy IMG="$IMG"` 代替上面的两条 Kustomize 命令，重新生成清单并应用完整配置。`make install` 仅安装 CRD。

### 覆盖工具镜像（可选）

备份和恢复默认使用 `ghcr.io/eimsound/valkey-tool:0.1.0-preview.5`。使用 Helm 安装时，请通过上面的 Chart 配置覆盖工具镜像。使用单文件清单或 Kustomize 时，只有在覆盖 `VALKEY_TOOL_IMAGE` 或自行构建并推送两个镜像时才需要设置 `TOOL_IMG`。请将示例中的镜像地址替换为实际地址。

```sh
export TOOL_IMG=registry.example.com/team/valkey-tool:0.1.0-preview.5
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
