# TLS 与访问控制

## 选择证书来源

两种拓扑默认都启用 `spec.tls.enabled: true` 和 `requireClientAuth: true`。证书须支持服务端和客户端认证。Valkey 接受连接和发起复制连接时使用同一张证书。启用双向 TLS 后，应用除 Valkey 账号和密码外，还须提供受信任的客户端证书和私钥。

通过 cert-manager 签发证书时，请引用已有的签发者。`kind` 默认为 `Issuer`，`group` 默认为 `cert-manager.io`。下例使用集群级签发者。

```yaml
spec:
  tls:
    enabled: true
    requireClientAuth: true
    issuerRef:
      name: valkey-ca
      kind: ClusterIssuer
      group: cert-manager.io
    autoReloadIntervalSeconds: 60
```

对于名为 `cache` 的 Cluster，Operator 申请的 Certificate 名为 `cache-vkc-cert`，证书 Secret 名为 `cache-vkc-tls`。Sentinel 对应的名称为 `cache-vks-cert` 和 `cache-vks-tls`。同时指定 `issuerRef` 和 `secretName` 时，cert-manager 将证书写入指定的 Secret。请确认签发者提供 `ca.crt`。

使用现有 Secret 时，省略 `issuerRef`，设置 `spec.tls.secretName`。Secret 必须位于目标命名空间，包含 `ca.crt`、`tls.crt` 和 `tls.key`。将 `requireClientAuth` 设为 `false` 后，客户端无须提供证书。将 `enabled` 设为 `false` 会关闭传输加密。

## 核对证书的主题备用名称

Operator 使用 Pod 的完整域名验证证书。以命名空间 `db`、实例名 `cache` 和集群域名 `cluster.local` 为例，在证书中加入下表的通配符域名，或逐个列出对应的 Pod 域名。

| 成员 | DNS 主题备用名称 |
| --- | --- |
| Cluster 数据 Pod | `*.cache-vkc-peers.db.svc.cluster.local` |
| Sentinel 数据 Pod | `*.cache-vks-peers.db.svc.cluster.local` |
| Sentinel 投票节点 | `*.cache-vks-sent-hl.db.svc.cluster.local` |

再加入客户端使用的 [Service 名称](topologies.md)。除指标服务外，自动签发的证书为每个 Service 列出短名称、`<service>.db.svc` 和 `<service>.db.svc.cluster.local`。例如，使用短名称连接 Cluster 时要包含 `cache-vkc-client`。证书还包含本地连接使用的 IP 地址 `127.0.0.1`。Pod 的通配符域名不能匹配 Service 自身的域名。

自备证书须为**每个**非无头 [Service](topologies.md) 覆盖至少一个 DNS 别名。以 `cache` 为例，Cluster 需要 `cache-vkc-client` 和 `cache-vkc-read`，Sentinel 需要 `cache-vks-primary`、`cache-vks-read` 和 `cache-vks-sentinel`。每个名称可采用 `<service>`、`<service>.db`、`<service>.db.svc` 或 `<service>.db.svc.cluster.local` 形式。请替换为实际命名空间和集群域名，并覆盖客户端实际使用的所有别名。通用名称（CN）不能替代 DNS SAN。

管理器分别检查 Secret 和 Pod 的实时握手结果。即使所有 Pod 都已加载叶证书，也要检查 `Degraded` 条件和 Warning 事件。出现 `TlsServiceSanMismatch` 时，补齐缺失的 Service 域名并重新签发证书。出现 `InvalidTlsCa` 时，检查 `ca.crt` 中的根证书，并将中间证书附在 `tls.crt` 的叶证书之后。核对证书有效期，即使设置了 `requireClientAuth: false`，也要确保 `tls.key` 与叶证书匹配。无效的 Secret 会阻止实例就绪，也不会启动重载计时。

## 验证证书更新

`autoReloadIntervalSeconds` 设置 `tls-auto-reload-interval`，默认 60 秒。探测时，Operator 禁用 TLS 会话恢复，与数据 Pod 和投票节点分别进行完整握手。Operator 将叶证书的序列号和 SHA-256 指纹与 Secret 比对。如果 Valkey 报告服务端证书序列号，该值也须匹配。

证书不匹配时，成员处于 `PendingReload` 状态。超过重载间隔后仍不匹配，Operator 会将该 Pod 列为滚动重启候选。间隔为 0 时不等待。

## 配置应用权限

在目标命名空间中创建[密码 Secret](getting-started.md)。Operator 按 UTF-8 读取指定键的完整内容，保留末尾换行符。`spec.username` 和 `spec.targetRef` 创建后不可修改。

```yaml
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyUser
metadata:
  name: app-reader
spec:
  targetRef: {kind: ValkeyCluster, name: prod-cluster}
  username: app-reader
  enabled: true
  passwordSecretRef: {name: app-reader-credentials, key: password}
  aclRules: ["+@read", "~app:*"]
  disconnectOnRevoke: true
```

用户名长度为 1 至 64 个字符，只允许 ASCII 字母、数字、点、下划线和连字符。Operator 保留了 `valkey-cube-` 前缀及 `default`、`operator`、`admin`、`replication`、`repl`、`sentinel`、`sentinel-user`、`sentinel-peer`、`exporter`、`backup`、`restore`、`recovery`、`probe` 这些名称，不区分大小写。

同一实例上出现重名用户时，控制器采用最早创建的有效资源。创建时间相同时按资源名称排序。

`aclRules` 包含 1 至 64 条规则，每项只能有一个标记，不能包含空白、控制字符、引号、圆括号或反斜杠。Webhook 会拒绝内联密码、密码哈希、未限定子命令的 `+client` 以及 `+@all`、`+@admin`、`+@dangerous`、`+config`、`+cluster` 等授权。Operator 先写入 `resetkeys resetchannels -@all`，再添加用户规则，最后写入 `-@admin -@dangerous`。

应用 ACL 适用于数据 Pod，包括只读副本。Sentinel 投票节点使用独立凭据。更改 Secret 或规则后，检查 `status.appliedRevision`、`status.appliedMembers` 和 `status.failedMembers`。修订标识取决于 Secret 的资源版本，即使密码未变，标识也可能改变。

### 验证权限撤销

`enabled` 和 `disconnectOnRevoke` 均默认为 `true`。Kubernetes 将 Secret 更新投射到 Pod 期间，若同时禁用和删除多个用户，Operator 每轮只在每个受影响的成员上执行一次 `ACL LOAD` 来加载同一份文件。若同一批进程仍上报旧 ACL，管理器依次等待 2、4、8、10、20 秒后重试，之后每次最多等待 20 秒。

除非设置了 `disconnectOnRevoke: false`，Operator 会为每个被撤销权限的用户单独执行 `CLIENT KILL USER`。等待期间若又有用户被删除，Operator 仍可断开该用户的连接，无需重新加载文件，也不会推迟下次重试。若 ACL 已符合预期，Operator 可以单独重试失败的断连操作。

请查看以下 `ValkeyUser` 事件中的成员名和确认时间。

| 事件 | 确认内容 |
| --- | --- |
| `AclSessionsKilled` | Valkey 返回的断连数大于零。旧 ACL 仍生效时，客户端可能重新连接。 |
| `AclSessionsAbsent` | 删除用户时，`CLIENT KILL USER` 报告用户不存在。Operator 在同一连接上通过 `ACL GETUSER` 和 `CLIENT LIST` 确认账号和会话均已不存在。 |
| `AclAuthenticationDenied` | 实际 ACL 显示账号已禁用或移除。Operator 据此判断新登录会被拒绝，未使用应用账号尝试登录。 |

### 审计用户禁用和删除

按 `ValkeyUser` UID、`userVersion` 和数据成员 `member` 核对 `AclAuthenticationDenied` 事件。每个通过验证的成员各有一条。设置 `disconnectOnRevoke: false` 后仍会记录事件，但已有会话可能继续使用。各成员生效时间可能不同，单条事件只反映该成员在确认时的状态，无法证明其他成员也已拒绝登录或此后 ACL 未发生变化。

- `userVersion` 是控制器首次观测到本代禁用配置或删除请求时的资源版本。写入状态不会改变这个标识。删除已禁用的用户时，即使资源代次未变，也会单独记录。
- `aclSecretVersion` 标识与实际 ACL 核对过的内部 ACL Secret 版本。`confirmedAt` 是观测该成员的时间。权限可能更早就已撤销，事件也可能稍后才送达。

**预留 Secret 投射和重新加载的时间。** 一次测试将最后一个 Pod 的 Secret 投射推迟到约 86.7 秒。文件更新后，旧凭据仍可登录，直到下一次重新加载。实际延迟因环境而异。成员仍在使用旧 ACL 或不可达时，验证和删除都可能推迟。

请通过 `ValkeyUser` 修改 ACL。直接执行 `ACL SETUSER` 或 `ACL DELUSER` 只会修改内存中的规则，可能导致各成员的权限不一致。`ACL LOAD` 或进程重启可能覆盖这些改动，甚至从旧文件恢复已撤销的权限。若须立即阻止访问，请先隔离相关客户端，再逐个确认权限已撤销。

控制器先将每次确认写入 [`status.pendingDenials`](operations.md)，再通过核心 API 创建有固定名称的 Event。管理器重启或创建响应丢失后，重试仍使用原名称。若事件已存在，即视为送达。`status.deniedMembers` 记录当前 `status.denialVersion` 下已送达事件的成员，`status.denialOnDelete` 区分删除和禁用。断连相关事件仍由常规事件记录器发送，可能被合并。

## 轮换 Operator 密码

每次轮换都在拓扑资源上指定新的请求标识。标识只用于区分请求，不要在其中填写密码。

```sh
kubectl annotate vkc prod-cluster valkey-cube.io/rotate-operator-credentials=rotation-001 --overwrite
kubectl describe vkc prod-cluster
```

控制器等待其他操作结束后开始轮换。请按顺序查看拓扑资源上的事件。

| 事件 | 控制器已确认的状态 |
| --- | --- |
| `OperatorCredentialRotationStarted` | 内部 ACL Secret 中同时保留新旧密码。 |
| `OperatorCredentialRetirementPending` | 所有目标成员均已接受新密码，控制器已从 Secret 移除旧密码。 |
| `OperatorCredentialRotationCompleted` | 控制器已在每个成员上用新密码认证成功，且确认 ACL 只保留新密码。已有会话可能仍未断开。 |

控制器更新 Secret 时一并保存待发送事件的 ID。即使管理器重启，控制器也会按顺序重试。若创建事件的响应丢失，重试时仍使用原事件名称。事件可能在 ACL 更新后才送达。

若 API 阻止创建事件，本次 ACL 更新仍可完成，拓扑也可能已处于 `Ready` 状态。**控制器确认轮换完成事件已送达后，才会开始下一次轮换。** 请在管理器日志中查找 `Failed to deliver`，确认管理器可在拓扑所在的命名空间通过核心 API 创建 Event。保留内部 Secret 上的注解。等到 `OperatorCredentialRotationCompleted` 事件出现并确认 `Ready` 后，再请求下一次轮换。
