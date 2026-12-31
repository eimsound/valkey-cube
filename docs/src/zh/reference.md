# 命令行参考

## 管理器

在管理器镜像内运行 `/manager --help` 或 `/manager -h`。带值参数支持 `--flag value` 和 `--flag=value` 两种写法。单独写布尔开关表示 `true`，关闭时使用 `=false`。参数无效时退出码为 2。

Helm Chart 默认为管理器请求 `64Mi` 内存，上限为 `256Mi`。可根据每个副本在协调期间的内存峰值调整 `manager.resources.requests.memory` 和 `manager.resources.limits.memory`。这两项仅作用于管理器容器。

下表列出程序默认值。[默认部署](getting-started.md)会启用选主，将指标接口绑定到 `:8443`，并把 Webhook 证书挂载到 `/tmp/k8s-webhook-server/serving-certs`。

| 参数 | 默认值 | 用途 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | 指定指标监听地址，`0` 表示关闭 |
| `--metrics-secure` | `true` | 启用 HTTPS、身份验证和鉴权 |
| `--enable-http2` | `false` | 为指标和 Webhook 启用 HTTP/2 |
| `--metrics-cert-path` | 未设置 | 指标服务证书目录 |
| `--metrics-cert-name` | `tls.crt` | 指标服务证书文件 |
| `--metrics-cert-key` | `tls.key` | 指标服务私钥文件 |
| `--health-probe-bind-address` | `:8081` | 存活和就绪探针监听地址 |
| `--leader-elect` | `false` | 使用 Lease `valkey-cube.valkey-cube.io` 选主 |
| `--leader-election-namespace` | 未设置 | Lease 所在命名空间 |
| `--webhook-port` | `9443` | 监听端口为 1 至 65535，`-1` 表示关闭 |
| `--webhook-cert-path` | 未设置 | Webhook 证书目录 |
| `--webhook-cert-name` | `tls.crt` | Webhook 证书文件 |
| `--webhook-cert-key` | `tls.key` | Webhook 私钥文件 |
| `--webhook-client-ca-name` | 未设置 | 使用证书目录中的 CA 文件验证客户端 |
| `--webhook-drain-delay` | `0` | 关闭时继续提供服务的时长，例如 `500ms`、`5s`、`1m` 或 `00:00:05` |
| `--cluster-domain` | `cluster.local` | 集群 DNS 后缀，用于证书 SAN、探测与执行 |
| `--valkey-tool-image` | `VALKEY_TOOL_IMAGE` 或 `ghcr.io/eimsound/valkey-tool:0.1.0-preview.9` | 指定备份和恢复镜像 |
| `--backup-job-ttl-seconds` | 未设置 | 已结束备份 Job 的保留秒数，须为非负整数 |

## valkey-tool

运行 `valkey-tool --help` 查看用法，运行 `valkey-tool --version` 查看协议版本。每个子命令都必须带 `--contract-version 1`。参数名和值须分开传递，重复或未知的参数会报错。方括号表示可选参数。

### capture

```text
valkey-tool capture --contract-version 1
  --endpoint host:port --max-bytes bytes --shard-id id --rdb-path path
  [--username name --password-file path]
  [--tls-ca bundle [--tls-cert cert --tls-key key] [--tls-server-name name]]
  [--valkey-version version] [--idle-timeout-seconds seconds]
  [--total-timeout-seconds seconds] [--slots ranges] [--object-key filename]
  [--manifest-path path --backup-uid uid --target-uid uid]
```

字节上限必须为正数。默认 Valkey 版本为 `9.2.0`，空闲超时 30 秒，总超时 3600 秒，对象名为 `<shard-id>.rdb`。TLS 服务端名称默认为连接地址中的主机名。槽编号或区间须在 0 至 16383 内且不能重叠，例如 `0-99,120,200-299`。若要上传，请按对象名将每个 RDB 文件写入共享清单所在目录。

### upload

```text
valkey-tool upload --contract-version 1 --manifest-path path
  --s3-bucket bucket --s3-prefix prefix
  [--part-size bytes] [--max-concurrency count] [--result-path path]
```

默认分段大小为 16 MiB，最小为 5 MiB。并发数默认为 4，取值为 1 至 64。`--result-path` 指定上传摘要的文件路径。

### restore

```text
valkey-tool restore --contract-version 1 --shard-id id --rdb-path spool
  --data-dir directory --appendonly true|false
  --s3-bucket bucket --s3-prefix prefix
  [--expected-manifest-sha256 hash]
```

暂存文件须为数据目录外的普通文件。摘要为 64 位十六进制数。恢复命令仍使用协议版本 1，请单独核对镜像标签或摘要。

| 退出码 | 含义 | 处理方法 |
| --- | --- | --- |
| 5 | `Storage` | 检查 S3 和本地存储。 |
| 6 | `RestoreConflict` | 重试前核对卷身份和现有数据。 |
| 7 | `Timeout` | 检查 S3 连接和延迟。 |
| 8 | `RestoreObjectNotFound` | 核对缺失的清单或分片对象键。恢复立即失败。 |

存储错误和超时的重试次数见[备份与恢复](backup-and-restore.md)。

### 上传与恢复共用的 S3 参数

```text
[--s3-endpoint uri] [--s3-region region] [--s3-force-path-style true|false]
[--s3-credentials-file file-or-directory]
```

备份目录前缀不能为空。区域默认为 `us-east-1`，路径式访问默认为 `false`。可省略 `--s3-endpoint`，或指定包含主机名或 IP 的完整 HTTP 或 HTTPS URL。地址不能含有空白字符、用户信息、查询参数或片段。

`--s3-credentials-file` 可指向 UTF-8 编码的 `key=value` 文件或目录。目录中只允许存放以 [S3 Secret 键](backup-and-restore.md)命名的 UTF-8 文件，包括必填的 `accessKeyId` 和 `secretAccessKey` 及可选的 `sessionToken`。`key=value` 文件还接受别名 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和可选的 `AWS_SESSION_TOKEN`。工具会拒绝未知键和重复键，包括用别名重复指定同一项的情况。未提供路径时，请设置上述 AWS 环境变量。

## 从源码构建

安装 .NET 11 SDK、Make 和 Docker。构建时直接从 NuGet.org 获取 `Cubebuilder.KubeMachinery`、`Cubebuilder.ControllerRuntime` 和 `Cubebuilder.ControllerTools.Cli`，版本均为 `0.1.0-preview.1`，无须配置本地 NuGet 源。在仓库根目录运行下列命令。要推送自行构建的镜像，请先将两个镜像名称中的 `ghcr.io/eimsound` 替换为你有推送权限的镜像仓库地址和命名空间。

```sh
make build
make test
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.9
export TOOL_IMG=ghcr.io/eimsound/valkey-tool:0.1.0-preview.9
make docker-build-all
docker push "$IMG"
docker push "$TOOL_IMG"
```

`make build` 先重新生成清单和代码，再构建 `ValkeyCube.slnx`。需要本地 Native AOT 二进制文件时，安装当前平台的原生编译器和链接器，运行 `make publish-all`。管理器输出到 `bin/publish`，工具输出到 `bin/publish-tool`。用上面的镜像标签[部署 Operator](getting-started.md)。
