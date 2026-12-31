# Command reference

## Manager

Run `/manager --help` or `/manager -h` in the manager image. Value options accept `--flag value` or `--flag=value`. A bare boolean flag means `true`. Use `=false` to switch it off. Invalid options exit with code 2.

The Helm chart sets the manager’s memory request to `64Mi` and limit to `256Mi`. Override them with `manager.resources.requests.memory` and `manager.resources.limits.memory`. Size each replica for peak usage during reconciliation. These settings apply only to the manager container.

The table lists binary defaults. The [default deployment](getting-started.md) enables leader election, binds metrics to `:8443` and mounts webhook certificates at `/tmp/k8s-webhook-server/serving-certs`.

| Option | Default | Effect |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | Disable metrics at `0` or bind to an address |
| `--metrics-secure` | `true` | Use HTTPS with authentication and authorization |
| `--enable-http2` | `false` | Enable HTTP/2 for metrics and webhooks |
| `--metrics-cert-path` | Unset | Metrics certificate directory |
| `--metrics-cert-name` | `tls.crt` | Metrics certificate file |
| `--metrics-cert-key` | `tls.key` | Metrics key file |
| `--health-probe-bind-address` | `:8081` | Listen for liveness and readiness probes |
| `--leader-elect` | `false` | Elect a leader with Lease `valkey-cube.valkey-cube.io` |
| `--leader-election-namespace` | Unset | Select the Lease namespace |
| `--webhook-port` | `9443` | Listen on ports 1 to 65535 or disable with `-1` |
| `--webhook-cert-path` | Unset | Webhook certificate directory |
| `--webhook-cert-name` | `tls.crt` | Webhook certificate file |
| `--webhook-cert-key` | `tls.key` | Webhook key file |
| `--webhook-client-ca-name` | Unset | Verify clients with this CA file in the certificate directory |
| `--webhook-drain-delay` | `0` | Keep serving during shutdown, for example `500ms`, `5s`, `1m` or `00:00:05` |
| `--cluster-domain` | `cluster.local` | Cluster DNS suffix for SANs, probes and execution |
| `--valkey-tool-image` | `VALKEY_TOOL_IMAGE` or `ghcr.io/eimsound/valkey-tool:0.1.0-preview.9` | Select the backup and restore image |
| `--backup-job-ttl-seconds` | Unset | Set a nonnegative lifetime for finished backup Jobs |

## valkey-tool

Run `valkey-tool --help` for usage or `valkey-tool --version` for the contract version. Each subcommand requires `--contract-version 1`. Pass each flag and its value as separate arguments. The tool rejects repeated and unknown flags. Brackets mark optional arguments.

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

Use a positive byte limit. The tool defaults to Valkey `9.2.0` and names the object `<shard-id>.rdb`. The default timeouts are 30 seconds of inactivity and 3600 seconds in total. The TLS server name defaults to the endpoint host. Pass nonoverlapping slot numbers or ranges within 0 to 16383, such as `0-99,120,200-299`. To prepare an upload, write each RDB beside the shared manifest under its object name.

### upload

```text
valkey-tool upload --contract-version 1 --manifest-path path
  --s3-bucket bucket --s3-prefix prefix
  [--part-size bytes] [--max-concurrency count] [--result-path path]
```

The default part size is 16 MiB and the minimum is 5 MiB. Concurrency defaults to 4 and accepts 1 to 64. `--result-path` selects a file for the upload summary.

### restore

```text
valkey-tool restore --contract-version 1 --shard-id id --rdb-path spool
  --data-dir directory --appendonly true|false
  --s3-bucket bucket --s3-prefix prefix
  [--expected-manifest-sha256 hash]
```

Use a regular spool file outside the data directory. The hash contains 64 hexadecimal digits. Check the image tag or digest separately from the contract version. The restore command still uses contract version 1.

| Exit code | Meaning | Restore action |
| --- | --- | --- |
| 5 | `Storage` | Check S3 and local storage. |
| 6 | `RestoreConflict` | Verify the volume identity and existing data before retrying. |
| 7 | `Timeout` | Check S3 connectivity and latency. |
| 8 | `RestoreObjectNotFound` | Check the missing manifest or shard key. The restore fails immediately. |

See [restore retry limits](backup-and-restore.md) for storage errors and timeouts.

### S3 options for upload and restore

```text
[--s3-endpoint uri] [--s3-region region] [--s3-force-path-style true|false]
[--s3-credentials-file file-or-directory]
```

Provide a nonempty prefix for the backup directory. The default region is `us-east-1` and path style defaults to `false`. Omit `--s3-endpoint` or supply an absolute HTTP or HTTPS URL with a host and no whitespace, user information, query or fragment.

For `--s3-credentials-file`, use a UTF-8 `key=value` file or a directory of UTF-8 files named for the [S3 Secret keys](backup-and-restore.md). Include `accessKeyId` and `secretAccessKey`. The only optional file is `sessionToken`. The file format also accepts `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optional `AWS_SESSION_TOKEN` as aliases. Unknown or duplicate keys, including duplicate aliases, are rejected. Without a path, set those AWS environment variables.

## Build from source

Install the .NET 11 SDK, Make and Docker. The build uses `Cubebuilder.KubeMachinery`, `Cubebuilder.ControllerRuntime` and `Cubebuilder.ControllerTools.Cli` at version `0.1.0-preview.1` directly from NuGet.org. You can build without a local NuGet feed. Run these commands at the repository root. To push your own build, replace `ghcr.io/eimsound` in both image names with a registry and namespace you can push to.

```sh
make build
make test
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.9
export TOOL_IMG=ghcr.io/eimsound/valkey-tool:0.1.0-preview.9
make docker-build-all
docker push "$IMG"
docker push "$TOOL_IMG"
```

`make build` regenerates manifests and code before building `ValkeyCube.slnx`. For local Native AOT binaries, install the native compiler and linker for your platform and run `make publish-all`. The manager output goes to `bin/publish` and the tool output to `bin/publish-tool`. Follow the [deployment steps](getting-started.md) with the image tags above.
