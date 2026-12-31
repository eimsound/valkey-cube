# TLS and access control

## Choose a certificate source

Both topologies set `spec.tls.enabled` and `spec.tls.requireClientAuth` to `true` by default. Use a certificate that supports server and client authentication. Valkey uses the same certificate for incoming connections and outgoing replication. With mutual TLS, applications need a trusted client certificate and key as well as their Valkey credentials.

For cert-manager, reference an existing issuer. `kind` defaults to `Issuer` and `group` to `cert-manager.io`. This example uses a cluster-wide issuer.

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

For a Cluster named `cache`, the operator requests Certificate `cache-vkc-cert` and Secret `cache-vkc-tls`. Sentinel uses `cache-vks-cert` and `cache-vks-tls`. If you supply both `issuerRef` and `secretName`, cert-manager writes to the named Secret. Check that your issuer supplies `ca.crt`.

To use an existing Secret, omit `issuerRef` and set `spec.tls.secretName`. Store `ca.crt`, `tls.crt` and `tls.key` in the target namespace. Setting `requireClientAuth: false` removes the client certificate requirement. Setting `enabled: false` disables transport encryption.

## Check subject alternative names

The operator verifies each Pod by its full DNS name. For `cache` in namespace `db` with domain `cluster.local`, include these wildcard names or the individual Pod names they cover.

| Members | DNS subject alternative name |
| --- | --- |
| Cluster data Pods | `*.cache-vkc-peers.db.svc.cluster.local` |
| Sentinel data Pods | `*.cache-vks-peers.db.svc.cluster.local` |
| Sentinel voters | `*.cache-vks-sent-hl.db.svc.cluster.local` |

Add the [Service names](topologies.md) that clients use. For each Service except metrics, the generated certificate includes the short name, `<service>.db.svc` and `<service>.db.svc.cluster.local`. For example, include `cache-vkc-client` for a short seed address. The generated certificate also includes IP address `127.0.0.1` for local connections. A wildcard for Pods does not cover the Service itself.

For a custom certificate, cover at least one DNS alias for **each** non-headless [Service](topologies.md). For `cache`, Cluster requires `cache-vkc-client` and `cache-vkc-read`. Sentinel requires `cache-vks-primary`, `cache-vks-read` and `cache-vks-sentinel`. Each can match as `<service>`, `<service>.db`, `<service>.db.svc` or `<service>.db.svc.cluster.local`. Substitute your namespace and cluster domain. Include every alias clients actually use. The common name cannot replace a DNS SAN.

The manager validates the Secret separately from live Pod handshakes. Check the `Degraded` condition and Warning events even when every Pod has loaded the leaf. For `TlsServiceSanMismatch`, reissue the certificate with the missing Service name. For `InvalidTlsCa`, check the roots in `ca.crt` and include intermediates after the leaf in `tls.crt`. Check certificate dates and verify that `tls.key` matches the leaf even with `requireClientAuth: false`. An invalid Secret blocks readiness and cannot start the reload timer.

## Verify certificate renewal

`autoReloadIntervalSeconds` sets `tls-auto-reload-interval`. The default is 60 seconds. The observer disables TLS session resumption and performs a full handshake on data Pods and voters. It compares the leaf serial number and SHA-256 fingerprint with the Secret. If Valkey reports a server serial, that must match too.

A mismatch leaves the member in `PendingReload`. If the mismatch lasts for the reload interval, the planner considers the Pod for a rolling restart. An interval of 0 removes this wait.

## Grant application permissions

Create the [password Secret](getting-started.md) in the target namespace. The operator reads the password as UTF-8 and preserves trailing newlines. `spec.username` and `spec.targetRef` are immutable.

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

Usernames contain 1 to 64 ASCII letters, digits, dots, underscores or hyphens. The operator reserves the `valkey-cube-` prefix and the names `default`, `operator`, `admin`, `replication`, `repl`, `sentinel`, `sentinel-user`, `sentinel-peer`, `exporter`, `backup`, `restore`, `recovery` and `probe` regardless of case. For duplicate usernames on one target, the oldest valid resource wins. The resource name breaks ties.

Supply 1 to 64 ACL tokens. Each token must exclude whitespace, control characters, quotes, parentheses and backslashes. The webhook rejects inline passwords and hashes, unrestricted `+client` and grants such as `+@all`, `+@admin`, `+@dangerous`, `+config` and `+cluster`. The operator starts with `resetkeys resetchannels -@all`, adds your rules and ends with `-@admin -@dangerous`.

Application ACLs apply to data Pods, including readers. Sentinel voters use separate credentials. Check `status.appliedRevision`, `status.appliedMembers` and `status.failedMembers` after changing the Secret or rules. The revision uses the Secret’s resource version and can change even when the password stays the same.

### Verify revocation

Both `enabled` and `disconnectOnRevoke` default to `true`. When several users are disabled or deleted together, the manager runs one `ACL LOAD` per affected member per attempt. Kubernetes can take time to project the updated Secret. If the same processes keep reporting the old ACL, the retry delay increases from 2 seconds to 4, 8, 10 and finally 20 seconds.

Unless you set `disconnectOnRevoke: false`, each revoked user gets a separate `CLIENT KILL USER`. A new deletion can disconnect that user's sessions during the wait without reloading the file or delaying the next attempt. If the ACL already matches, the operator can retry a failed disconnect on its own.

Check the member and confirmation time on these `ValkeyUser` events.

| Event | Evidence |
| --- | --- |
| `AclSessionsKilled` | Valkey reported a positive disconnect count. A client may reconnect while the old ACL is still active. |
| `AclSessionsAbsent` | During deletion, `CLIENT KILL USER` reported a missing user. On the same connection, `ACL GETUSER` and `CLIENT LIST` confirmed the account and its sessions were absent. |
| `AclAuthenticationDenied` | The observed ACL matched the disabled or removed account state. The operator infers login denial from the ACL without attempting an application login. |

### Audit a disable or deletion

Look for one `AclAuthenticationDenied` Event per `ValkeyUser` UID, `userVersion` and verified data `member`, even with `disconnectOnRevoke: false`. Existing sessions can remain open in that case. Members can converge at different times. A denial on one member says nothing about the others or about later changes to that member’s ACL.

- `userVersion` is the first resource version the controller observed for this disabled generation or deletion. Status writes keep that identity. Deleting an already disabled user starts a separate record even if the generation stays the same.
- `aclSecretVersion` identifies the internal ACL Secret checked against the live ACL. `confirmedAt` is the member observation time. The change may have taken effect earlier and the Event may arrive later.

**Allow for Secret projection and reload.** In a test that delayed the last Pod's Secret projection to about 86.7 seconds, the old credentials still worked after the file arrived, until the next reload. Actual delays vary. A stale or unreachable member can hold up verification and deletion.

Use `ValkeyUser` for ACL changes. Direct `ACL SETUSER` or `ACL DELUSER` changes affect memory only and can leave members with different permissions. An `ACL LOAD` or restart can undo them and restore access from a stale file. If access must stop immediately, isolate the affected clients while you verify revocation.

The controller saves each confirmation in [`status.pendingDenials`](operations.md#check-pending-denial-events) before creating a named core API Event. Retries use the same name after a restart or lost response. An existing Event counts as delivered. `status.deniedMembers` tracks delivery for the current `status.denialVersion`, and `status.denialOnDelete` distinguishes deletion from disablement. Session Events use the regular recorder and may be aggregated.

## Rotate the operator password

Use a new request token on the topology for each rotation. The token identifies the request and contains no password.

```sh
kubectl annotate vkc prod-cluster valkey-cube.io/rotate-operator-credentials=rotation-001 --overwrite
kubectl describe vkc prod-cluster
```

The controller waits for other operations to finish. Check the topology's Events for these steps in order.

| Event | What the controller confirmed |
| --- | --- |
| `OperatorCredentialRotationStarted` | The internal ACL Secret holds both passwords. |
| `OperatorCredentialRetirementPending` | All desired members accepted the new password. The controller removed the old password from the Secret. |
| `OperatorCredentialRotationCompleted` | The controller authenticated to every member with the new password and verified the single-password ACL. Existing sessions may still be open. |

The controller saves each pending Event ID with the corresponding change to the Secret. It retries delivery in order across manager restarts, reusing the same Event name if a response is lost. Events can arrive after the ACL change.

If the API blocks Event creation, the current ACL update can finish and the topology can become `Ready`. **The next rotation waits until the controller confirms delivery of the completion Event.** Check manager logs for `Failed to deliver` and restore the manager's access to create core API Events in the topology namespace. Leave the internal Secret annotations intact. Wait for `OperatorCredentialRotationCompleted` and check `Ready` before requesting another rotation.
