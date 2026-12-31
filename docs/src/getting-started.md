# Deploy valkey-cube and read a key

## Prepare Kubernetes

Use one application namespace for the topology, Secrets and user. The examples use the current namespace.

- Install `kubectl`. Use a Kubernetes account that can install custom resource definitions, cluster roles and validating webhooks. Install cert-manager before installing the operator. It issues the webhook certificate even if you supply your own Valkey certificate.
- Provide a default StorageClass with a CSI driver that supports `ReadWriteOncePod`. Each sample requests six `10Gi` volumes. Check available capacity in each zone.
- Allow TCP traffic between data Pods on 6379 and Cluster bus traffic on 16379. Sentinel voters use 26379. Allow the manager to reach data Pods and voters. Cluster clients must reach the addresses in slot redirects.

```sh
kubectl get storageclass
kubectl get nodes -L topology.kubernetes.io/zone
```

## Install the operator and CRDs

Choose one method to install all six CRDs, permissions, the manager Deployment and the admission webhook.

In preview.9, the Helm chart, `install.yaml` and Kustomize manifests request `64Mi` of memory per manager and set a `256Mi` limit. The preview.4 limit was `128Mi`.

### Upgrade from preview.8

1. Suspend scheduled backups and wait for Jobs, restores, migrations and operations to finish. Stop writers to the custom resources. Save the current Helm values and manifests, record PVC UIDs and back up the volumes. Keep topology deletion disabled until you verify PVC ownership.
2. Remove obsolete fields from your manifests. Choose an explicit Cluster `readersPerShard` count. The old total has no automatic conversion. Stop all preview.8 manager replicas so they cannot reconcile the new schema.
3. Apply all six preview.9 CRDs from `config/crd/bases` and wait for Established. Verify the Cluster scale endpoint is gone and the Sentinel scale endpoint remains. Apply the release RBAC before starting the manager. Grant update on `valkeyclusters/status` for recovery checkpoints. Retain EndpointSlice list, PVC patch/delete and Event create permissions.
4. Upgrade the chart to `0.1.0-preview.9` with reviewed values. Restore the manager replica count and check the image digest override, `--valkey-tool-image` and `VALKEY_TOOL_IMAGE`. Both binaries must use preview.9. Wait for the Deployment and webhook endpoints. Webhook paths are unchanged.
5. Apply revised resources. Check all active and retired PVCs for topology owner references, verify service endpoints and check `status.coldBaseline` on eligible Clusters. Take a fresh backup with the new manifest fields before resuming schedules. Do not use a manager-only rollback.

### Upgrade from preview.7

Use this order for Helm, `install.yaml` and Kustomize. If you manage CRDs or RBAC separately, stage those updates before changing the Deployment. Webhook rules and the backup and restore tool contract are unchanged. For earlier releases, review the additional steps below first.

1. Apply the preview.8 `ValkeyUser` CRD. Verify that the API serves `status.denialVersion`, `status.denialOnDelete`, `status.deniedMembers` and `status.pendingDenials`. The old schema can discard pending audit records.
2. Update the manager's role. Grant `list` on `endpointslices.discovery.k8s.io` and verify `create` on core API `events` in every managed namespace. An image-only upgrade misses both the schema and role changes.
3. Roll out the preview.8 manager and wait for every replica. Check `manager.image.digest`, which takes precedence over the Helm tag. Verify the separate `valkey-tool` image also uses preview.8. Check `--valkey-tool-image` first, then `VALKEY_TOOL_IMAGE` (Helm `manager.env`). Existing Jobs and Pods keep their original images.
4. Check `Ready`, `Degraded` and [`ReadServiceAvailable`](scaling.md#service-handoff-and-readiness) on each topology. Check that [pending denial Events](operations.md#check-pending-denial-events) drain and your audit collector receives them before they expire.

### Upgrade from preview.6

Also check replication links and Sentinel quorum. If the API blocks [operator password rotation Events](security.md#rotate-the-operator-password), the current ACL update can finish but the next rotation waits for delivery. When Sentinel requires every voter for quorum, `SentinelCleanupDeferred` can appear alongside `Ready=True`.

### Upgrade from preview.5

Before the rollout above, account for the changes introduced in preview.6.

- Check [TLS Secrets](security.md) for a valid chain, matching key, Pod names and a DNS alias for each client-facing Service. A loaded certificate alone cannot establish readiness.
- Verify Sentinel quorum, primary and replication links. Record member incarnations and PVC UIDs. Review any outstanding `valkey-cube.io/replace-member-volume` requests, check `spec.storage.retentionPolicy.whenReplaced` and preserve a verified backup. Resolve any [competing primaries](operations.md) before upgrading.
- Check [backup schedules and restore sources](backup-and-restore.md), including IANA zone names and access to the manifest and all shard objects. Set `spec.suspend: true` on scheduled backups, hold new requests and let active backups and restores finish.

Managers before preview.6 cannot interpret restore exit code 8. For separate rollouts, keep the old tool pin until all managers are current. If you update both images together, keep work suspended until the rollout finishes. Check readiness, resume schedules and verify the tool image and status on the next backup Job or restore Pod.

### Upgrading from preview.4 or earlier

If separately managed CRDs predate preview.4, update them first so Kubernetes can store `status.topologyRetries`. Check [topology settings](topologies.md) and [S3 destinations and Secrets](backup-and-restore.md). Remove stale `128Mi` overrides.

Keep existing webhook rules during the manager rollout above. With Helm, update the Deployment through the installed chart first. Wait for all replicas to serve the backup, scheduled backup and restore routes before upgrading to the preview.8 chart with `webhook.enabled=true` and `certManager.enabled=true`, or applying the full updated `install.yaml` or default Kustomize overlay. Enabling these rules earlier can block creates and updates. Changing images alone leaves the old admission rules in place.

### Install with Helm

Install the OCI chart from GHCR. The default chart requires cert-manager for the webhook.

```sh
helm install valkey-cube oci://ghcr.io/eimsound/charts/valkey-cube \
  --version 0.1.0-preview.9 -n valkey-cube-system --create-namespace
```

To use your own images, set `manager.image.repository`, `manager.image.tag` and `manager.env` in a values file passed with `-f`, or append these flags to `helm install`. Helm replaces the entire `manager.env` list. Include `VALKEY_TOOL_IMAGE` for backup and restore along with any other variables you need.

```sh
--set-string 'manager.image.repository=registry.example.com/team/valkey-cube,manager.image.tag=0.1.0-preview.9' \
--set-string 'manager.env[0].name=VALKEY_TOOL_IMAGE,manager.env[0].value=registry.example.com/team/valkey-tool:0.1.0-preview.9'
```

### Apply the single-file manifest

Apply `install.yaml` from the [v0.1.0-preview.9 GitHub Release](https://github.com/eimsound/valkey-cube/releases/tag/v0.1.0-preview.9). The release also includes the Helm chart archive `valkey-cube-0.1.0-preview.9.tgz` and SHA-256 checksums for both files.

```sh
kubectl apply -f https://github.com/eimsound/valkey-cube/releases/download/v0.1.0-preview.9/install.yaml
```

### Deploy with Kustomize from the repository

Install Kustomize and run these commands at the repository root. If you mirror the manager image or [build and push your own](reference.md#build-from-source), set `IMG` to its full image name. Kustomize writes it to `config/manager/kustomization.yaml`.

```sh
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.9
(cd config/manager && kustomize edit set image controller="$IMG")
kustomize build config/default | kubectl apply -f -
```

With the .NET 11 SDK and GNU Make, you can replace the two Kustomize commands with `make deploy IMG="$IMG"` to regenerate manifests and apply the full overlay. `make install` installs only the CRDs.

### Override the tool image (optional)

The default backup and restore image is `ghcr.io/eimsound/valkey-tool:0.1.0-preview.9`. For Helm, use the chart values above. For the manifest or Kustomize, set `TOOL_IMG` only when overriding `VALKEY_TOOL_IMAGE` or when building and pushing both images. Replace the example image with your own.

```sh
export TOOL_IMG=registry.example.com/team/valkey-tool:0.1.0-preview.9
kubectl -n valkey-cube-system set env deployment/valkey-cube-controller-manager VALKEY_TOOL_IMAGE="$TOOL_IMG"
```

### Check the deployment

After installation, wait for the manager and check the registered resources.

```sh
kubectl -n valkey-cube-system rollout status deployment/valkey-cube-controller-manager
kubectl api-resources --api-group=valkey.valkey-cube.io
```

## Create one topology

Run the sample commands from the repository root. Both samples require mutual TLS. Prepare `ca.crt`, `tls.crt` and `tls.key` for the chosen target. Check the [certificate names](security.md) before creating the Secret. You can replace `secretName` in the sample with `issuerRef` to let cert-manager issue the certificate. In that case, skip the Secret command.

### Cluster

In `config/samples/valkey_v1alpha1_valkeycluster.yaml`, replace `az-a`, `az-b` and `az-c` with three actual zone labels. The sample creates three shards with one core replica each.

If nodes lack zone labels, replace the sample's entire `spec.placement` block with the [hostname example](topologies.md#nodes-without-zone-labels) before applying it.

```sh
kubectl create secret generic prod-cluster-tls --from-file=ca.crt --from-file=tls.crt --from-file=tls.key
kubectl apply -f config/samples/valkey_v1alpha1_valkeycluster.yaml
kubectl wait --for=condition=Ready vkc/prod-cluster --timeout=10m
kubectl get vkc prod-cluster -o jsonpath='{.status.readyShards}'
```

Expect `3` ready shards. Use `prod-cluster-vkc-client:6379` as the Cluster seed.

### Sentinel

The Sentinel sample creates one primary, two core replicas and three voters. Two voters form a quorum for `mymaster`.

```sh
kubectl create secret generic prod-sentinel-tls --from-file=ca.crt --from-file=tls.crt --from-file=tls.key
kubectl apply -f config/samples/valkey_v1alpha1_valkeysentinel.yaml
kubectl wait --for=condition=Ready vks/prod-sentinel --timeout=10m
kubectl get vks prod-sentinel -o jsonpath='{.status.currentPrimary}'
```

Check that the output names a primary Pod. Use `prod-sentinel-vks-primary:6379` for data. The [Sentinel discovery Service](topologies.md) listens on 26379.

## Grant read access

Put a nonempty UTF-8 password in a local file named `password` without a trailing newline. Keep this file outside version control. For Sentinel, edit the user sample first. Set `spec.targetRef.kind` to `ValkeySentinel` and `spec.targetRef.name` to `prod-sentinel`. The sample already targets `ValkeyCluster/prod-cluster` for Cluster.

```sh
kubectl create secret generic app-reader-credentials --from-file=password
kubectl apply -f config/samples/valkey_v1alpha1_valkeyuser.yaml
kubectl wait --for=condition=Ready vku/app-reader --timeout=5m
kubectl get vku app-reader -o jsonpath='{.status.appliedRevision}'
kubectl get pods -L valkey-cube.io/tier,valkey-cube.io/role
```

## Test the connection

Run the matching command in a client Pod in the same namespace. Mount the CA certificate and a trusted client certificate and key under `/certs`. Enter the password for `app-reader` at the prompt.

For Cluster, use `-c` to follow redirects.

```sh
valkey-cli -c -h prod-cluster-vkc-client -p 6379 --tls --cacert /certs/ca.crt --cert /certs/tls.crt --key /certs/tls.key --user app-reader --askpass GET app:check
```

For Sentinel, connect through the primary Service.

```sh
valkey-cli -h prod-sentinel-vks-primary -p 6379 --tls --cacert /certs/ca.crt --cert /certs/tls.crt --key /certs/tls.key --user app-reader --askpass GET app:check
```

An absent key returns `(nil)` in an interactive terminal. The sample grants `+@read` on `~app:*`. If the wait times out, inspect `kubectl describe vku app-reader` and the [topology conditions](operations.md).
