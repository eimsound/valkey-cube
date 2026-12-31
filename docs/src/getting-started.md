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

In preview.5, the Helm chart, `install.yaml` and Kustomize manifests request `64Mi` of memory per manager and set a `256Mi` limit. The preview.4 limit was `128Mi`. In one k3s run, the manager peaked at 127.52 MiB, just 0.48 MiB below that limit.

### Upgrade from preview.4

The CRD schemas are unchanged from preview.4. If your separately managed CRDs are older, apply the current ones first so Kubernetes can store `status.topologyRetries`. Check existing [topology settings](topologies.md) and [S3 destinations and Secrets](backup-and-restore.md) before upgrading.

1. Keep the existing webhook configuration. With Helm, use the installed chart version to update the manager image, `VALKEY_TOOL_IMAGE` and memory limit first. With manifests, update the manager Deployment first. Remove any stale `128Mi` override when switching to the new defaults.
2. Wait for the rollout to finish and verify that all manager replicas serve webhooks. Older replicas lack the new routes for `ValkeyBackup`, `ValkeyScheduledBackup` and `ValkeyRestore`. With `failurePolicy: Fail`, requests to a missing route block creates and updates.
3. Upgrade to the preview.5 chart with `webhook.enabled=true` and `certManager.enabled=true`, or apply the full updated `install.yaml` or default Kustomize overlay. This updates the `ValidatingWebhookConfiguration`. Changing images alone leaves the old admission rules in place.

### Install with Helm

Install the OCI chart from GHCR. The default chart requires cert-manager for the webhook.

```sh
helm install valkey-cube oci://ghcr.io/eimsound/charts/valkey-cube \
  --version 0.1.0-preview.5 -n valkey-cube-system --create-namespace
```

To use your own images, set `manager.image.repository`, `manager.image.tag` and `manager.env` in a values file passed with `-f`, or append these flags to `helm install`. Helm replaces the entire `manager.env` list. Include `VALKEY_TOOL_IMAGE` for backup and restore along with any other variables you need.

```sh
--set-string 'manager.image.repository=registry.example.com/team/valkey-cube,manager.image.tag=0.1.0-preview.5' \
--set-string 'manager.env[0].name=VALKEY_TOOL_IMAGE,manager.env[0].value=registry.example.com/team/valkey-tool:0.1.0-preview.5'
```

### Apply the single-file manifest

Apply `install.yaml` from the [v0.1.0-preview.5 GitHub Release](https://github.com/eimsound/valkey-cube/releases/tag/v0.1.0-preview.5). The release also includes the Helm chart archive `valkey-cube-0.1.0-preview.5.tgz` and SHA-256 checksums for both files.

```sh
kubectl apply -f https://github.com/eimsound/valkey-cube/releases/download/v0.1.0-preview.5/install.yaml
```

### Deploy with Kustomize from the repository

Install Kustomize and run these commands at the repository root. If you mirror the manager image or [build and push your own](reference.md#build-from-source), set `IMG` to its full image name. Kustomize writes it to `config/manager/kustomization.yaml`.

```sh
export IMG=ghcr.io/eimsound/valkey-cube:0.1.0-preview.5
(cd config/manager && kustomize edit set image controller="$IMG")
kustomize build config/default | kubectl apply -f -
```

With the .NET 11 SDK and GNU Make, you can replace the two Kustomize commands with `make deploy IMG="$IMG"` to regenerate manifests and apply the full overlay. `make install` installs only the CRDs.

### Override the tool image (optional)

The default backup and restore image is `ghcr.io/eimsound/valkey-tool:0.1.0-preview.5`. For Helm, use the chart values above. For the manifest or Kustomize, set `TOOL_IMG` only when overriding `VALKEY_TOOL_IMAGE` or when building and pushing both images. Replace the example image with your own.

```sh
export TOOL_IMG=registry.example.com/team/valkey-tool:0.1.0-preview.5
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
