#!/usr/bin/env bash
set -euo pipefail

# Never merge with the caller's kubeconfig or reuse an existing cluster.
kind=${KIND:-kind}
kubectl=${KUBECTL:-kubectl}
export KIND_EXPERIMENTAL_PROVIDER=docker
unset HELM_KUBEAPISERVER HELM_KUBETOKEN HELM_KUBECAFILE HELM_KUBECONTEXT
unset HELM_KUBEASUSER HELM_KUBEASGROUPS HELM_KUBEINSECURE_SKIP_TLS_VERIFY HELM_KUBETLS_SERVER_NAME
suffix=$(od -An -N8 -tx1 /dev/urandom | tr -d ' ')
cluster="valkey-cube-$suffix"
manager="valkey-cube:$suffix"
valkey="valkey-low-nofile:$suffix"
namespace="valkey-cube-system"
cleanup_cluster=false
installed=false
tmp=$(mktemp -d)
export KUBECONFIG="$tmp/kubeconfig"

kube() {
    "$kubectl" --context "kind-$cluster" --namespace "$namespace" "$@"
}

cleanup() {
    local status=$? cleanup_status=0
    set +e
    if [[ $cleanup_cluster == true ]]; then
        if (( status != 0 )) && [[ $installed == true ]]; then
            kube get pods,pvc,valkeyclusters -o wide
            kube describe valkeycluster smoke
            kube logs deployment/valkey-cube-controller-manager --tail=100
            kube get events --sort-by=.lastTimestamp
        fi
        "$kind" delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" || cleanup_status=1
    fi
    docker image rm "$manager" "$valkey" >/dev/null 2>&1
    rm -rf "$tmp" || cleanup_status=1
    exit "$((status != 0 ? status : cleanup_status))"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

chart_args=(--namespace "$namespace" --set certManager.enabled=false
    --set manager.image.repository=valkey-cube --set manager.image.pullPolicy=Never
    --set-string "manager.image.tag=$suffix")
helm lint dist/chart --strict "${chart_args[@]}"

docker build --provenance=false -t "$manager" .
# Reproduce a container runtime with a low hard fd limit, independent of the
# runner's ulimit. Leave spec.config.maxclients unset to test Valkey's default.
docker build --provenance=false --build-arg VALKEY_IMAGE -t "$valkey" - <<'EOF'
ARG VALKEY_IMAGE=valkey/valkey:9.2.2
FROM ${VALKEY_IMAGE}
RUN mv /usr/local/bin/valkey-server /usr/local/bin/valkey-server.real && \
    printf '%s\n' '#!/bin/sh' 'ulimit -n 1024 || exit 1' 'exec valkey-server.real "$@"' > /usr/local/bin/valkey-server && \
    chmod +x /usr/local/bin/valkey-server
EOF

# Kind can leave nodes behind if creation fails or is interrupted.
cleanup_cluster=true
"$kind" create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s \
    ${KIND_NODE_IMAGE:+--image "$KIND_NODE_IMAGE"}
kube apply --server-side --dry-run=server -f config/crd/bases

if ! "$kind" load docker-image --name "$cluster" "$manager" "$valkey"; then
    # Docker's containerd store can omit blobs for other platforms.
    platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$manager")
    docker save --platform="$platform" "$manager" "$valkey" |
        docker exec -i "$cluster-control-plane" ctr -n k8s.io images import --platform "$platform" -
fi

helm install valkey-cube dist/chart --kube-context "kind-$cluster" --create-namespace "${chart_args[@]}"
installed=true
kube wait --for=condition=Established --timeout=60s -f config/crd/bases
kube rollout status deployment/valkey-cube-controller-manager --timeout=180s

# Kind has one node without zone labels and local-path only supports RWO.
kube apply -f - <<EOF
apiVersion: valkey.valkey-cube.io/v1alpha1
kind: ValkeyCluster
metadata:
  name: smoke
spec:
  placement:
    strictZoneQuorum: false
  tls:
    enabled: false
  storage:
    accessMode: ReadWriteOnce
    size: 128Mi
  pod:
    image: $valkey
    imagePullPolicy: Never
EOF

CUBEBUILDER_E2E=true KIND_CLUSTER="$cluster" KUBECTL="$kubectl" \
    "${DOTNET:-dotnet}" test Tests/ValkeyCube.Tests.csproj --filter FullyQualifiedName~E2eTests \
    -- RunConfiguration.TreatNoTestsAsError=true
