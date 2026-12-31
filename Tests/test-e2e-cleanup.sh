#!/usr/bin/env bash
set -euo pipefail

sandbox=$(mktemp -d)
trap 'rm -rf "$sandbox"' EXIT
mkdir "$sandbox/tmp"
cat > "$sandbox/mock" <<'MOCK'
#!/usr/bin/env bash
set -eu
case "${0##*/} $1" in
    "helm lint"|"helm install")
        [[ -z ${!HELM_KUBE*} ]] || exit 40
        ;;
    "kind create")
        [[ $4 =~ ^valkey-cube-[0-9a-f]{16}$ && $6 == "$KUBECONFIG" && $6 == "$TMPDIR"/*/kubeconfig ]]
        printf '%s\n' "$4" "$6" > "$LOG_DIR/created"
        touch "$6"
        case $SCENARIO in
            failure) exit 42 ;;
            INT|TERM) kill -s "$SCENARIO" "$PPID" ;;
        esac
        ;;
    "kind delete")
        echo "$*" >> "$LOG_DIR/deleted"
        exit "$DELETE_STATUS"
        ;;
    "docker image") echo "$*" >> "$LOG_DIR/removed" ;;
    "docker build"|"kind load"|"kubectl --context"|"dotnet test") ;;
    *) exit 99 ;;
esac
MOCK
chmod +x "$sandbox/mock"
for tool in helm kind docker kubectl dotnet; do
    ln -s mock "$sandbox/$tool"
done

check_cleanup() {
    local scenario=$1 expected=$2 delete_status=${3:-0} status=0 cluster config suffix
    echo "Testing Kind cleanup (create=$scenario, delete=$delete_status)"
    rm -f "$sandbox"/{created,deleted,removed}
    env -i PATH="$sandbox:$PATH" TMPDIR="$sandbox/tmp" KUBECONFIG="$sandbox/caller" \
        LOG_DIR="$sandbox" SCENARIO="$scenario" DELETE_STATUS="$delete_status" \
        HELM_KUBEASUSER=other HELM_KUBEASGROUPS=other \
        HELM_KUBEINSECURE_SKIP_TLS_VERIFY=true HELM_KUBETLS_SERVER_NAME=other \
        bash hack/test-e2e.sh || status=$?
    if (( status != expected )); then
        echo "Expected exit $expected, got $status" >&2
        exit 1
    fi
    { read -r cluster; read -r config; } < "$sandbox/created"
    suffix=${cluster#valkey-cube-}
    diff -u <(echo "delete cluster --name $cluster --kubeconfig $config") "$sandbox/deleted"
    diff -u <(echo "image rm valkey-cube:$suffix valkey-low-nofile:$suffix") "$sandbox/removed"
    [[ ! -e ${config%/*} && ! -e $sandbox/caller ]]
}

check_cleanup failure 42
check_cleanup INT 130
check_cleanup TERM 143
check_cleanup failure 42 1
check_cleanup success 1 1
check_cleanup success 0
