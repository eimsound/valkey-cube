#!/usr/bin/env bash
set -euo pipefail

# Only the name and installation condition belong to Helm.
role=dist/chart/templates/rbac/valkey-cube-manager-role.yaml
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
awk '
    BEGIN { print "{{- if .Values.rbac.enabled }}" }
    NR == 1 && /^---$/ { next }
    /^  name: manager-role$/ {
        print "  name: {{ include \"valkey-cube.resourceName\" (dict \"suffix\" \"manager-role\" \"context\" $) }}"
        names++
        next
    }
    /^rules:/ { rules++ }
    { print }
    END {
        if (names != 1 || rules != 1) exit 1
        print "{{- end }}"
    }
' config/rbac/role.yaml > "$tmp"
cat "$tmp" > "$role"
