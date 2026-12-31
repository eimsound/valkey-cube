#!/usr/bin/env bash
set -euo pipefail

# controller-gen 0.1.0-preview.1 only requires lastTransitionTime on V1Condition.
# Kubernetes requires the list map key (type) on every status.conditions item.
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
mkdir -p dist/chart/templates/crd

for base in config/crd/bases/*.yaml; do
    awk '
        /^          [^ ]/ { status = ($1 == "status:") }
        /^              [^ ]/ {
            conditions = status && ($1 == "conditions:")
            if (conditions) lists++
        }
        /^                [^ ]/ { items = conditions && ($1 == "items:") }
        items && /^                  required:$/ {
            print
            fields = ""
            while ((getline) > 0 && /^                  - /) fields = fields " " $2
            expected = "lastTransitionTime message reason status type"
            if ($0 != "                  type: object") exit 1
            if (fields != " lastTransitionTime" && fields != (" " expected)) exit 1
            count = split(expected, names)
            for (i = 1; i <= count; i++) print "                  - " names[i]
            found++
        }
        { print }
        END { if (!found || found != lists) exit 1 }
    ' "$base" > "$tmp" || {
        echo "Unexpected status.conditions item schema in $base" >&2
        exit 1
    }
    cp "$tmp" "$base"

    # Keep the chart schema identical to the base, with Helm install and retention switches.
    name=$(awk '/^  name: / { print $2; exit }' "$base")
    [[ "$name" =~ ^[a-z0-9.-]+$ ]]
    awk '
        BEGIN { print "{{- if .Values.crd.enabled }}" }
        NR == 1 && /^---$/ { next }
        { print }
        $1 == "controller-gen.kubebuilder.io/version:" {
            print "{{- if .Values.crd.keep }}"
            print "    \"helm.sh/resource-policy\": keep"
            print "{{- end }}"
            keep++
        }
        END { if (keep != 1) exit 1; print "{{- end }}" }
    ' "$base" > "$tmp" || {
        echo "Expected a controller-gen version annotation in $base" >&2
        exit 1
    }
    cp "$tmp" "dist/chart/templates/crd/$name.yaml"
done
