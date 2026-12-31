#!/usr/bin/env bash
set -euo pipefail

# Keep the generated admission rules intact. Only Helm names and CA injection vary.
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
awk '
    BEGIN { print "{{- if and .Values.webhook.enabled .Values.certManager.enabled }}" }
    NR == 1 && /^---$/ { next }
    /^  name: validating-webhook-configuration$/ {
        print "  name: {{ include \"valkey-cube.resourceName\" (dict \"suffix\" \"validating-webhook-configuration\" \"context\" $) }}"
        print "  annotations:"
        print "    cert-manager.io/inject-ca-from: {{ .Release.Namespace }}/{{ include \"valkey-cube.resourceName\" (dict \"suffix\" \"serving-cert\" \"context\" $) }}"
        configs++
        next
    }
    /^- admissionReviewVersions:/ { hooks++ }
    /^      name: webhook-service$/ {
        print "      name: {{ include \"valkey-cube.resourceName\" (dict \"suffix\" \"webhook-service\" \"context\" $) }}"
        services++
        next
    }
    /^      namespace: system$/ {
        print "      namespace: {{ .Release.Namespace }}"
        namespaces++
        next
    }
    { print }
    END {
        if (configs != 1 || !hooks || services != hooks || namespaces != hooks) exit 1
        print "{{- end }}"
    }
' config/webhook/manifests.yaml > "$tmp" || {
    echo "Unexpected validating webhook configuration" >&2
    exit 1
}
cp "$tmp" dist/chart/templates/webhook/valkey-cube-validating-webhook-configuration.yaml
