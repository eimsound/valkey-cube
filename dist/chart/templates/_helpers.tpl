{{/*
Chart name: nameOverride if set, otherwise the name in Chart.yaml. Truncated to 63 characters.
*/}}
{{- define "valkey-cube.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "valkey-cube.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $chartName := default .Chart.Name .Values.nameOverride }}
{{- if contains $chartName .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $chartName | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Release namespace.
*/}}
{{- define "valkey-cube.namespaceName" -}}
{{- .Release.Namespace }}
{{- end }}

{{/*
Resource name combining fullname and suffix, truncated to 63 characters.
*/}}
{{- define "valkey-cube.resourceName" -}}
{{- $fullname := include "valkey-cube.fullname" .context }}
{{- $suffix := .suffix }}
{{- $maxFullnameLength := sub 62 (len $suffix) | int }}
{{- if gt (len $fullname) $maxFullnameLength }}
{{- $fullname = trunc $maxFullnameLength $fullname | trimSuffix "-" }}
{{- end }}
{{- printf "%s-%s" $fullname $suffix | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
ServiceAccount name used by the controller manager.
*/}}
{{- define "valkey-cube.serviceAccountName" -}}
{{- if .Values.serviceAccount.enabled }}
{{- include "valkey-cube.resourceName" (dict "suffix" "controller-manager" "context" .) }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.enabled is false" .Values.serviceAccount.name }}
{{- end }}
{{- end }}
