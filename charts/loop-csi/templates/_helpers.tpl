{{/* Default name of the chart, overridable via nameOverride. */}}
{{- define "loop-csi.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified release-scoped name. */}}
{{- define "loop-csi.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* Chart label value. */}}
{{- define "loop-csi.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Selector labels: immutable. */}}
{{- define "loop-csi.selectorLabels" -}}
app.kubernetes.io/name: {{ include "loop-csi.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* Common labels applied to every object. */}}
{{- define "loop-csi.labels" -}}
helm.sh/chart: {{ include "loop-csi.chart" . }}
{{ include "loop-csi.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: loop-csi
{{- end }}

{{/*
Sidecar container resources: sidecars.resources.defaults deep-merged with
sidecars.resources.<container-name> (e.g. csi-provisioner, liveness-probe).
Call with (dict "root" $ "name" "<container-name>").
*/}}
{{- define "loop-csi.sidecarResources" -}}
{{- $all := .root.Values.sidecars.resources | default dict -}}
{{- $res := mergeOverwrite (deepCopy ($all.defaults | default dict)) (deepCopy (index $all .name | default dict)) -}}
{{- with $res }}
resources:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
