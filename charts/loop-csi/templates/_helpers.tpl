{{/* Default name of the chart, overridable via nameOverride. */}}
{{- define "loop-csi.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified release-scoped name (capped at 44 chars so suffixed names
     like -controller-metrics always stay within Kubernetes' 63-char limit). */}}
{{- define "loop-csi.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 44 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 44 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 44 | trimSuffix "-" }}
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

{{/* Format numeric YAML values without scientific notation (Helm unmarshals
     YAML integers as float64, so >= 1e6 would render as "1.048576e+06"). */}}
{{- define "loop-csi.numOrStr" -}}
{{- if or (kindIs "float64" .) (kindIs "float32" .) -}}
{{- printf "%.0f" . -}}
{{- else if or (kindIs "int" .) (kindIs "int64" .) (kindIs "uint64" .) -}}
{{- printf "%d" . -}}
{{- else -}}
{{- toString . -}}
{{- end -}}
{{- end -}}

{{/* Strict boolean parameter renderer: preserves YAML booleans and valid
     case-insensitive string booleans while failing loudly on typos so a
     mistyped flag (e.g. encrypted: "ture") can never silently become false. */}}
{{- define "loop-csi.boolParam" -}}
{{- if kindIs "bool" . -}}
{{- ternary "true" "false" . -}}
{{- else -}}
{{- $s := lower (toString .) -}}
{{- if or (eq $s "true") (eq $s "1") -}}
true
{{- else if or (eq $s "false") (eq $s "0") -}}
false
{{- else -}}
{{- fail (printf "invalid boolean parameter value %q (expected true or false)" (toString .)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
