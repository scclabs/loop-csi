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

{{/* Cap a Kubernetes DNS-label object name at 63 chars with a deterministic
     hash suffix when truncation is required so distinct pool names never collide. */}}
{{- define "loop-csi.safeName" -}}
{{- $s := toString . -}}
{{- if le (len $s) 63 -}}
{{- $s -}}
{{- else -}}
{{- $hash := sha256sum $s | trunc 8 -}}
{{- printf "%s-%s" ($s | trunc 54 | trimSuffix "-") $hash -}}
{{- end -}}
{{- end -}}

{{/* Backing PVC name for a PVC-backed pool. Call with (dict "root" $ "pool" .). */}}
{{- define "loop-csi.poolPvcName" -}}
{{- if and .pool.pvc .pool.pvc.existingClaim -}}
{{- toString .pool.pvc.existingClaim -}}
{{- else -}}
{{- $full := include "loop-csi.fullname" .root -}}
{{- include "loop-csi.safeName" (printf "%s-pool-%s" $full .pool.name) -}}
{{- end -}}
{{- end -}}

{{/* Pool-mounter DaemonSet name for a PVC-backed pool. Call with (dict "root" $ "pool" .). */}}
{{- define "loop-csi.poolMounterName" -}}
{{- $full := include "loop-csi.fullname" .root -}}
{{- include "loop-csi.safeName" (printf "%s-pool-mounter-%s" $full .pool.name) -}}
{{- end -}}

{{/* Resolved filesystem path for a pool (explicit path or <hostRoot>/<name> for PVC pools).
     Call with (dict "root" $ "pool" .). */}}
{{- define "loop-csi.poolPath" -}}
{{- if and (hasKey .pool "pvc") (kindIs "map" .pool.pvc) (gt (len .pool.pvc) 0) -}}
{{- $pm := .root.Values.poolMounter | default dict -}}
{{- $hostRoot := ($pm.hostRoot | default "/var/lib/loop-csi/pools") | trimSuffix "/" -}}
{{- printf "%s/%s" $hostRoot .pool.name -}}
{{- else -}}
{{- toString .pool.path | trimSuffix "/" -}}
{{- end -}}
{{- end -}}
