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

{{/* Resolve sidecar container resources: per-sidecar overrides -> defaults. */}}
{{- define "loop-csi.sidecarResources" -}}
{{- $root := .root -}}
{{- $scope := .scope -}}
{{- $name := .name -}}
{{- $res := dict -}}
{{- if $scope -}}
  {{- if hasKey $scope "sidecarResources" -}}
    {{- $sr := $scope.sidecarResources -}}
    {{- if kindIs "map" $sr -}}
      {{- if hasKey $sr $name -}}
        {{- if index $sr $name -}}
          {{- $res = index $sr $name -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if and (not $res) $root.Values -}}
  {{- if hasKey $root.Values "sidecarResources" -}}
    {{- $sr := $root.Values.sidecarResources -}}
    {{- if kindIs "map" $sr -}}
      {{- if hasKey $sr $name -}}
        {{- if index $sr $name -}}
          {{- $res = index $sr $name -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if and (not $res) $root.Values.sidecars -}}
  {{- if kindIs "map" $root.Values.sidecars -}}
    {{- if hasKey $root.Values.sidecars "resources" -}}
      {{- $sr := $root.Values.sidecars.resources -}}
      {{- if kindIs "map" $sr -}}
        {{- if hasKey $sr $name -}}
          {{- if index $sr $name -}}
            {{- $res = index $sr $name -}}
          {{- end -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if and (not $res) $scope -}}
  {{- if hasKey $scope "sidecarResources" -}}
    {{- $sr := $scope.sidecarResources -}}
    {{- if kindIs "map" $sr -}}
      {{- if or (hasKey $sr "requests") (hasKey $sr "limits") -}}
        {{- $res = $sr -}}
      {{- else if hasKey $sr "defaults" -}}
        {{- if $sr.defaults -}}
          {{- $res = $sr.defaults -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if and (not $res) $root.Values -}}
  {{- if hasKey $root.Values "sidecarResources" -}}
    {{- $sr := $root.Values.sidecarResources -}}
    {{- if kindIs "map" $sr -}}
      {{- if or (hasKey $sr "requests") (hasKey $sr "limits") -}}
        {{- $res = $sr -}}
      {{- else if hasKey $sr "defaults" -}}
        {{- if $sr.defaults -}}
          {{- $res = $sr.defaults -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if and (not $res) $root.Values.sidecars -}}
  {{- if kindIs "map" $root.Values.sidecars -}}
    {{- if hasKey $root.Values.sidecars "resources" -}}
      {{- $sr := $root.Values.sidecars.resources -}}
      {{- if kindIs "map" $sr -}}
        {{- if or (hasKey $sr "requests") (hasKey $sr "limits") -}}
          {{- $res = $sr -}}
        {{- else if hasKey $sr "defaults" -}}
          {{- if $sr.defaults -}}
            {{- $res = $sr.defaults -}}
          {{- end -}}
        {{- end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if $res -}}
resources:
{{- toYaml $res | nindent 2 }}
{{- end -}}
{{- end -}}
