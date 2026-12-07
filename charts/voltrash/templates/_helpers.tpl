{{/* Expand the name of the chart. */}}
{{- define "voltrash.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified app name, unique per release. */}}
{{- define "voltrash.fullname" -}}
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

{{/* Safely append a suffix to fullname without exceeding 63 characters. */}}
{{- define "voltrash.suffixedName" -}}
{{- $ctx := index . 0 -}}
{{- $suffix := index . 1 -}}
{{- $base := include "voltrash.fullname" $ctx -}}
{{- $maxBase := sub 63 (len $suffix) -}}
{{- printf "%s%s" ($base | trunc (int $maxBase) | trimSuffix "-") $suffix -}}
{{- end }}

{{- define "voltrash.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "voltrash.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "voltrash.selectorLabels" -}}
app.kubernetes.io/name: {{ include "voltrash.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end }}

{{- define "voltrash.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}
{{- end -}}

{{- define "voltrash.metricsPort" -}}
{{- $port := 8080 -}}
{{- if not (kindIs "invalid" .Values.metrics.port) -}}
{{- $port = int .Values.metrics.port -}}
{{- else if .Values.metrics.secure -}}
{{- $port = 8443 -}}
{{- end -}}
{{- if or (lt $port 1) (gt $port 65535) -}}
{{- fail (printf "metrics.port must be between 1 and 65535, got %d" $port) -}}
{{- end -}}
{{- if eq $port 8081 -}}
{{- fail "metrics.port cannot be 8081 (reserved for health probes)" -}}
{{- end -}}
{{- $port -}}
{{- end -}}

{{- define "voltrash.metricsScheme" -}}
{{- if .Values.metrics.secure -}}
https
{{- else -}}
http
{{- end -}}
{{- end -}}
