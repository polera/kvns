{{- define "kvns.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kvns.fullname" -}}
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

{{- define "kvns.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kvns.labels" -}}
helm.sh/chart: {{ include "kvns.chart" . }}
{{ include "kvns.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: kvns
{{- end }}

{{- define "kvns.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kvns.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kvns.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kvns.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "kvns.headlessServiceName" -}}
{{- printf "%s-headless" (include "kvns.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kvns.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag }}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}

{{- define "kvns.authSecretName" -}}
{{- if .Values.auth.existingSecret }}
{{- .Values.auth.existingSecret }}
{{- else }}
{{- printf "%s-auth" (include "kvns.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "kvns.isCluster" -}}
{{- if eq .Values.mode "cluster" }}true{{- end }}
{{- end }}

{{- define "kvns.replicas" -}}
{{- if eq .Values.mode "cluster" }}
{{- .Values.cluster.nodes }}
{{- else }}
{{- .Values.standalone.replicaCount }}
{{- end }}
{{- end }}

{{- define "kvns.clusterNodesArg" -}}
{{- $full := include "kvns.fullname" . -}}
{{- $headless := include "kvns.headlessServiceName" . -}}
{{- $ns := .Release.Namespace -}}
{{- $domain := .Values.clusterDomain -}}
{{- $port := .Values.config.port -}}
{{- $nodes := list -}}
{{- range $i := until (int .Values.cluster.nodes) -}}
{{- $pod := printf "%s-%d" $full $i -}}
{{- $host := printf "%s.%s.%s.svc.%s" $pod $headless $ns $domain -}}
{{- $nodes = append $nodes (printf "%s:%s:%v" $pod $host $port) -}}
{{- end -}}
{{- join "," $nodes -}}
{{- end }}

{{- define "kvns.controllerSeedsArg" -}}
{{- $full := include "kvns.fullname" . -}}
{{- $headless := include "kvns.headlessServiceName" . -}}
{{- $ns := .Release.Namespace -}}
{{- $domain := .Values.clusterDomain -}}
{{- $port := .Values.config.port -}}
{{- $seeds := list -}}
{{- range $i := until (int .Values.cluster.nodes) -}}
{{- $pod := printf "%s-%d" $full $i -}}
{{- $host := printf "%s.%s.%s.svc.%s" $pod $headless $ns $domain -}}
{{- $seeds = append $seeds (printf "%s:%v" $host $port) -}}
{{- end -}}
{{- join "," $seeds -}}
{{- end }}
