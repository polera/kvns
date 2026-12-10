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

{{- define "kvns.networkPolicy.clientLabel" -}}
{{- printf "%s-client" (include "kvns.fullname" . | trunc 56 | trimSuffix "-") -}}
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

{{- define "kvns.replicas" -}}
{{- if .Values.raft.enabled }}
{{- mul (int .Values.raft.shards) 3 }}
{{- else if eq .Values.mode "cluster" }}
{{- .Values.cluster.nodes }}
{{- else }}
{{- .Values.standalone.replicaCount }}
{{- end }}
{{- end }}

{{- define "kvns.validate" -}}
{{- if not (or (eq .Values.mode "standalone") (eq .Values.mode "cluster")) }}
{{- fail (printf "invalid mode %q: expected \"standalone\" or \"cluster\"" .Values.mode) }}
{{- end }}
{{- if or (int .Values.cluster.replicasPerShard) (and .Values.controller .Values.controller.enabled) }}
{{- fail "cluster.replicasPerShard and controller.enabled are no longer supported; use raft.enabled for cluster HA" }}
{{- end }}
{{- if and .Values.raft.tls.enabled (not .Values.raft.enabled) }}
{{- fail "raft.tls.enabled requires raft.enabled" }}
{{- end }}
{{- if .Values.raft.enabled }}
{{- if ne .Values.mode "cluster" }}
{{- fail "raft.enabled requires mode=cluster" }}
{{- end }}
{{- if not .Values.persistence.enabled }}
{{- fail "persistence.enabled must be true when raft.enabled is true" }}
{{- end }}
{{- if .Values.config.persistPath }}
{{- fail "config.persistPath must be empty when raft.enabled is true" }}
{{- end }}
{{- if .Values.tls.internodeTls }}
{{- fail "tls.internodeTls is not supported with Raft; use raft.tls.enabled for Raft RPCs" }}
{{- end }}
{{- if or (eq (int .Values.config.port) 7480) (eq (int .Values.config.metricsPort) 7480) }}
{{- fail "port 7480 is reserved for Raft RPC" }}
{{- end }}
{{- $shards := int .Values.raft.shards }}
{{- if or (not (regexMatch "^[1-9][0-9]*$" (toString .Values.raft.shards))) (lt $shards 1) (gt $shards 16384) }}
{{- fail "raft.shards must be an integer between 1 and 16384" }}
{{- end }}
{{- if gt (len (printf "%s-%d" (include "kvns.fullname" .) (sub (mul $shards 3) 1))) 63 }}
{{- fail "Raft voter pod names must be at most 63 characters; set a shorter fullnameOverride" }}
{{- end }}
{{- if .Values.raft.tls.enabled }}
{{- if not (include "kvns.raftTlsSecretName" .) }}
{{- fail "raft.tls.existingSecret or tls.existingSecret is required when raft.tls.enabled is true" }}
{{- end }}
{{- if not (and .Values.raft.tls.caFilename .Values.raft.tls.certFilename .Values.raft.tls.keyFilename) }}
{{- fail "raft.tls.caFilename, raft.tls.certFilename, and raft.tls.keyFilename are required when raft.tls.enabled is true" }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}

{{- define "kvns.raftConfigName" -}}
{{- printf "%s-raft" (include "kvns.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kvns.raftTlsSecretName" -}}
{{- if and .Values.raft.tls .Values.raft.tls.existingSecret -}}
{{- .Values.raft.tls.existingSecret -}}
{{- else if .Values.tls.existingSecret -}}
{{- .Values.tls.existingSecret -}}
{{- end -}}
{{- end }}

{{- define "kvns.raftConfig" -}}
{{- $full := include "kvns.fullname" . -}}
{{- $headless := include "kvns.headlessServiceName" . -}}
{{- $respPort := int .Values.config.port -}}
{{- $scheme := ternary "https" "http" (and .Values.raft.tls .Values.raft.tls.enabled) -}}
{{- $shards := list -}}
{{- $shardCount := int .Values.raft.shards -}}
{{- range $shard := until $shardCount -}}
{{- $start := div (mul $shard 16384) $shardCount -}}
{{- $end := sub (div (mul (add $shard 1) 16384) $shardCount) 1 -}}
{{- $voters := dict -}}
{{- range $replica := until 3 -}}
{{- $ordinal := add (mul $shard 3) $replica -}}
{{- $host := printf "%s-%d.%s.%s.svc.%s" $full $ordinal $headless $.Release.Namespace $.Values.clusterDomain -}}
{{- $voter := dict "resp" (printf "%s:%d" $host $respPort) "rpc" (printf "%s://%s:7480" $scheme $host) -}}
{{- $_ := set $voters (toString (add $ordinal 1)) $voter -}}
{{- end -}}
{{- $shards = append $shards (dict "start" $start "end" $end "voters" $voters) -}}
{{- end -}}
{{- toPrettyJson (dict "cluster_id" (printf "%s/%s" .Release.Namespace $full) "shards" $shards) -}}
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
