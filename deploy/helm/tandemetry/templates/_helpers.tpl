{{- define "tandemetry.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "tandemetry.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "tandemetry.selectorLabels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "tandemetry.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "tandemetry.secretEnv" -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ .secret | quote }}
      key: {{ .key | quote }}
{{- end -}}

{{- define "tandemetry.kafkaEnv" -}}
- name: TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS
  value: {{ .Values.kafka.bootstrapServers | quote }}
- name: TANDEMETRY_KAFKA__RAW_TOPIC
  value: {{ .Values.kafka.topics.raw | quote }}
- name: TANDEMETRY_KAFKA__EVENTS_TOPIC
  value: {{ .Values.kafka.topics.normalized | quote }}
- name: TANDEMETRY_KAFKA__NORMALIZER_GROUP
  value: {{ .Values.kafka.groups.normalize | quote }}
- name: TANDEMETRY_KAFKA__CONSUMER_GROUP
  value: {{ .Values.kafka.groups.consume | quote }}
- name: TANDEMETRY_KAFKA__ATTRIBUTION_GROUP
  value: {{ .Values.kafka.groups.attribute | quote }}
- name: TANDEMETRY_KAFKA__MAX_MESSAGE_BYTES
  value: {{ .Values.kafka.maxMessageBytes | int64 | quote }}
{{- end -}}

{{- define "tandemetry.clickhouseEnv" -}}
{{- $clickhouse := .root.Values.clickhouse -}}
{{- $user := required (printf "clickhouse.users.%s is required" .workload) (index $clickhouse.users .workload) -}}
- name: TANDEMETRY_CLICKHOUSE__HOST
  value: {{ $clickhouse.host | quote }}
- name: TANDEMETRY_CLICKHOUSE__PORT
  value: {{ $clickhouse.port | quote }}
- name: TANDEMETRY_CLICKHOUSE__USERNAME
  value: {{ $user.username | quote }}
- name: TANDEMETRY_CLICKHOUSE__DATABASE
  value: {{ $clickhouse.database | quote }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_CLICKHOUSE__PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- end -}}

{{- define "tandemetry.postgresEnv" -}}
{{- $postgres := .root.Values.postgres -}}
{{- $user := required (printf "postgres.users.%s is required" .workload) (index $postgres.users .workload) -}}
- name: TANDEMETRY_POSTGRES__HOST
  value: {{ $postgres.host | quote }}
- name: TANDEMETRY_POSTGRES__PORT
  value: {{ $postgres.port | quote }}
- name: TANDEMETRY_POSTGRES__USERNAME
  value: {{ $user.username | quote }}
- name: TANDEMETRY_POSTGRES__DATABASE
  value: {{ $postgres.database | quote }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_POSTGRES__PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- end -}}

{{- define "tandemetry.githubAppEnv" -}}
- name: TANDEMETRY_GITHUB__API_URL
  value: {{ .Values.github.apiUrl | quote }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_GITHUB__CLIENT_ID" "secret" .Values.github.existingSecret "key" "client-id") }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_GITHUB__PRIVATE_KEY" "secret" .Values.github.existingSecret "key" "private-key") }}
{{- end -}}

{{- define "tandemetry.webhookEnv" -}}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_GITHUB__WEBHOOK_SECRET" "secret" .Values.github.existingSecret "key" "webhook-secret") }}
{{- end -}}

{{- define "tandemetry.observabilityEnv" -}}
- name: TANDEMETRY_OBSERVABILITY__METRICS_HOST
  value: "0.0.0.0"
- name: TANDEMETRY_OBSERVABILITY__METRICS_PORT
  value: {{ .Values.observability.metricsPort | quote }}
{{- with .Values.observability.otlpEndpoint }}
- name: TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{- define "tandemetry.apiEnv" -}}
- name: TANDEMETRY_API__HOST
  value: "0.0.0.0"
- name: TANDEMETRY_API__PORT
  value: {{ .Values.serve.port | quote }}
- name: TANDEMETRY_API__TRUSTED_PROXIES
  value: {{ .Values.serve.trustedProxies | quote }}
{{- end -}}

{{- define "tandemetry.env" -}}
{{- $env := fromYamlArray (join "\n" .fixed) -}}
{{- $names := list -}}
{{- range $env }}
{{- $names = append $names .name -}}
{{- end }}
{{- range $name, $value := .extra -}}
{{- if has $name $names -}}
{{- fail (printf "%s is set by the chart: change the chart value that sets it, not env" $name) -}}
{{- end -}}
{{- if and (kindIs "float64" $value) (eq $value (floor $value)) -}}
{{- $value = $value | int64 -}}
{{- end -}}
{{- $env = append $env (dict "name" $name "value" (toString $value)) -}}
{{- end -}}
{{- toYaml $env -}}
{{- end -}}

{{- define "tandemetry.probe" -}}
httpGet:
  path: {{ .path }}
  port: {{ .port }}
initialDelaySeconds: {{ .probes.initialDelaySeconds }}
periodSeconds: {{ .probes.periodSeconds }}
timeoutSeconds: {{ .probes.timeoutSeconds }}
failureThreshold: {{ .probes.failureThreshold }}
{{- end -}}

{{- define "tandemetry.scrapeAnnotations" -}}
prometheus.io/scrape: "true"
prometheus.io/port: {{ .Values.observability.metricsPort | quote }}
prometheus.io/path: /metrics
{{- end -}}

{{- define "tandemetry.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: {{ .runAsUser }}
runAsGroup: {{ .runAsUser }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "tandemetry.containerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{- define "tandemetry.tmpVolume" -}}
- name: tmp
  emptyDir:
    sizeLimit: {{ .Values.tmp.sizeLimit }}
{{- end -}}

{{- define "tandemetry.tmpMount" -}}
- name: tmp
  mountPath: /tmp
{{- end -}}
