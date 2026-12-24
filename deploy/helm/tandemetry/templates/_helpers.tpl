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
{{- with .Values.image.digest }}@{{ . }}{{ end }}
{{- end -}}

{{- define "tandemetry.secretEnv" -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ .secret | quote }}
      key: {{ .key | quote }}
{{- end -}}

{{- define "tandemetry.caFile" -}}
/etc/tandemetry/ca/{{ . }}/ca.crt
{{- end -}}

{{- define "tandemetry.kafkaSecurity" -}}
{{- $kafka := .Values.kafka -}}
{{- if not (has $kafka.securityProtocol (list "SASL_SSL" "PLAINTEXT")) -}}
{{- fail "kafka.securityProtocol must be SASL_SSL or PLAINTEXT" -}}
{{- end -}}
{{- if not (has $kafka.saslMechanism (list "SCRAM-SHA-512" "SCRAM-SHA-256")) -}}
{{- fail "kafka.saslMechanism must be SCRAM-SHA-512 or SCRAM-SHA-256" -}}
{{- end -}}
{{- if and $kafka.caSecret (eq $kafka.securityProtocol "PLAINTEXT") -}}
{{- fail "kafka.caSecret needs kafka.securityProtocol SASL_SSL" -}}
{{- end -}}
{{- end -}}

{{- define "tandemetry.kafkaUser" -}}
{{- $path := printf "kafka.users.%s" .workload -}}
{{- $user := required (printf "%s is required" $path) (index .root.Values.kafka.users .workload) -}}
{{- $_ := required (printf "%s.username is required" $path) $user.username -}}
{{- $secret := required (printf "%s.passwordSecret is required" $path) $user.passwordSecret -}}
{{- $_ = required (printf "%s.passwordSecret.name is required" $path) $secret.name -}}
{{- $_ = required (printf "%s.passwordSecret.key is required" $path) $secret.key -}}
{{- toJson $user -}}
{{- end -}}

{{- define "tandemetry.kafkaEnv" -}}
{{- include "tandemetry.kafkaSecurity" .root -}}
{{- $kafka := .root.Values.kafka -}}
- name: TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS
  value: {{ $kafka.bootstrapServers | quote }}
- name: TANDEMETRY_KAFKA__RAW_TOPIC
  value: {{ $kafka.topics.raw | quote }}
- name: TANDEMETRY_KAFKA__EVENTS_TOPIC
  value: {{ $kafka.topics.normalized | quote }}
- name: TANDEMETRY_KAFKA__RAW_DEAD_LETTER_TOPIC
  value: {{ $kafka.topics.deadLetters.raw | quote }}
- name: TANDEMETRY_KAFKA__EVENTS_DEAD_LETTER_TOPIC
  value: {{ $kafka.topics.deadLetters.normalized | quote }}
- name: TANDEMETRY_KAFKA__NORMALIZER_GROUP
  value: {{ $kafka.groups.normalize | quote }}
- name: TANDEMETRY_KAFKA__CONSUMER_GROUP
  value: {{ $kafka.groups.consume | quote }}
- name: TANDEMETRY_KAFKA__ATTRIBUTION_GROUP
  value: {{ $kafka.groups.attribute | quote }}
- name: TANDEMETRY_KAFKA__REPLAY_GROUP
  value: {{ $kafka.groups.replay | quote }}
- name: TANDEMETRY_KAFKA__MAX_MESSAGE_BYTES
  value: {{ $kafka.maxMessageBytes | int64 | quote }}
- name: TANDEMETRY_KAFKA__SECURITY_PROTOCOL
  value: {{ $kafka.securityProtocol | quote }}
{{- if eq $kafka.securityProtocol "SASL_SSL" }}
{{- $user := include "tandemetry.kafkaUser" . | fromJson }}
- name: TANDEMETRY_KAFKA__SASL_MECHANISM
  value: {{ $kafka.saslMechanism | quote }}
- name: TANDEMETRY_KAFKA__SASL_USERNAME
  value: {{ $user.username | quote }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_KAFKA__SASL_PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- if $kafka.caSecret }}
- name: TANDEMETRY_KAFKA__CA_FILE
  value: {{ include "tandemetry.caFile" "kafka" | quote }}
{{- end }}
{{- end }}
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
- name: TANDEMETRY_CLICKHOUSE__SECURE
  value: {{ $clickhouse.secure | quote }}
{{- if $clickhouse.caSecret }}
{{- if not $clickhouse.secure }}
{{- fail "clickhouse.caSecret needs clickhouse.secure" }}
{{- end }}
- name: TANDEMETRY_CLICKHOUSE__CA_FILE
  value: {{ include "tandemetry.caFile" "clickhouse" | quote }}
{{- end }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_CLICKHOUSE__PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- end -}}

{{- define "tandemetry.retentionEnv" -}}
- name: TANDEMETRY_RETENTION__EVENTS_DAYS
  value: {{ .Values.clickhouse.eventRetentionDays | quote }}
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
{{- if not (has $postgres.sslMode (list "verify-full" "require" "prefer")) }}
{{- fail "postgres.sslMode must be verify-full, require or prefer" }}
{{- end }}
- name: TANDEMETRY_POSTGRES__SSL_MODE
  value: {{ $postgres.sslMode | quote }}
{{- if $postgres.caSecret }}
{{- if ne $postgres.sslMode "verify-full" }}
{{- fail "postgres.caSecret needs postgres.sslMode verify-full" }}
{{- end }}
- name: TANDEMETRY_POSTGRES__CA_FILE
  value: {{ include "tandemetry.caFile" "postgres" | quote }}
{{- end }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_POSTGRES__PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- end -}}

{{- define "tandemetry.serveStores" -}}
{{- $redis := .Values.redis -}}
{{- if and (kindIs "invalid" $redis.enabled) (gt (int .Values.serve.replicas) 1) -}}
{{- fail "serve.replicas above 1 needs redis.enabled: true shares the API rate limits, false lets each replica allow the full limits" -}}
{{- end -}}
{{- $stores := list "kafka" "clickhouse" "postgres" -}}
{{- if $redis.enabled -}}
{{- $stores = append $stores "redis" -}}
{{- end -}}
{{- toJson $stores -}}
{{- end -}}

{{- define "tandemetry.redisEnv" -}}
{{- $redis := .Values.redis -}}
{{- $user := required "redis.users.serve is required" $redis.users.serve -}}
- name: TANDEMETRY_REDIS__HOST
  value: {{ required "redis.host is required" $redis.host | quote }}
- name: TANDEMETRY_REDIS__PORT
  value: {{ $redis.port | quote }}
- name: TANDEMETRY_REDIS__USERNAME
  value: {{ $user.username | quote }}
- name: TANDEMETRY_REDIS__KEY_PREFIX
  value: {{ $redis.keyPrefix | quote }}
- name: TANDEMETRY_REDIS__SECURE
  value: {{ $redis.secure | quote }}
{{- if $redis.caSecret }}
{{- if not $redis.secure }}
{{- fail "redis.caSecret needs redis.secure" }}
{{- end }}
- name: TANDEMETRY_REDIS__CA_FILE
  value: {{ include "tandemetry.caFile" "redis" | quote }}
{{- end }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_REDIS__PASSWORD" "secret" $user.passwordSecret.name "key" $user.passwordSecret.key) }}
{{- end -}}

{{- define "tandemetry.githubAppEnv" -}}
- name: TANDEMETRY_GITHUB__API_URL
  value: {{ .Values.github.apiUrl | quote }}
- name: TANDEMETRY_GITHUB__VERIFY_APP
  value: {{ .Values.github.verifyApp | quote }}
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

{{- define "tandemetry.slackReportEnv" -}}
{{- $secret := required "slackReport.existingSecret is required" .Values.slackReport.existingSecret -}}
- name: TANDEMETRY_REPORT__API_URL
  value: {{ printf "http://%s-serve:%d" (include "tandemetry.fullname" .) (int .Values.serve.port) | quote }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_REPORT__API_KEY" "secret" $secret "key" "api-key") }}
{{ include "tandemetry.secretEnv" (dict "name" "TANDEMETRY_REPORT__SLACK__WEBHOOK_URL" "secret" $secret "key" "webhook-url") }}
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

{{- define "tandemetry.volumes" -}}
- name: tmp
  emptyDir:
    sizeLimit: {{ .root.Values.tmp.sizeLimit }}
{{- range $store := .stores }}
{{- with (index $.root.Values $store).caSecret }}
- name: {{ $store }}-ca
  secret:
    secretName: {{ . | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end }}
{{- end }}
{{- end -}}

{{- define "tandemetry.volumeMounts" -}}
- name: tmp
  mountPath: /tmp
{{- range $store := .stores }}
{{- if (index $.root.Values $store).caSecret }}
- name: {{ $store }}-ca
  mountPath: {{ include "tandemetry.caFile" $store | dir }}
  readOnly: true
{{- end }}
{{- end }}
{{- end -}}
