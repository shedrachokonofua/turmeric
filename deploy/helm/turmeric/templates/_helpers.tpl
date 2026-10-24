{{- define "turmeric.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $digest := required "image.digest is required" .Values.image.digest -}}
{{- if or (not (regexMatch "^sha256:[a-f0-9]{64}$" $digest)) (contains "@" $repo) (contains ":" (last (splitList "/" $repo))) -}}
{{- fail "image must be an untagged repository and a sha256 digest" -}}
{{- end -}}
{{- printf "%s@%s" $repo $digest -}}
{{- end -}}

{{- define "turmeric.config" -}}
[project]
id = {{ .Values.config.project.id | toJson }}
allowed_origins = {{ .Values.config.project.allowedOrigins | toJson }}
retention_days = {{ .Values.config.project.retentionDays }}
token_ttl_secs = {{ .Values.config.project.tokenTtlSecs }}
edge_config_max_age_secs = {{ .Values.config.project.edgeConfigMaxAgeSecs }}

[project.consent]
mode = {{ .Values.config.project.consent.mode | toJson }}

[project.remote_config]
version = {{ .Values.config.project.remoteConfig.version }}
sample_rate = {{ printf "%.6f" (float64 .Values.config.project.remoteConfig.sampleRate) }}
flush_interval_ms = {{ .Values.config.project.remoteConfig.flushIntervalMs }}
autocapture = {{ .Values.config.project.remoteConfig.autocapture }}
canvas = {{ .Values.config.project.remoteConfig.canvas }}
console = {{ .Values.config.project.remoteConfig.console }}
errors = {{ .Values.config.project.remoteConfig.errors }}
frustration = {{ .Values.config.project.remoteConfig.frustration }}
mask_all_text = {{ .Values.config.project.remoteConfig.maskAllText }}
navigation = {{ .Values.config.project.remoteConfig.navigation }}
network = {{ .Values.config.project.remoteConfig.network }}
network_bodies = {{ .Values.config.project.remoteConfig.networkBodies }}
profiling = {{ .Values.config.project.remoteConfig.profiling }}
replay = {{ .Values.config.project.remoteConfig.replay }}
vitals = {{ .Values.config.project.remoteConfig.vitals }}

[nats]
url = {{ default (printf "nats://%s-nats:4222" .Release.Name) .Values.turmeric.nats.url | toJson }}
stream_replicas = {{ .Values.turmeric.nats.streamReplicas }}

[clickhouse]
url = {{ required "config.clickhouse.url is required" .Values.config.clickhouse.url | toJson }}
user = {{ .Values.config.clickhouse.user | toJson }}

[object_storage]
endpoint = {{ required "objectStorage.endpoint is required" .Values.objectStorage.endpoint | toJson }}
bucket = {{ required "objectStorage.bucket is required" .Values.objectStorage.bucket | toJson }}
region = {{ .Values.objectStorage.region | toJson }}
path_style = {{ .Values.objectStorage.pathStyle }}

[ingest]
listen = "0.0.0.0:8081"

[replay]
max_raw_bytes = {{ .Values.config.replay.maxRawBytes | int }}
max_decompressed_bytes = {{ .Values.config.replay.maxDecompressedBytes | int }}
asset_min_bytes = {{ .Values.config.replay.assetMinBytes | int }}

[api]
listen = "0.0.0.0:8082"
{{- end -}}

{{- define "turmeric.container" -}}
- name: {{ .role }}
  image: {{ include "turmeric.image" .root | quote }}
  args: ["--config", "/etc/turmeric/turmeric.toml", {{ .role | quote }}]
  env:
  {{- $keys := .root.Values.secrets.keys }}
  {{- range $env, $key := dict "TURMERIC_API_TOKEN" $keys.apiToken "TURMERIC_SIGNING_KEYS" $keys.signingKeys "TURMERIC_ACTIVE_KID" $keys.activeKid "TURMERIC_EDGE_CREDENTIALS" $keys.edgeCredentials "TURMERIC_CLICKHOUSE_PASSWORD" $keys.clickhousePassword "TURMERIC_REPLAY_KEKS" $keys.replayKeks "TURMERIC_REPLAY_ACTIVE_KID" $keys.replayActiveKid }}
    - name: {{ $env }}
      valueFrom:
        secretKeyRef:
          name: {{ required "secrets.name is required" $.root.Values.secrets.name | quote }}
          key: {{ $key | quote }}
  {{- end }}
  {{- with required "objectStorage.existingSecret is required" .root.Values.objectStorage.existingSecret }}
    - name: TURMERIC_S3_ACCESS_KEY_ID
      valueFrom:
        secretKeyRef:
          name: {{ . | quote }}
          key: "access-key-id"
    - name: TURMERIC_S3_SECRET_ACCESS_KEY
      valueFrom:
        secretKeyRef:
          name: {{ . | quote }}
          key: "secret-access-key"
  {{- end }}
  {{- with .root.Values.telemetry.otlpEndpoint }}
    - name: OTEL_EXPORTER_OTLP_ENDPOINT
      value: {{ . | quote }}
  {{- end }}
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    allowPrivilegeEscalation: false
    capabilities:
      drop: [ALL]
    seccompProfile:
      type: RuntimeDefault
  resources:
    {{- index .root.Values.turmeric .role "resources" | toYaml | nindent 4 }}
  volumeMounts:
    - name: config
      mountPath: /etc/turmeric
      readOnly: true
  {{- if or (eq .role "ingest") (eq .role "api") }}
  {{- $port := ternary 8081 8082 (eq .role "ingest") }}
  ports:
    - name: http
      containerPort: {{ $port }}
  readinessProbe:
    httpGet:
      path: /healthz
      port: http
  livenessProbe:
    httpGet:
      path: /healthz
      port: http
  {{- end }}
{{- end -}}
