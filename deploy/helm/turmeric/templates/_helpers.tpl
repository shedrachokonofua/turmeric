{{- define "turmeric.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $digest := .Values.image.digest | default "" -}}
{{- $tag := .Values.image.tag | default "" -}}
{{- if or (contains "@" $repo) (contains ":" (last (splitList "/" $repo))) -}}
{{- fail "image.repository must be an untagged repository" -}}
{{- end -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[a-f0-9]{64}$" $digest) -}}
{{- fail "image.digest must be a sha256 digest" -}}
{{- end -}}
{{- printf "%s@%s" $repo $digest -}}
{{- else if $tag -}}
{{- if not (regexMatch "^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$" $tag) -}}
{{- fail "image.tag must be a valid OCI tag" -}}
{{- end -}}
{{- printf "%s:%s" $repo $tag -}}
{{- else -}}
{{- fail "image.digest or image.tag is required" -}}
{{- end -}}
{{- end -}}

{{- define "turmeric.config" -}}
{{- if hasKey .Values.turmeric.nats "url" }}
{{- fail "turmeric.nats.url is no longer accepted: store each role's NATS connection URL in the aether-owned Secret named by turmeric.nats.existingSecret (keys turmeric.nats.keys.ingest, .worker and .api). When the previous release published to an external broker, set turmeric.nats.cutoverUrl to that broker's credential-free URL; otherwise set turmeric.nats.cutover to in-chart" }}
{{- end }}
{{- $cutover := .Values.turmeric.nats.cutover | default "" }}
{{- if and (ne $cutover "in-chart") (ne $cutover "external") }}
{{- fail "turmeric.nats.cutover must be in-chart or external: in-chart keeps the in-chart service URL for a restarted pre-upgrade pod, and external requires cutoverUrl so that pod keeps publishing to the previous external broker instead of stranding accepted batches on the in-chart one" }}
{{- end }}
{{- $fallback := printf "nats://%s-nats:4222" .Release.Name }}
{{- if eq $cutover "external" }}
{{- with .Values.turmeric.nats.cutoverUrl }}
{{- if not (regexMatch "^(nats|tls)://[^@/?#[:space:]]+$" .) }}
{{- fail "turmeric.nats.cutoverUrl must be a credential-free nats:// or tls:// URL with no path, query or fragment" }}
{{- end }}
{{- $fallback = . }}
{{- else }}
{{- fail "turmeric.nats.cutoverUrl is required when turmeric.nats.cutover is external: a restarted pre-upgrade pod re-reads this ConfigMap and would otherwise publish to the in-chart broker while workers still consume the external one. If the old broker requires credentials, the nonsecret fallback cannot carry them; stop the old replicas before the upgrade instead" }}
{{- end }}
{{- else if .Values.turmeric.nats.cutoverUrl }}
{{- fail "turmeric.nats.cutoverUrl is only used when turmeric.nats.cutover is external" }}
{{- end }}
[control]

[nats]
# Nonsecret fallback for pre-upgrade pods. New pods override it with
# TURMERIC_NATS_URL from the aether-owned Secret.
url = {{ $fallback | toJson }}
stream_replicas = {{ .Values.turmeric.nats.streamReplicas }}
max_bytes = {{ .Values.turmeric.nats.maxBytes | int }}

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
# Not piped through `default`: an explicit false must stay false.
legacy_probe = {{ .Values.config.ingest.legacyProbe }}

[replay]
max_raw_bytes = {{ .Values.config.replay.maxRawBytes | int }}
max_decompressed_bytes = {{ .Values.config.replay.maxDecompressedBytes | int }}
asset_min_bytes = {{ .Values.config.replay.assetMinBytes | int }}

[api]
listen = "0.0.0.0:8082"
[api.agent_runtime]
kind = {{ .Values.config.api.agentRuntime.kind | quote }}
{{- if eq .Values.config.api.agentRuntime.kind "daimyo" }}
[api.agent_runtime.daimyo]
{{- with .Values.config.api.agentRuntime.daimyo }}
endpoint = {{ required "Daimyo endpoint required" .endpoint | toJson }}
org = {{ .org | toJson }}
project = {{ .project | toJson }}
operation = {{ .operation | toJson }}
agent = {{ .agent | toJson }}
timeout_secs = {{ .timeoutSeconds | int }}
{{- end }}
{{- end }}
{{- if and .Values.config.api .Values.config.api.jwtIssuers }}
{{- range .Values.config.api.jwtIssuers }}

[[api.jwt_issuers]]
issuer = {{ required "config.api.jwtIssuers[].issuer is required" .issuer | toJson }}
audience = {{ required "config.api.jwtIssuers[].audience is required" .audience | toJson }}
kind = {{ required "config.api.jwtIssuers[].kind is required" .kind | toJson }}
{{- with .clients }}
clients = {{ . | toJson }}
{{- end }}
{{- with .catalogServiceAccounts }}
catalog_service_accounts = {{ . | toJson }}
{{- end }}
{{- with .orgs }}
orgs = {{ . | toJson }}
{{- end }}
{{- with .defaultRole }}
default_role = {{ . | toJson }}
{{- end }}
{{- with .defaultScopes }}
default_scopes = {{ . | toJson }}
{{- end }}
{{- with .boundClaims }}
{{- $bound := . }}

[api.jwt_issuers.bound_claims]
{{- range $claim := keys $bound | sortAlpha }}
{{ $claim | toJson }} = {{ index $bound $claim | toJson }}
{{- end }}
{{- end }}
{{- range $agent, $grant := .agentGrants }}

[api.jwt_issuers.agent_grants.{{ $agent | toJson }}]
role = {{ required "config.api.jwtIssuers[].agentGrants[].role is required" $grant.role | toJson }}
{{- with $grant.scopes }}
scopes = {{ . | toJson }}
{{- end }}
{{- with $grant.orgs }}
orgs = {{ . | toJson }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "turmeric.container" -}}
- name: {{ .role }}
  image: {{ include "turmeric.image" .root | quote }}
  {{- with .root.Values.image.pullPolicy }}
  imagePullPolicy: {{ . }}
  {{- end }}
  args: ["--config", "/etc/turmeric/turmeric.toml", {{ .role | quote }}]
  env:
  {{- $keys := .root.Values.secrets.keys }}
  {{- range $env, $key := dict "TURMERIC_CLICKHOUSE_PASSWORD" $keys.clickhousePassword "TURMERIC_REPLAY_KEKS" $keys.replayKeks "TURMERIC_REPLAY_ACTIVE_KID" $keys.replayActiveKid }}
    - name: {{ $env }}
      valueFrom:
        secretKeyRef:
          name: {{ required "secrets.name is required" $.root.Values.secrets.name | quote }}
          key: {{ $key | quote }}
  {{- end }}
  {{- with required "control.existingSecret is required" .root.Values.control.existingSecret }}
    - name: TURMERIC_DATABASE_URL
      valueFrom:
        secretKeyRef:
          name: {{ . | quote }}
          key: "TURMERIC_DATABASE_URL"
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
  {{- if ne .role "migrate" }}
  {{- $natsSecret := required (printf "turmeric.nats.existingSecret is required for the %s role: create the aether-owned Secret holding one NATS connection URL per role" .role) .root.Values.turmeric.nats.existingSecret }}
  {{- $natsKey := required (printf "turmeric.nats.keys.%s is required: name the Secret key holding the %s NATS connection URL" .role .role) (index .root.Values.turmeric.nats.keys .role) }}
    - name: TURMERIC_NATS_URL
      valueFrom:
        secretKeyRef:
          name: {{ $natsSecret | quote }}
          key: {{ $natsKey | quote }}
  {{- $natsTls := .root.Values.turmeric.nats.tls | default dict }}
  {{- $natsTlsSecrets := $natsTls.secrets | default dict }}
  {{- $natsTlsSecret := index $natsTlsSecrets .role | default "" }}
  {{- if $natsTlsSecret }}
    - name: TURMERIC_NATS_CA_FILE
      value: {{ printf "/etc/turmeric/nats-tls/%s" ($natsTls.caKey | default "ca.crt") | quote }}
    - name: TURMERIC_NATS_CLIENT_CERT_FILE
      value: {{ printf "/etc/turmeric/nats-tls/%s" ($natsTls.certKey | default "tls.crt") | quote }}
    - name: TURMERIC_NATS_CLIENT_KEY_FILE
      value: {{ printf "/etc/turmeric/nats-tls/%s" ($natsTls.keyKey | default "tls.key") | quote }}
  {{- end }}
  {{- end }}
  {{- if eq .role "api" }}
  {{- $readers := required "projectReaders.existingSecret is required" .root.Values.projectReaders.existingSecret }}
    {{- if eq .root.Values.config.api.agentRuntime.kind "daimyo" }}
    {{- with .root.Values.config.api.agentRuntime.daimyo.oauthUrl }}
    - name: TURMERIC_DAIMYO_OAUTH_URL
      value: {{ . | quote }}
    {{- end }}
    - name: TURMERIC_DAIMYO_TOKEN
      valueFrom:
        secretKeyRef:
          name: {{ required "Daimyo token secret required" .root.Values.config.api.agentRuntime.daimyo.existingSecret }}
          key: token
    {{- end }}
    {{- with .root.Values.config.api.signals }}
    {{- if .url }}
    - name: TURMERIC_SIGNAL_URL
      value: {{ .url | quote }}
    - name: TURMERIC_SIGNAL_KEY
      valueFrom:
        secretKeyRef:
          name: {{ required "Signal secret required" .existingSecret }}
          key: key
    {{- end }}
    {{- end }}
    - name: TURMERIC_CLICKHOUSE_READERS
      value: /etc/turmeric/readers/credentials.json
    {{- if .root.Values.config.api.enableEdgeSnapshot }}
    {{- $snapJwt := .root.Values.config.api.edgeSnapshotJwt | default dict }}
    - name: TURMERIC_ENABLE_EDGE_SNAPSHOT
      value: "1"
    - name: TURMERIC_EDGE_SNAPSHOT_JWT_ISSUER
      value: {{ required "config.api.edgeSnapshotJwt.issuer is required when config.api.enableEdgeSnapshot is true" $snapJwt.issuer | quote }}
    - name: TURMERIC_EDGE_SNAPSHOT_JWT_AUDIENCE
      value: {{ default "turmeric-edge-snapshot" $snapJwt.audience | quote }}
    - name: TURMERIC_EDGE_SNAPSHOT_JWT_SUBJECT
      value: {{ required "config.api.edgeSnapshotJwt.subject is required when config.api.enableEdgeSnapshot is true" $snapJwt.subject | quote }}
    {{- end }}
  {{- end }}
  {{- if and (eq .role "ingest") .root.Values.config.ingest.trustEdgeReceivedAt }}
    - name: TURMERIC_TRUST_EDGE_RECEIVED_AT
      value: "1"
  {{- end }}
  {{- with .root.Values.telemetry.otlpEndpoint }}
    - name: OTEL_EXPORTER_OTLP_ENDPOINT
      value: {{ . | quote }}
  {{- end }}
  {{- if and (eq .role "api") .root.Values.oidc .root.Values.oidc.existingSecret }}
  envFrom:
    - secretRef:
        name: {{ .root.Values.oidc.existingSecret | quote }}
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
  {{- if eq .role "api" }}
  {{- $readers := required "projectReaders.existingSecret is required" .root.Values.projectReaders.existingSecret }}
    - name: project-readers
      mountPath: /etc/turmeric/readers
      readOnly: true
  {{- end }}
  {{- if ne .role "migrate" }}
  {{- $natsTls := .root.Values.turmeric.nats.tls | default dict }}
  {{- $natsTlsSecrets := $natsTls.secrets | default dict }}
  {{- $natsTlsSecret := index $natsTlsSecrets .role | default "" }}
  {{- if $natsTlsSecret }}
    - name: nats-tls
      mountPath: /etc/turmeric/nats-tls
      readOnly: true
  {{- end }}
  {{- end }}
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
