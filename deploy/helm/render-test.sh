#!/bin/sh
# Run from the repository root; no cluster or YAML parser is required.
failures=0
if ! rendered=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml); then
    printf '%s\n' 'FAIL: example values do not render' >&2
    exit 1
fi
if ! printf '%s\n' "$rendered" | awk '
function fail(message) { print "FAIL: " message; failures++ }
function check(ok, message) { if (!ok) fail(context ": " message) }
function trim(value) { sub(/^[ \t]+/, "", value); sub(/[ \t]+$/, "", value); gsub(/^[\047"]|[\047"]$/, "", value); return value }
function indent(line, copy) { copy = line; sub(/[^ ].*$/, "", copy); return length(copy) }
# Select one YAML subtree, so assertions cannot be satisfied by another resource.
function block(text, key,    lines,n,i,start,depth,result,line) {
    n = split(text, lines, "\n")
    for (i = 1; i <= n; i++) {
        line = lines[i]
        if (!start && trim(line) ~ ("^" key ":[ ]*")) {
            start = 1; depth = indent(line); result = line "\n"; continue
        }
        if (start) {
            if (line !~ /^[ ]*$/ && (indent(line) < depth || (indent(line) == depth && line !~ /^[ ]*- /))) break
            result = result line "\n"
        }
    }
    return result
}
function value(text, key,    lines,n,i,line) {
    n = split(block(text, key), lines, "\n")
    line = lines[1]; sub(/^[ ]*[^:]+:[ ]*/, "", line); return trim(line)
}
function expect(text, key, wanted) { check(value(text, key) == wanted, key " must be " wanted) }
function hook(text, weight) {
    expect(text, "\"?helm.sh/hook\"?", "pre-install,pre-upgrade")
    expect(text, "\"?helm.sh/hook-weight\"?", weight)
    expect(text, "\"?helm.sh/hook-delete-policy\"?", "before-hook-creation,hook-succeeded")
}
function secret_env(container, name, key, secret,    lines,n,i,j,entry,found) {
    n = split(block(container, "env"), lines, "\n"); found = 0
    for (i = 1; i <= n; i++) {
        if (trim(lines[i]) !~ /^- name:/) continue
        entry = lines[i] "\n"
        for (j = i + 1; j <= n && trim(lines[j]) !~ /^- name:/; j++) entry = entry lines[j] "\n"
        if (trim(substr(lines[i], index(lines[i], ":") + 1)) != name) continue
        found++
        expect(block(block(entry, "valueFrom"), "secretKeyRef"), "name", secret)
        expect(block(block(entry, "valueFrom"), "secretKeyRef"), "key", key)
        check(block(entry, "value") == "", "no literal secret value")
    }
    check(found == 1, "exactly one " name " secret environment reference")
}
function plain_env(container, name, wanted,    lines,n,i,j,entry,found) {
    n = split(block(container, "env"), lines, "\n"); found = 0
    for (i = 1; i <= n; i++) {
        if (trim(lines[i]) !~ /^- name:/) continue
        entry = lines[i] "\n"
        for (j = i + 1; j <= n && trim(lines[j]) !~ /^- name:/; j++) entry = entry lines[j] "\n"
        if (trim(substr(lines[i], index(lines[i], ":") + 1)) != name) continue
        found++
        expect(entry, "value", wanted)
        check(block(entry, "valueFrom") == "", "no secret reference for " name)
    }
    check(found == 1, "exactly one " name " environment value")
}
function workload(doc, role,    pod,container,resources,security,volumes,mounts,spread) {
    pod = block(block(doc, "template"), "spec")
    container = block(pod, "containers")
    check(gsub(/\n        - name:/, "&", container) == 1, "exactly one role container")
    expect(container, "image", "example.test/turmeric@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    check(value(container, "args") == "[\"--config\", \"/etc/turmeric/turmeric.toml\", \"" role "\"]", "exact arguments for " role)
    secret_env(container, "TURMERIC_DATABASE_URL", "TURMERIC_DATABASE_URL", "turmeric-control")
    secret_env(container, "TURMERIC_CLICKHOUSE_PASSWORD", "clickhouse-password", "turmeric-secrets")
    check(container !~ /TURMERIC_(API_TOKEN|SIGNING_KEYS|ACTIVE_KID|EDGE_CREDENTIALS)/, "no static project credentials in env")
    secret_env(container, "TURMERIC_S3_ACCESS_KEY_ID", "access-key-id", "turmeric-object-storage")
    secret_env(container, "TURMERIC_S3_SECRET_ACCESS_KEY", "secret-access-key", "turmeric-object-storage")
    secret_env(container, "TURMERIC_REPLAY_KEKS", "replay-keks", "turmeric-secrets")
    secret_env(container, "TURMERIC_REPLAY_ACTIVE_KID", "replay-active-kid", "turmeric-secrets")
    if (role == "migrate") {
        check(container !~ /TURMERIC_NATS_URL/, "migration receives no NATS URL")
    } else {
        secret_env(container, "TURMERIC_NATS_URL", role "-url", "turmeric-nats")
    }
    plain_env(container, "OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector.example.test:4318")
    resources = block(container, "resources")
    expect(block(resources, "requests"), "cpu", "100m")
    expect(block(resources, "requests"), "memory", "128Mi")
    expect(block(resources, "limits"), "cpu", "500m")
    expect(block(resources, "limits"), "memory", "256Mi")
    security = block(container, "securityContext")
    expect(security, "runAsNonRoot", "true")
    expect(security, "runAsUser", "65532")
    expect(block(security, "seccompProfile"), "type", "RuntimeDefault")
    security = block(container, "securityContext")
    expect(security, "allowPrivilegeEscalation", "false")
    check(block(block(security, "capabilities"), "drop") ~ /ALL/, "drop ALL capabilities")
    mounts = block(container, "volumeMounts")
    expect(mounts, "readOnly", "true")
    check(mounts ~ /mountPath: [\047"]?\/etc\/turmeric([\047"]?\n|\/turmeric.toml)/, "configuration mounted under /etc/turmeric")
    spread = block(pod, "topologySpreadConstraints")
    if (role == "api") {
        check(gsub(/- maxSkew:/, "&", spread) == 1, "exactly one spread constraint")
        expect(spread, "- maxSkew", "1")
        expect(spread, "topologyKey", "kubernetes.io/hostname")
        expect(spread, "whenUnsatisfiable", "DoNotSchedule")
        expect(block(block(spread, "labelSelector"), "matchLabels"), "app.kubernetes.io/component", "api")
        expect(spread, "matchLabelKeys", "[pod-template-hash]")
    } else {
        check(spread == "", "only the api role is spread")
    }
    volumes = block(pod, "volumes")
    expect(block(volumes, "configMap"), "name", "test-turmeric-" (role == "migrate" ? "migrate-config" : "config"))
    check(value(mounts, "- name") == value(volumes, "- name"), "configuration volume and mount names match")
    if (role == "api") {
        plain_env(container, "TURMERIC_CLICKHOUSE_READERS", "/etc/turmeric/readers/credentials.json")
        expect(block(volumes, "secret"), "secretName", "turmeric-project-readers")
        check(block(volumes, "items") ~ /key: credentials\.json/, "reader secret key is credentials.json")
        check(block(volumes, "items") ~ /path: credentials\.json/, "reader secret mounts as credentials.json")
        check(mounts ~ /mountPath: [\047"]?\/etc\/turmeric\/readers[\047"]?\n/, "reader manifest mounted read-only")
    } else {
        check(container !~ /TURMERIC_CLICKHOUSE_READERS/, "only the api role receives project readers")
        check(volumes !~ /project-readers/, "only the api role mounts project readers")
    }
    if (role == "ingest" || role == "api") {
        check(block(container, "livenessProbe") ~ /httpGet:/, "HTTP liveness probe")
        check(block(container, "readinessProbe") ~ /httpGet:/, "HTTP readiness probe")
        expect(block(container, "livenessProbe"), "path", "/healthz")
        expect(block(container, "readinessProbe"), "path", "/healthz")
        expect(block(container, "livenessProbe"), "port", "http")
        expect(block(container, "readinessProbe"), "port", "http")
    }
    if (role == "migrate") {
        hook(block(doc, "metadata"), "0")
        expect(block(doc, "spec"), "backoffLimit", "0")
        check(value(block(doc, "spec"), "ttlSecondsAfterFinished") ~ /^[0-9]+$/, "job TTL")
        expect(pod, "restartPolicy", "Never")
    }
}
function document(doc,    kind,name,role,config,spec,security) {
    if (doc !~ /[^ \n]/) return
    kind = value(doc, "kind"); name = value(block(doc, "metadata"), "name")
    context = kind "/" name
    seen[kind "/" name]++
    check(kind != "Secret" && kind != "Cluster" && kind !~ /[Pp]ostgres/, "no managed secret or PostgreSQL resource")
    if ((kind == "Deployment" || kind == "Job") && name ~ /^test-turmeric-/) {
        role = name; sub(/^test-turmeric-/, "", role)
        check(role ~ /^(ingest|worker|api|migrate)$/, "known role")
        workload(doc, role)
        if (kind == "Deployment" && role == "ingest") {
            expect(block(block(doc, "spec"), "strategy"), "type", "Recreate")
        }
    }
    if (kind == "ConfigMap" && name ~ /^test-turmeric-(config|migrate-config)$/) {
        config = block(block(doc, "data"), "turmeric.toml")
        check(config != "", "TOML configuration exists")
        check(config ~ /\n    \[control\]\n/, "control table")
        check(config !~ /\[project\]/, "no static project configuration")
        check(config !~ /database_url/, "control URL omitted from TOML")
        check(config !~ /(api_token|signing_keys|password|access_key_id|secret_access_key)/, "secrets omitted from TOML")
        check(config ~ /\n    endpoint = "http:\/\/rgw\.example\.test:7480"\n/, "object storage endpoint")
        check(config ~ /\n    bucket = "turmeric"\n/, "object storage bucket")
        check(config ~ /\n    region = "us-east-1"\n/, "object storage region")
        check(config ~ /\n    path_style = true\n/, "object storage path style")
        check(config ~ /\n    \[replay\]\n/, "replay caps section")
        check(config ~ /\n    max_raw_bytes = 524288\n/, "replay raw cap")
        check(config ~ /\n    max_decompressed_bytes = 8388608\n/, "replay decompressed cap")
        check(config ~ /\n    asset_min_bytes = 256\n/, "replay asset threshold")
        check(config !~ /(replay_keks|active_kid|TURMERIC_REPLAY)/, "replay KEKs omitted from TOML")
        check(config ~ /stream_replicas[ ]*=[ ]*3/, "stream_replicas is 3")
        check(config ~ /\n    max_bytes = 3221225472\n/, "stream max_bytes is an integer")
        check(config ~ /\n    url = "nats:\/\/test-nats:4222"\n/, "nonsecret in-chart NATS fallback")
        check(config !~ /@/, "no NATS userinfo in TOML")
        check(config !~ /tls:\/\//, "no TLS NATS URL in TOML")
        check(config !~ /(turmeric-nats|ingest-url|worker-url|api-url)/, "NATS Secret reference omitted from TOML")
        configs[name] = config
        if (name == "test-turmeric-migrate-config") {
            expect(block(doc, "metadata"), "\"?helm.sh/hook\"?", "pre-install,pre-upgrade")
            expect(block(doc, "metadata"), "\"?helm.sh/hook-weight\"?", "-5")
            expect(block(doc, "metadata"), "\"?helm.sh/hook-delete-policy\"?", "before-hook-creation")
        }
    }
    if (kind == "PodDisruptionBudget" && name ~ /^test-turmeric-/) {
        check(name == "test-turmeric-api", "only the api role has a disruption budget")
        spec = block(doc, "spec")
        expect(spec, "minAvailable", "1")
        expect(block(block(spec, "selector"), "matchLabels"), "app.kubernetes.io/component", "api")
    }
    if (kind == "StatefulSet" && name == "test-nats") {
        spec = block(doc, "spec")
        expect(spec, "replicas", "3")
        expect(block(spec, "containers"), "image", "nats:2.11-alpine")
        security = block(block(spec, "containers"), "securityContext")
        expect(security, "runAsNonRoot", "true")
        expect(security, "runAsUser", "65532")
        expect(security, "allowPrivilegeEscalation", "false")
        expect(block(security, "seccompProfile"), "type", "RuntimeDefault")
        check(block(block(security, "capabilities"), "drop") ~ /ALL/, "NATS drops ALL capabilities")
        check(block(block(spec, "containers"), "volumeMounts") ~ /mountPath: \/data\n/, "JetStream file volume mounted")
        check(block(spec, "template") ~ /\n      securityContext:\n        fsGroup: 65532\n/, "NATS pod filesystem group")
        expect(block(spec, "volumeClaimTemplates"), "storageClassName", "fast")
        expect(block(spec, "volumeClaimTemplates"), "storage", "20Gi")
    }
    if (kind == "Service" && name ~ /^test-turmeric-(ingest|api)$/) {
        role = name; sub(/^test-turmeric-/, "", role)
        expect(block(block(doc, "spec"), "selector"), "app.kubernetes.io/component", role)
        check(block(doc, "ports") ~ /targetPort:/, "service target port")
    }
    if (kind == "ConfigMap" && name == "test-nats-config") {
        check(doc ~ /"jetstream"[ ]*:/, "JetStream configuration enabled")
        check(doc ~ /"store_dir"[ ]*:[ ]*"\/data"/, "JetStream persistent store directory")
    }
    if (kind == "Ingress") {
        ingressDocs = ingressDocs doc
        ingress++
    }
}
/^---[ ]*$/ { document(doc); doc = ""; next }
{ doc = doc $0 "\n" }
END {
    document(doc)
    count = split("Deployment/test-turmeric-ingest Deployment/test-turmeric-worker Deployment/test-turmeric-api Job/test-turmeric-migrate ConfigMap/test-turmeric-config ConfigMap/test-turmeric-migrate-config StatefulSet/test-nats Service/test-turmeric-ingest Service/test-turmeric-api PodDisruptionBudget/test-turmeric-api", required, " ")
    context = "render"
    for (i = 1; i <= count; i++) check(seen[required[i]] == 1, "exactly one " required[i])
    check(ingress > 0, "ingress exists")
    check(ingressDocs ~ /host: [\047"]?t[.]example[.]test[\047"]?\n/, "ingest ingress host")
    check(ingressDocs ~ /host: [\047"]?turmeric[.]example[.]test[\047"]?\n/, "API ingress host")
    check(ingressDocs ~ /name: test-turmeric-ingest/, "ingest ingress backend")
    check(ingressDocs ~ /name: test-turmeric-api/, "API ingress backend")
    check(configs["test-turmeric-config"] == configs["test-turmeric-migrate-config"], "application and migration TOML are identical")
    if (failures) exit 1
    print "PASS: rendered resource assertions"
}'; then
    failures=$((failures + 1))
fi
# One API replica has nothing to spread, and a budget would block its node
# drain. The NATS subchart keeps its own budget, so match only Turmeric's name.
if ! single=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set turmeric.api.replicas=1); then
    printf '%s\n' 'FAIL: one API replica must render' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$single" | grep -q 'topologySpreadConstraints:'; then
    printf '%s\n' 'FAIL: one API replica must render no spread constraint' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$single" | grep -q '^# Source: turmeric/templates/pdb.yaml$'; then
    printf '%s\n' 'FAIL: one API replica must render no disruption budget' >&2
    failures=$((failures + 1))
fi
if helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set image.digest= >/dev/null 2>&1; then
    printf '%s\n' 'FAIL: rendering without an image digest or tag must fail' >&2
    failures=$((failures + 1))
fi
if ! tagged=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set image.digest= --set image.tag=main --set image.pullPolicy=Always --set turmeric.migrate.initContainer=true); then
    printf '%s\n' 'FAIL: tag + pullPolicy + migrate initContainer must render' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$tagged" | grep -q 'image: "example.test/turmeric:main"'; then
    printf '%s\n' 'FAIL: image.tag=main must render repository:main' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$tagged" | grep -q 'imagePullPolicy: Always'; then
    printf '%s\n' 'FAIL: image.pullPolicy=Always must render imagePullPolicy' >&2
    failures=$((failures + 1))
elif [ "$(printf '%s\n' "$tagged" | grep -c '^ *initContainers:$')" -ne 3 ]; then
    printf '%s\n' 'FAIL: turmeric.migrate.initContainer=true must render an initContainer on all 3 role Deployments' >&2
    failures=$((failures + 1))
fi
if ! empty=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set telemetry.otlpEndpoint=); then
    printf '%s\n' 'FAIL: an empty telemetry endpoint must still render' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$empty" | grep -q 'OTEL_EXPORTER_OTLP_ENDPOINT'; then
    printf '%s\n' 'FAIL: an empty telemetry endpoint must render no OTLP env' >&2
    failures=$((failures + 1))
fi
for override in control.existingSecret= objectStorage.endpoint= objectStorage.bucket= objectStorage.existingSecret= projectReaders.existingSecret=; do
    if helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set "$override" >/dev/null 2>&1; then
        printf '%s\n' "FAIL: rendering with $override must fail" >&2
        failures=$((failures + 1))
    fi
done
# The downgrade fence renders as a config value and rolls the ingest Recreate
# Deployment: its checksum/config annotation must change with it.
if ! printf '%s\n' "$rendered" | grep -q '^ *legacy_probe = true$'; then
    printf '%s\n' 'FAIL: the default render must keep the pre-scoping probe on' >&2
    failures=$((failures + 1))
fi
if ! fenced=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set config.ingest.legacyProbe=false); then
    printf '%s\n' 'FAIL: the downgrade fence must render' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$fenced" | grep -q '^ *legacy_probe = false$'; then
    printf '%s\n' 'FAIL: legacyProbe=false must render legacy_probe = false' >&2
    failures=$((failures + 1))
elif [ "$(printf '%s\n' "$rendered" | grep -m1 'checksum/config:')" = "$(printf '%s\n' "$fenced" | grep -m1 'checksum/config:')" ]; then
    printf '%s\n' 'FAIL: the fence must change the ingest checksum/config annotation' >&2
    failures=$((failures + 1))
fi
# The Recreate rollout is the fence for the upgrade that introduces scoped
# message ids. A deployment past the migration window may roll later upgrades,
# so the value renders a rolling strategy without changing the default.
if ! rolling=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set config.ingest.rolloutStrategy=RollingUpdate); then
    printf '%s\n' 'FAIL: a rolling ingest strategy must render' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$rolling" | grep -q '^ *type: RollingUpdate$'; then
    printf '%s\n' 'FAIL: rolloutStrategy=RollingUpdate must render a rolling ingest strategy' >&2
    failures=$((failures + 1))
fi

for override in turmeric.nats.existingSecret= turmeric.nats.keys.ingest= turmeric.nats.keys.worker= turmeric.nats.keys.api=; do
    if helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set "$override" >/dev/null 2>&1; then
        printf '%s\n' "FAIL: rendering with $override must fail" >&2
        failures=$((failures + 1))
    fi
done
legacy_nats_url='nats://sentinel-user:sentinel-password@nats.example.test:4222'
if legacy=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set-string "turmeric.nats.url=$legacy_nats_url" 2>&1); then
    printf '%s\n' 'FAIL: rendering a legacy turmeric.nats.url must fail' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$legacy" | grep -q 'turmeric.nats.url is no longer accepted'; then
    printf '%s\n' 'FAIL: a legacy NATS URL must fail with the Secret cutover message' >&2
    failures=$((failures + 1))
fi
cutover_nats='nats://external.example.test:4222'
if ! cutover_config=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.cutover=external \
    --set-string "turmeric.nats.cutoverUrl=$cutover_nats" \
    --show-only templates/configmap.yaml); then
    printf '%s\n' 'FAIL: rendering a nonsecret cutover URL' >&2
    failures=$((failures + 1))
elif [ "$(printf '%s\n' "$cutover_config" | grep -F -c "url = \"$cutover_nats\"")" -ne 2 ]; then
    printf '%s\n' 'FAIL: both ConfigMaps must carry the nonsecret cutover URL' >&2
    failures=$((failures + 1))
fi
if cutover_error=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.cutover=external \
    --set-string 'turmeric.nats.cutoverUrl=nats://sentinel-user:sentinel-password@external.example.test:4222' 2>&1); then
    printf '%s\n' 'FAIL: a credential-bearing cutover URL must fail' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$cutover_error" | grep -q 'cutoverUrl must be a credential-free'; then
    printf '%s\n' 'FAIL: a credential-bearing cutover URL must fail clearly' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$cutover_error" | grep -q 'sentinel'; then
    printf '%s\n' 'FAIL: a credential-bearing cutover URL leaked into the error' >&2
    failures=$((failures + 1))
fi
if unset_cutover=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set turmeric.nats.cutover= 2>&1); then
    printf '%s\n' 'FAIL: rendering without turmeric.nats.cutover must fail' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$unset_cutover" | grep -q 'turmeric.nats.cutover must be in-chart or external'; then
    printf '%s\n' 'FAIL: a missing cutover must name the two choices' >&2
    failures=$((failures + 1))
fi
if external_without_url=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set-string turmeric.nats.cutover=external 2>&1); then
    printf '%s\n' 'FAIL: an external cutover without cutoverUrl must fail' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$external_without_url" | grep -q 'cutoverUrl is required when turmeric.nats.cutover is external'; then
    printf '%s\n' 'FAIL: an external cutover must name the missing URL' >&2
    failures=$((failures + 1))
fi
if stray_url=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml --set-string "turmeric.nats.cutoverUrl=$cutover_nats" 2>&1); then
    printf '%s\n' 'FAIL: cutoverUrl without an external cutover must fail' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$stray_url" | grep -q 'cutoverUrl is only used when turmeric.nats.cutover is external'; then
    printf '%s\n' 'FAIL: a stray cutoverUrl must name the external requirement' >&2
    failures=$((failures + 1))
fi
# The chart has no value that carries a NATS URL: the supported path is an
# external Secret. Render a sentinel Secret plus the chart's Secret references,
# then prove the credential values reach only the Secret and never either
# ConfigMap.
sentinel_chart=$(mktemp -d)
trap 'rm -rf "$sentinel_chart"' EXIT
mkdir -p "$sentinel_chart/templates"
cat >"$sentinel_chart/Chart.yaml" <<'EOF'
apiVersion: v2
name: sentinel-secret
version: 0.0.0
EOF
cat >"$sentinel_chart/templates/secret.yaml" <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: {{ required "name is required" .Values.name }}
stringData:
  sentinel-ingest-credential: {{ required "ingest is required" .Values.ingest | quote }}
  sentinel-worker-credential: {{ required "worker is required" .Values.worker | quote }}
  sentinel-api-credential: {{ required "api is required" .Values.api | quote }}
EOF
sentinel_ingest='nats://sentinel-ingest-user:sentinel-ingest-password@nats.example.test:4222'
sentinel_worker='nats://sentinel-worker-user:sentinel-worker-password@nats.example.test:4222'
sentinel_api='nats://sentinel-api-user:sentinel-api-password@nats.example.test:4222'
if ! sentinel_secret=$(helm template sentinel "$sentinel_chart" \
    --set-string name=sentinel-nats-credentials \
    --set-string "ingest=$sentinel_ingest" \
    --set-string "worker=$sentinel_worker" \
    --set-string "api=$sentinel_api"); then
    printf '%s\n' 'FAIL: rendering the sentinel NATS Secret' >&2
    failures=$((failures + 1))
elif ! printf '%s\n' "$sentinel_secret" | grep -q 'sentinel-ingest-password'; then
    printf '%s\n' 'FAIL: the sentinel Secret must contain the credential values' >&2
    failures=$((failures + 1))
fi
if ! sentinel_config=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.existingSecret=sentinel-nats-credentials \
    --set-string turmeric.nats.keys.ingest=sentinel-ingest-credential \
    --set-string turmeric.nats.keys.worker=sentinel-worker-credential \
    --set-string turmeric.nats.keys.api=sentinel-api-credential \
    --show-only templates/configmap.yaml); then
    printf '%s\n' 'FAIL: rendering sentinel NATS Secret references' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$sentinel_config" | grep -q 'sentinel-'; then
    printf '%s\n' 'FAIL: a ConfigMap contains sentinel NATS credentials or references' >&2
    failures=$((failures + 1))
fi
if ! sentinel_deploy=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.existingSecret=sentinel-nats-credentials \
    --set-string turmeric.nats.keys.ingest=sentinel-ingest-credential \
    --set-string turmeric.nats.keys.worker=sentinel-worker-credential \
    --set-string turmeric.nats.keys.api=sentinel-api-credential \
    --show-only templates/deployments.yaml); then
    printf '%s\n' 'FAIL: rendering sentinel NATS Secret references' >&2
    failures=$((failures + 1))
else
    if [ "$(printf '%s\n' "$sentinel_deploy" | grep -c 'name: "sentinel-nats-credentials"')" -ne 3 ]; then
        printf '%s\n' 'FAIL: ingest, worker and api must reference the sentinel NATS Secret' >&2
        failures=$((failures + 1))
    fi
    for key in sentinel-ingest-credential sentinel-worker-credential sentinel-api-credential; do
        if ! printf '%s\n' "$sentinel_deploy" | grep -q "key: \"$key\""; then
            printf '%s\n' "FAIL: missing sentinel NATS key $key" >&2
            failures=$((failures + 1))
        fi
    done
fi
if ! tls_deploy=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.tls.secrets.ingest=turmeric-ingest-nats-tls \
    --set-string turmeric.nats.tls.secrets.worker=turmeric-worker-nats-tls \
    --set-string turmeric.nats.tls.secrets.api=turmeric-api-nats-tls \
    --show-only templates/deployments.yaml); then
    printf '%s\n' 'FAIL: rendering per-role NATS mTLS Secret mounts' >&2
    failures=$((failures + 1))
else
    for secret in turmeric-ingest-nats-tls turmeric-worker-nats-tls turmeric-api-nats-tls; do
        if ! printf '%s\n' "$tls_deploy" | grep -q "secretName: \"$secret\""; then
            printf '%s\n' "FAIL: missing NATS TLS secret mount $secret" >&2
            failures=$((failures + 1))
        fi
    done
    for env in TURMERIC_NATS_CA_FILE TURMERIC_NATS_CLIENT_CERT_FILE TURMERIC_NATS_CLIENT_KEY_FILE; do
        if [ "$(printf '%s\n' "$tls_deploy" | grep -c "name: $env")" -ne 3 ]; then
            printf '%s\n' "FAIL: ingest, worker and api must set $env" >&2
            failures=$((failures + 1))
        fi
    done
fi
if ! tls_migrate=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-string turmeric.nats.tls.secrets.ingest=turmeric-ingest-nats-tls \
    --set-string turmeric.nats.tls.secrets.worker=turmeric-worker-nats-tls \
    --set-string turmeric.nats.tls.secrets.api=turmeric-api-nats-tls \
    --show-only templates/migrate-job.yaml); then
    printf '%s\n' 'FAIL: rendering migrate job with NATS mTLS configured' >&2
    failures=$((failures + 1))
elif printf '%s\n' "$tls_migrate" | grep -q 'TURMERIC_NATS_'; then
    printf '%s\n' 'FAIL: migrate job must not receive NATS TLS env vars' >&2
    failures=$((failures + 1))
fi
if ! edge_deploy=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set config.api.enableEdgeSnapshot=true \
    --set-string config.api.edgeSnapshotJwt.issuer=https://oidc.k8s.example \
    --set-string config.api.edgeSnapshotJwt.subject=system:serviceaccount:turmeric:aether-edge-telemetry \
    --set config.ingest.trustEdgeReceivedAt=true \
    --set-string 'turmeric.api.serviceLabels.istio\.io/use-waypoint=turmeric-waypoint'); then
    printf '%s\n' 'FAIL: rendering edge snapshot / trustEdgeReceivedAt / serviceLabels' >&2
    failures=$((failures + 1))
else
    if [ "$(printf '%s\n' "$edge_deploy" | grep -c 'name: TURMERIC_ENABLE_EDGE_SNAPSHOT')" -ne 1 ]; then
        printf '%s\n' 'FAIL: expected exactly one TURMERIC_ENABLE_EDGE_SNAPSHOT env var' >&2
        failures=$((failures + 1))
    fi
    if [ "$(printf '%s\n' "$edge_deploy" | grep -c 'name: TURMERIC_EDGE_SNAPSHOT_JWT_ISSUER')" -ne 1 ]; then
        printf '%s\n' 'FAIL: expected exactly one TURMERIC_EDGE_SNAPSHOT_JWT_ISSUER env var' >&2
        failures=$((failures + 1))
    fi
    if [ "$(printf '%s\n' "$edge_deploy" | grep -c 'name: TURMERIC_EDGE_SNAPSHOT_JWT_SUBJECT')" -ne 1 ]; then
        printf '%s\n' 'FAIL: expected exactly one TURMERIC_EDGE_SNAPSHOT_JWT_SUBJECT env var' >&2
        failures=$((failures + 1))
    fi
    if [ "$(printf '%s\n' "$edge_deploy" | grep -c 'name: TURMERIC_TRUST_EDGE_RECEIVED_AT')" -ne 1 ]; then
        printf '%s\n' 'FAIL: expected exactly one TURMERIC_TRUST_EDGE_RECEIVED_AT env var' >&2
        failures=$((failures + 1))
    fi
    if ! printf '%s\n' "$edge_deploy" | grep -q 'istio.io/use-waypoint: turmeric-waypoint'; then
        printf '%s\n' 'FAIL: expected istio.io/use-waypoint label on api Service' >&2
        failures=$((failures + 1))
    fi
fi
if ! jwt_config=$(helm template test deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml \
    --set-json 'config.api.jwtIssuers=[{"issuer":"https://gitlab.example.test","audience":"turmeric","kind":"workload","orgs":["seven30"],"defaultRole":"admin","defaultScopes":["projects:read","projects:write"],"boundClaims":{"project_path":["seven30/infra"],"ref_protected":["true"]}}]' \
    --show-only templates/configmap.yaml); then
    printf '%s\n' 'FAIL: rendering jwtIssuers with boundClaims' >&2
    failures=$((failures + 1))
else
    for expected in '[[api.jwt_issuers]]' '[api.jwt_issuers.bound_claims]' '"project_path" = ["seven30/infra"]' '"ref_protected" = ["true"]'; do
        if ! printf '%s\n' "$jwt_config" | grep -F -q "$expected"; then
            printf '%s\n' "FAIL: jwtIssuers config missing $expected" >&2
            failures=$((failures + 1))
        fi
    done
fi
if [ "$failures" -ne 0 ]; then
    exit 1
fi
printf '%s\n' 'PASS: invalid renders are rejected'
