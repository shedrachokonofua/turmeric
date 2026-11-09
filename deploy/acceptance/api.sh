#!/usr/bin/env bash
# Full HTTP acceptance for the control plane and the scoped legacy read routes.
#
# Needs a running `turmeric api` with [control] and object storage, plus the
# `turmeric` binary configured against the same database (for the platform
# bootstrap token), curl and node. The API loads one project-reader manifest
# (`clickhouse.readers`) that must already exist when it starts;
# `{"projects":{}}` is valid. TURMERIC_READERS names that file. Each project
# this run creates has its reader provisioned with `bootstrap clickhouse-sync`,
# and its password is merged into the file before the first project read; the
# API reloads it. Project reads never use the writer credentials.
#
#   TURMERIC_API_URL=http://127.0.0.1:8082 \
#   TURMERIC_CONFIG=/path/turmeric.toml \
#   TURMERIC_READERS=/path/readers.json \
#   TURMERIC_BIN=target/debug/turmeric deploy/acceptance/api.sh
set -euo pipefail

api=${TURMERIC_API_URL:-http://127.0.0.1:8082}
bin=${TURMERIC_BIN:-turmeric}
config=${TURMERIC_CONFIG:-turmeric.toml}
readers=${TURMERIC_READERS:?set TURMERIC_READERS to the manifest file the API loads}
suffix="$(date +%s)-$$"
resp="$(mktemp)"
trap 'rm -f "$resp"' EXIT

jget() {
  node -e '
    const fs = require("fs");
    let value = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
    for (const key of process.argv.slice(2)) value = value[key];
    process.stdout.write(typeof value === "string" ? value : JSON.stringify(value));
  ' "$resp" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  cat "$resp" >&2
  exit 1
}

http() {
  local method=$1 path=$2 token=$3
  if [ "$#" -ge 4 ]; then
    curl -sS -o "$resp" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      --data-binary "$4" "$api$path"
  else
    curl -sS -o "$resp" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" "$api$path"
  fi
}

expect() {
  local label=$1 want=$2 got=$3
  [ "$got" = "$want" ] || fail "$label expected $want, got $got"
  echo "ok $label ($got)"
}

bootstrap() {
  "$bin" --config "$config" bootstrap "$@"
}

# Provisions one project's reader and merges its password into the manifest the
# API loads. `clickhouse-sync` prints a password only for a user it creates, so
# a project whose reader already existed fails here rather than reusing a
# password this script never saw.
publish_reader() {
  local ch_project=$1 out password
  out=$(bootstrap clickhouse-sync --project "$ch_project")
  password=$(printf '%s\n' "$out" | sed -n 's/^clickhouse_password=//p' | tail -n 1)
  [ -n "$password" ] || fail "clickhouse-sync printed no password for $ch_project"
  READER_CH_PROJECT=$ch_project READER_PASSWORD=$password node -e '
    const fs = require("fs");
    const path = process.argv[1];
    let document = { projects: {} };
    try {
      document = JSON.parse(fs.readFileSync(path, "utf8"));
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    document.projects[process.env.READER_CH_PROJECT] = { password: process.env.READER_PASSWORD };
    const staging = `${path}.${process.pid}.tmp`;
    fs.writeFileSync(staging, JSON.stringify(document) + "\n", { mode: 0o600 });
    fs.renameSync(staging, path);
  ' "$readers"
  echo "ok reader provisioned for $ch_project"
}

org_a_slug="acceptance-a-$suffix"
org_b_slug="acceptance-b-$suffix"
org_a_id=$(bootstrap org create --slug "$org_a_slug" --name "Acceptance A" |
  sed -n 's/^org_id=//p')
[ -n "$org_a_id" ] || fail "bootstrap org create printed no id"
platform=$(bootstrap api-token create --org "$org_a_slug" --actor platform \
  --scopes projects:read,projects:write,events:read,replay:read,replay:shred,sourcemaps:write,members:write,tokens:write,audit:read,metering:read,definition:read,definition:write,query:read,query:write,sql:read \
  --role owner | sed -n 's/^token=//p')
[ -n "$platform" ] || fail "bootstrap api-token create printed no token"
echo "ok bootstrap platform token"

expect "create second org" 201 \
  "$(http POST /api/v1/orgs "$platform" "{\"slug\":\"$org_b_slug\",\"name\":\"Acceptance B\"}")"
org_b_id=$(jget id)

expect "create project A" 201 "$(http POST "/api/v1/orgs/$org_a_id/projects" "$platform" \
  "{\"slug\":\"acceptance-a\",\"name\":\"A\",\"ch_project_id\":\"acceptance-a-ch-$suffix\",\"origins\":[\"https://acceptance-a.test\"]}")"
project_a_id=$(jget project id)
ch_a=$(jget project ch_project_id)
expect "create project B" 201 "$(http POST "/api/v1/orgs/$org_b_id/projects" "$platform" \
  "{\"slug\":\"acceptance-b\",\"name\":\"B\",\"ch_project_id\":\"acceptance-b-ch-$suffix\",\"origins\":[\"https://acceptance-b.test\"]}")"
project_b_id=$(jget project id)
ch_b=$(jget project ch_project_id)
publish_reader "$ch_a"
publish_reader "$ch_b"

expect "add viewer" 201 "$(http POST "/api/v1/orgs/$org_a_id/members" "$platform" \
  '{"user_id":"acceptance-viewer","email":"acceptance-viewer@example.test","role":"viewer"}')"
viewer_id=$(jget id)
expect "add writer" 201 "$(http POST "/api/v1/orgs/$org_a_id/members" "$platform" \
  '{"user_id":"acceptance-writer","email":"acceptance-writer@example.test","role":"member"}')"
writer_id=$(jget id)

expect "create edge credential" 201 \
  "$(http POST "/api/v1/projects/$project_a_id/edge-credentials" "$platform" '{"name":"acceptance"}')"
edge_secret=$(jget secret)

edge_config() {
  curl -sS -o "$resp" -w '%{http_code}' -H "Authorization: Bearer $edge_secret" \
    -H "X-Turmeric-Project: $project_a_id" "$api/api/v1/edge/config"
}
expect "edge-config before rotation" 200 "$(edge_config)"
kid_before=$(jget signing_key kid)
expect "rotate signing key" 201 \
  "$(http POST "/api/v1/projects/$project_a_id/signing-keys:rotate" "$platform")"
rotated_kid=$(jget kid)
[ "$kid_before" != "$rotated_kid" ] || fail "signing key did not rotate"
expect "edge-config after rotation" 200 "$(edge_config)"
[ "$(jget signing_key kid)" = "$rotated_kid" ] || fail "edge-config did not serve the rotated key"
echo "ok edge-config serves the rotated signing key"

issue() {
  http POST "/api/v1/orgs/$org_a_id/api-tokens" "$platform" "$1"
}

expect "issue member token" 201 "$(issue "{\"actor\":{\"type\":\"member\",\"id\":\"$writer_id\"},\"scopes\":[\"projects:read\",\"events:read\",\"replay:read\",\"replay:shred\",\"sourcemaps:write\"],\"min_role\":\"member\",\"project\":\"$project_a_id\"}")"
member_token=$(jget plaintext)
member_token_id=$(jget id)
expect "issue replay-read token" 201 "$(issue "{\"actor\":{\"type\":\"member\",\"id\":\"$writer_id\"},\"scopes\":[\"replay:read\"],\"min_role\":\"member\",\"project\":\"$project_a_id\"}")"
replay_read_token=$(jget plaintext)
expect "issue org-scoped events token" 201 "$(issue "{\"actor\":{\"type\":\"member\",\"id\":\"$writer_id\"},\"scopes\":[\"events:read\"],\"min_role\":\"member\"}")"
org_events_token=$(jget plaintext)
expect "issue viewer token" 201 "$(issue "{\"actor\":{\"type\":\"member\",\"id\":\"$viewer_id\"},\"scopes\":[\"projects:read\",\"projects:write\"],\"min_role\":\"viewer\",\"project\":\"$project_a_id\"}")"
viewer_token=$(jget plaintext)
expect "issue viewer sourcemap token" 201 "$(issue "{\"actor\":{\"type\":\"member\",\"id\":\"$viewer_id\"},\"scopes\":[\"sourcemaps:write\"],\"min_role\":\"viewer\",\"project\":\"$project_a_id\"}")"
viewer_maps_token=$(jget plaintext)

expect "member token project read" 200 "$(http GET "/api/v1/projects/$project_a_id" "$member_token")"
expect "cross-org project is 404" 404 "$(http GET "/api/v1/projects/$project_b_id" "$member_token")"
expect "viewer write is 403" 403 "$(http PATCH "/api/v1/projects/$project_a_id" "$viewer_token" '{"name":"Denied"}')"

expect "scoped events default to the pinned project" 200 "$(http GET /api/v1/events "$member_token")"
expect "scoped events accept the pinned project" 200 "$(http GET "/api/v1/events?project=$ch_a" "$member_token")"
expect "scoped events reject a foreign project" 404 "$(http GET "/api/v1/events?project=$ch_b" "$member_token")"
expect "org-scoped events need a project" 400 "$(http GET /api/v1/events "$org_events_token")"
expect "org-scoped events accept a project" 200 "$(http GET "/api/v1/events?project=$ch_a" "$org_events_token")"
expect "scoped counts bind the project" 200 "$(http GET "/api/v1/events/counts?project=$ch_a" "$member_token")"

session="acceptance-$suffix"
expect "replay read cannot shred" 403 \
  "$(http DELETE "/api/v1/projects/$ch_a/sessions/$session/replay" "$replay_read_token")"
expect "replay shred succeeds" 204 \
  "$(http DELETE "/api/v1/projects/$ch_a/sessions/$session/replay" "$member_token")"

expect "cross-org replay is 404" 404 \
  "$(http DELETE "/api/v1/projects/$ch_b/sessions/$session/replay" "$member_token")"

expect "viewer cannot write sourcemaps" 403 \
  "$(http PUT "/api/v1/projects/$ch_a/releases/acceptance/sourcemaps/assets/app.js.map" "$viewer_maps_token" 'viewer')"
expect "sourcemap upload" 204 \
  "$(http PUT "/api/v1/projects/$ch_a/releases/acceptance/sourcemaps/assets/app.js.map" "$member_token" 'map')"
expect "sourcemap list" 200 \
  "$(http GET "/api/v1/projects/$ch_a/releases/acceptance/sourcemaps" "$member_token")"
jget 0 path | grep -qx 'assets/app.js.map' || fail "sourcemap list is missing the upload"
expect "sourcemap delete" 204 \
  "$(http DELETE "/api/v1/projects/$ch_a/releases/acceptance/sourcemaps/assets/app.js.map" "$member_token")"

expect "audit includes object mutations" 200 \
  "$(http GET "/api/v1/orgs/$org_a_id/audit?project=$project_a_id" "$platform")"
for action in replay.shred sourcemap.put sourcemap.delete; do
  grep -q "\"$action\"" "$resp" || fail "audit is missing $action"
done
echo "ok audit covers replay shred and sourcemap mutations"

expect "revoke member token" 204 \
  "$(http DELETE "/api/v1/orgs/$org_a_id/api-tokens/$member_token_id" "$platform")"
expect "revoked token is 401" 401 "$(http GET "/api/v1/projects/$project_a_id" "$member_token")"

echo "acceptance passed: $org_a_slug / $org_b_slug"
