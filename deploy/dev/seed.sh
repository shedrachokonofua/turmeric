#!/bin/sh
# Bootstrap the dev identity in Postgres (spec §8.3, §10).
#
# The first run applies migrations, creates the dev organisation, project,
# signing key, edge credential and a platform API token. Re-running is a
# no-op: `token mint` proves the project, its stored origin and its active
# signing key are usable before anything is created, so no second credential
# or token appears. Secrets are printed once, to stdout, as in every bootstrap
# command; keep them out of committed files.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"

bin=${TURMERIC_BIN:-target/debug/turmeric}
config=${TURMERIC_CONFIG:-deploy/dev/turmeric.toml}
org=${TURMERIC_DEV_ORG:-dev}
project=${TURMERIC_DEV_PROJECT:-dev}
origin=${TURMERIC_DEV_ORIGIN:-http://127.0.0.1:4173}
local_origin=${TURMERIC_DEV_LOCAL_ORIGIN:-http://localhost:4173}

turmeric() {
    "$bin" --config "$config" "$@"
}

# Migrations are idempotent and also give a missing or unreachable database an
# immediate, precise error before any identity work.
turmeric migrate

# A repeat run must not touch the rows. A token mint reads the project, its
# origins and the active key from the database; success means the seed is
# already usable as-is.
if turmeric token mint --project "$project" --origin "$origin" --session-id dev-seed >/dev/null 2>&1; then
    printf 'dev seed already applied: project %s and its signing key are usable\n' "$project"
    exit 0
fi

if org_output=$(turmeric bootstrap org create --slug "$org" --name "Dev" 2>/dev/null); then
    printf '%s\n' "$org_output"
else
    printf 'organisation %s already exists\n' "$org"
fi

project_output=$(turmeric bootstrap project create --org "$org" --slug "$project" \
    --name "Dev" --origin "$origin" --origin "$local_origin")
printf '%s\n' "$project_output"
project_id=$(printf '%s\n' "$project_output" | sed -n 's/^project_id=//p')
if [ -z "$project_id" ]; then
    printf '%s\n' 'bootstrap project create printed no project_id' >&2
    exit 1
fi

turmeric bootstrap edge-credential create --project "$project_id" --name dev
turmeric bootstrap api-token create --org "$org" --actor platform \
    --scopes projects:read,projects:write,events:read,replay:read,replay:shred,sourcemaps:write,members:write,tokens:write,audit:read,metering:read,definition:read,definition:write \
    --role owner
