#!/bin/sh
# Bootstrap the dev identity in Postgres and the dev project's ClickHouse
# reader (spec §8.3, §10).
#
# The first run applies migrations, creates the dev organisation, project,
# signing key, edge credential and a platform API token, provisions the
# project's read-only ClickHouse user and writes its mounted reader manifest.
# Re-running is a no-op for identity and reader passwords: `token mint` proves
# the project, its stored origin and its active signing key are usable, routine
# `clickhouse-sync` preserves an existing reader password, and a reader is
# rotated only when the manifest is missing. Secrets stay out of committed
# files; the manifest is gitignored and written with mode 0600.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"

bin=${TURMERIC_BIN:-target/debug/turmeric}
config=${TURMERIC_CONFIG:-deploy/dev/turmeric.toml}
org=${TURMERIC_DEV_ORG:-dev}
project=${TURMERIC_DEV_PROJECT:-dev}
origin=${TURMERIC_DEV_ORIGIN:-http://127.0.0.1:4173}
local_origin=${TURMERIC_DEV_LOCAL_ORIGIN:-http://localhost:4173}
manifest=${TURMERIC_DEV_READERS:-deploy/dev/readers.json}

turmeric() {
    "$bin" --config "$config" "$@"
}

# Migrations are idempotent and also give a missing or unreachable database an
# immediate, precise error before any identity work.
turmeric migrate

ch_project_id=$project
if turmeric token mint --project "$project" --origin "$origin" --session-id dev-seed >/dev/null 2>&1; then
    seeded=1
else
    seeded=0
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
    printed_ch=$(printf '%s\n' "$project_output" | sed -n 's/^ch_project_id=//p')
    if [ -n "$printed_ch" ]; then
        ch_project_id=$printed_ch
    fi

    turmeric bootstrap edge-credential create --project "$project_id" --name dev
    turmeric bootstrap api-token create --org "$org" --actor platform \
        --scopes projects:read,projects:write,events:read,replay:read,replay:shred,sourcemaps:write,members:write,tokens:write,audit:read,metering:read,definition:read,definition:write \
        --role owner
fi

# Routine sync creates a missing reader and covers new tables without touching
# an existing password. It prints a password only for a user created now.
sync_output=$(turmeric bootstrap clickhouse-sync --project "$ch_project_id")
password=$(printf '%s\n' "$sync_output" | sed -n 's/^clickhouse_password=//p' | tail -n 1)
if [ -z "$password" ] && { [ ! -s "$manifest" ] || ! grep -q "\"$ch_project_id\"" "$manifest"; }; then
    # The reader exists but its password is not on disk. Rotation is the only
    # way to recover it; this project alone is affected.
    sync_output=$(turmeric bootstrap clickhouse-sync --rotate --project "$ch_project_id")
    password=$(printf '%s\n' "$sync_output" | sed -n 's/^clickhouse_password=//p' | tail -n 1)
fi
if [ -n "$password" ]; then
    umask 077
    staging="$manifest.new"
    printf '{"projects":{"%s":{"password":"%s"}}}\n' "$ch_project_id" "$password" > "$staging"
    mv "$staging" "$manifest"
    printf 'wrote reader manifest %s; a running API reloads it before the next project read\n' "$manifest"
else
    printf 'reader credentials in %s are unchanged; a running API keeps using them\n' "$manifest"
fi

if [ "$seeded" = 1 ]; then
    printf 'dev seed already applied: project %s and its signing key are usable\n' "$project"
fi
