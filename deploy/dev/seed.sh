#!/bin/sh
# Bootstrap the dev identity in Postgres and the dev project's ClickHouse
# reader (spec §8.3, §10).
#
# The first run applies migrations, creates the dev organisation, project,
# signing key, edge credential and a platform API token, provisions the
# project's read-only ClickHouse user and writes its mounted reader manifest.
# Re-running is a no-op for identity and reader passwords: `token mint` proves
# the project, its stored origin and its active signing key are usable, routine
# `clickhouse-sync` preserves an existing reader password, and a bounded
# `--rotate --project` is used only when an existing reader has no published
# password. Secrets stay out of committed files; the versioned manifest is
# gitignored and written atomically with mode 0600.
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

# `clickhouse-sync --manifest` reads, merges and atomically rewrites the
# versioned document. The producer is the binary that also owns the ClickHouse
# credentials.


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
        --scopes projects:read,projects:write,events:read,replay:read,replay:shred,sourcemaps:write,members:write,tokens:write,audit:read,metering:read,definition:read,definition:write,query:read,query:write,sql:read \
        --role owner
fi

# Routine sync creates a missing reader and covers new tables without touching
# an existing password. It writes the versioned document atomically, so a
# running API reloads it before its next project read. An existing reader whose
# password is not in the document needs a bounded rotation; a retired document
# needs the explicit all-project cutover.
sync_reader() {
    if output=$(turmeric bootstrap clickhouse-sync --project "$ch_project_id" \
        --manifest "$manifest" 2>&1); then
        printf '%s\n' "$output" >&2
    elif printf '%s\n' "$output" | grep -q -- '--cutover'; then
        printf '%s\n' "$output" >&2
        turmeric bootstrap clickhouse-sync --cutover --manifest "$manifest"
    elif printf '%s\n' "$output" | grep -q -- '--rotate --project'; then
        printf '%s\n' "$output" >&2
        turmeric bootstrap clickhouse-sync --rotate --project "$ch_project_id" \
            --manifest "$manifest"
    else
        printf '%s\n' "$output" >&2
        return 1
    fi
}
sync_reader
printf 'reader manifest %s is current; a running API reloads it before the next project read\n' "$manifest"

if [ "$seeded" = 1 ]; then
    printf 'dev seed already applied: project %s and its signing key are usable\n' "$project"
fi
