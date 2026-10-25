# e2e

End-to-end integration tests for Turmeric using Playwright and Chromium.

## Running locally

Make sure the local dev stack is running, then run `task e2e`:

```bash
task dev:up && task e2e
```

When running Playwright directly after building artifacts and the backend binary:

```bash
cd e2e && bun install --frozen-lockfile && bunx playwright test tests/edge.spec.ts tests/flow.spec.ts
```

## Service requirements and environment variables

The e2e suite tests against real backing services and an edge proxy:
- `TURMERIC_NATS_URL`: NATS JetStream URL (e.g. `nats://127.0.0.1:4222`).
- `TURMERIC_CLICKHOUSE_URL`: ClickHouse HTTP endpoint (e.g. `http://127.0.0.1:8123`).
- `TURMERIC_CADDY_BIN`: Absolute path to a Caddy executable built with the local `edge/caddy` module. Defaults to `$PWD/.caddy/caddy` in `Taskfile.yml`.
- `TURMERIC_REQUIRE_SERVICES=1`: When set, missing NATS, ClickHouse, or Caddy throws an error during global-setup instead of skipping. In CI, this enforces that services run.

## Caddy binary with edge module

Edge integration tests (`tests/edge.spec.ts`) front the harness through real Caddy built with `edge/caddy`:

```bash
mkdir -p .caddy && xcaddy build "$(cd edge/caddy && go list -m -f '{{.Version}}' github.com/caddyserver/caddy/v2)" \
  --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=$PWD/edge/caddy \
  --output .caddy/caddy
```

`task e2e` runs this build automatically if `xcaddy` is found in `$PATH`.

## Skip behavior

- **Missing NATS or ClickHouse**: If `TURMERIC_NATS_URL` or `TURMERIC_CLICKHOUSE_URL` is unset, global-setup skips server launch and sets `TURMERIC_E2E_SKIP=1`. If `TURMERIC_REQUIRE_SERVICES=1`, global-setup throws immediately.
- **Missing Caddy**: If `TURMERIC_CADDY_BIN` is unset or does not point to an existing executable, global-setup sets `TURMERIC_E2E_EDGE_SKIP=1` and `tests/edge.spec.ts` is skipped while `tests/flow.spec.ts` can still run. If `TURMERIC_REQUIRE_SERVICES=1`, global-setup throws immediately.
- `tests/edge.spec.ts` skips when either `TURMERIC_E2E_SKIP=1` or `TURMERIC_E2E_EDGE_SKIP=1` is set.

`e2e/tsconfig.json` includes `fixture/**/*.js`, so `bunx tsc --noEmit -p .` typechecks every harness script under `fixture/`. `fixture/plain/` is HTML only and must contain no turmeric code; a helper JS file added there is covered by that include and must stay free of turmeric as well.

## Isolated Classic Asset Smoke

This exercises the production Rust ingest asset router without backing services:

```bash
(cd sdk/browser && bun install --frozen-lockfile && bun run build)
cargo run -p turmeric-ingest --example sdk-assets
# In another terminal:
cd e2e && bun install --frozen-lockfile
TURMERIC_ASSET_SMOKE=1 bunx playwright test tests/assets.spec.ts
```

Restart the Rust host after rebuilding assets: the catalog is process-lifetime.
Without smoke mode the same tests use the real ingest launched by global setup.
They verify current SHA URLs, GET/HEAD/404, nested documents, cross-origin base,
nonce CSP, auto-bootstrap, rage capture, failed optional loads and no optional
requests under disabled/cookieless policy. Full service delivery and graph-size
budgets remain in the dependent real-service e2e work.

