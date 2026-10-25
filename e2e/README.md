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
requests under disabled/cookieless policy.

## Deployed Replay Proof

Run `bunx playwright test tests/replay.spec.ts tests/replay-lifecycle.spec.ts`
with the service environment above plus `TURMERIC_S3_ENDPOINT`,
`TURMERIC_S3_BUCKET`, `TURMERIC_S3_REGION`, `TURMERIC_S3_ACCESS_KEY_ID` and
`TURMERIC_S3_SECRET_ACCESS_KEY`. Global setup supplies a fixture-only KEK via
`TURMERIC_REPLAY_KEKS` and `TURMERIC_REPLAY_ACTIVE_KID` to ingest and API;
an explicit environment value takes precedence. These are not deployment keys.

Observed in the CI image at `1517461`: all nine replay scenarios pass against
NATS, ClickHouse, MinIO and Caddy. Nonce and hash/strict-dynamic policies each
restore six initial rrweb events, including the full snapshot, visible text
mutation and input mutation bound to the snapshot's input node ID with the
exact masked value. Plaintext secrets are absent. The immutable gzip worker
loads; `worker-src 'none'` falls back successfully. Lost acknowledgements retry
the original identity. A sealed failed chunk survives reload as sequence zero
and reaches the API after recovery. Navigation delivers the final mutation
using native browser transport with replay interception removed. Session reset
starts a fresh snapshot. Both sessions reference the same extracted stylesheet
asset; deletion makes replay/assets 404 and subsequent upload 410 terminal.
Consent and zero-sampling gates request neither recorder nor worker. The
sampling test changes only `sample_rate` in the real edge-injected response.
Full-body NDJSON reads reject transport truncation and sequence-gap headers.

Measured classic artifacts (bytes; gzip uses `node:zlib.gzipSync`, matching
`sdk/browser/scripts/graph.ts`; SDK acceptance: 529 tests passed):

| Artifact | SHA filename | Raw | Gzip |
| --- | --- | ---: | ---: |
| Startup | `eb329b74e37c7fae.js` | 48,527 | 17,123 |
| Recorder | `27415fd241389e8c.js` | 200,584 | 64,794 |
| Gzip worker | `f1f068e88067e6f3.js` | 241 | 191 |

Recorder plus worker: 200,825 raw / 64,985 gzip bytes, lazy and excluded from
startup. Existing `bun run size` caps pass without adjustment; these are asset
budgets, not full-channel storage/RSS/throughput measurements (item 20).

