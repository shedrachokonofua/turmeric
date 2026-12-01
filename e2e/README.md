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

### Multi-project control data path

From the repository root, after building `turmeric`, run:

```bash
TURMERIC_REQUIRE_SERVICES=1 bun run e2e/data-path.ts
```

This never skips: `TURMERIC_DATABASE_URL`, `TURMERIC_NATS_URL` and
`TURMERIC_CLICKHOUSE_URL` must identify real services with migration/provisioning
privileges. `TURMERIC_BIN` optionally overrides the debug binary. It creates a
temporary `[control]` config, starts API/ingest on 18082/18081 and the real worker,
and stops all three on exit. Logs remain in `e2e/logs/data-path-*.log`; the
temporary config is removed. Unique project/org/session IDs isolate rows across
runs; use disposable services because fixture rows and CH users remain.

The scenario creates projects and edge credentials over HTTP, mints bootstrap
tokens from their edge configuration, rejects a cross-signed token, and verifies
event/network routing and exact retention offsets through each project's CH
read-only credentials. It then PUTs a virtual-event definition after the worker
is live and observes the scheduled mirror within 65 seconds, including foreign
user exclusion. It does not expand virtual-event semantics (M5). CI runs it
before the Playwright suite; that suite bootstraps its own database project
(`e2e/project.ts`) and passes Caddy's project UUID and edge credential through
`TURMERIC_E2E_PROJECT_ID` and `TURMERIC_E2E_EDGE_CREDENTIAL`. The Caddyfile
template carries no static project or credential, and no secret is written to
the retained logs.

`control-plane.spec.ts` adds project B on Caddy port 4177. Setup selects the
latest ClickHouse credentials by the two fixture project IDs, ignoring projects
left by the preceding data-path and quota scenarios. Rotation polls `/rotate`
through the advertised edge cache TTL; quota admission reloads the browser with
the current key after the ingest settings cache expires, then asserts HTTP 429
and its persisted warning. The composed test allows five minutes for these
real cache lifetimes.

`cargo test -p turmeric-ingest --test project_services` is a service test, not
part of the Playwright suite. It needs `TURMERIC_DATABASE_URL` and
`TURMERIC_NATS_URL`. The database user must be allowed to `CREATE DATABASE`:
the cache tests create a `turmeric_cache_*` database so an exclusive lock on
`projects` cannot stall other tests on the shared CI database, and they drop
that database when the test finishes, fails during setup, or panics. The CI
service user (`turmeric`, from `initdb -U turmeric`) has that privilege.
Without `TURMERIC_DATABASE_URL` the binary skips unless
`TURMERIC_REQUIRE_SERVICES` is set, in which case the missing database is a
failure. See `.gitlab-ci.yml` (`.services`).

Focused `project_services` and store `dedup` tests cover key lifecycle and
retention cache refresh.

### Quota and metering acceptance

From the repository root, after building `turmeric`, run:

```bash
TURMERIC_REQUIRE_SERVICES=1 bun run e2e/quota-path.ts
```

It requires the data-path services plus `TURMERIC_S3_ENDPOINT`,
`TURMERIC_S3_BUCKET`, `TURMERIC_S3_REGION`, `TURMERIC_S3_ACCESS_KEY_ID` and
`TURMERIC_S3_SECRET_ACCESS_KEY`. A fixture-only replay KEK is set when the
environment does not already provide one. The script starts API, ingest and
worker on 18084/18083 with `[object_storage]`, then stops them. Logs remain in
`e2e/logs/quota-path-*.log`.

One project is capped at ten events, one replay byte, four network body bytes
and zero console records. Ten events land; the eleventh returns 429
`quota_exceeded` with `events_rejected` and leaves exactly ten event rows. A
larger network body is stored without its body and warns
`network_bodies_removed`. A console record is dropped while the exception
stays, warning `console_dropped`. Replay over its cap returns 429
`replay_disabled` and stores no chunk. Each warning is on the HTTP response
and in the ClickHouse `ingestion_warnings` row. Process metrics are not
scraped here. An event dated on the
previous UTC day is accepted. `GET /api/v1/projects/{id}/usage` then returns
those exact daily sums, including the session on its earliest day and zero
replay bytes. CI runs this after `e2e/data-path.ts`.

## Service requirements and environment variables

The e2e suite tests against real backing services and an edge proxy:
- `TURMERIC_DATABASE_URL`: Postgres URL carrying the migration and control tables.
- `TURMERIC_NATS_URL`: NATS JetStream URL (e.g. `nats://127.0.0.1:4222`).
- `TURMERIC_CLICKHOUSE_URL`: ClickHouse HTTP endpoint (e.g. `http://127.0.0.1:8123`).
- `TURMERIC_S3_ENDPOINT`, `TURMERIC_S3_ACCESS_KEY_ID`, `TURMERIC_S3_SECRET_ACCESS_KEY`: object storage used by replay and sourcemaps; the bucket and region come from `turmeric.e2e.toml`.
- `TURMERIC_CADDY_BIN`: Absolute path to a Caddy executable built with the local `edge/caddy` module. Defaults to `$PWD/.caddy/caddy` in `Taskfile.yml`.
- `TURMERIC_REQUIRE_SERVICES=1`: When set, a missing required service environment or Caddy throws during global-setup instead of skipping. In CI, this enforces that services run.

## Caddy binary with edge module

Edge integration tests (`tests/edge.spec.ts`) front the harness through real Caddy built with `edge/caddy`:

```bash
mkdir -p .caddy && xcaddy build "$(cd edge/caddy && go list -m -f '{{.Version}}' github.com/caddyserver/caddy/v2)" \
  --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=$PWD/edge/caddy \
  --output .caddy/caddy
```

`task e2e` runs this build automatically if `xcaddy` is found in `$PATH`.

## Skip behavior

- **Missing services**: If any of `TURMERIC_DATABASE_URL`, `TURMERIC_NATS_URL`, `TURMERIC_CLICKHOUSE_URL`, `TURMERIC_S3_ENDPOINT`, `TURMERIC_S3_ACCESS_KEY_ID` or `TURMERIC_S3_SECRET_ACCESS_KEY` is unset, global-setup skips server launch and sets `TURMERIC_E2E_SKIP=1`. If `TURMERIC_REQUIRE_SERVICES=1`, global-setup throws immediately.
- **Missing Caddy**: If `TURMERIC_CADDY_BIN` is unset or does not point to an existing executable, global-setup sets `TURMERIC_E2E_EDGE_SKIP=1` and `tests/edge.spec.ts` is skipped while `tests/flow.spec.ts` can still run. If `TURMERIC_REQUIRE_SERVICES=1`, global-setup throws immediately.
- `tests/edge.spec.ts` skips when either `TURMERIC_E2E_SKIP=1` or `TURMERIC_E2E_EDGE_SKIP=1` is set.

`tests/control-plane.spec.ts` drives a second project through
`http://127.0.0.1:4177`. Global setup bootstraps that project (its own org,
signing key, edge credential and pinned API token) and `bootstrap
clickhouse-sync --rotate --project <ch_project_id> --manifest <file>` provisions
each project's `turmeric_ro_<ch_project_id>` in turn. The harness starts the
API with the empty `version: 2` document in a private temporary directory (mode
0700; file mode 0600), points `TURMERIC_CLICKHOUSE_READERS` at it, then
atomically replaces the file with the rotated entries; the running API reloads
it before the next project read and restricted reads stay unavailable until a
ready descriptor matches. Teardown removes that directory after the API stops.
Nothing reaches the checkout, a checked-in artifact, the Docker build context
or the retained logs.
`edge/caddy/testdata/Caddyfile.e2e` carries that project's own directive UUID
and credential; 4174, 4176 and 4175 keep the first project's.

`e2e/tsconfig.json` includes `fixture/**/*.js`, so `bunx tsc --noEmit -p .` typechecks every harness script under `fixture/`. `fixture/plain/` is HTML only and must contain no turmeric code; a helper JS file added there is covered by that include and must stay free of turmeric as well.

The CI e2e job typechecks the full harness before running the pipeline contract
tests and Chromium suite. M3 closure additionally requires the original goal
acceptance command, the real-service storage and runtime benchmarks, and a
green post-landing main pipeline; an MR or sandbox result alone is not closure.

Observed closure: main pipeline 8360 at
`211e93e77fdff14455dca5127de177c05cccc630` succeeded with all jobs, including
e2e (39 Chromium scenarios, storage benchmark run
`228752218c8942f4a734a4cbdc11fb58`) and runtime-budget
(<https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/8360>); a `ci_exec`
sandbox at the same head independently passed the full goal acceptance, the
Chromium suite (storage run `d91c43c699dd49689206b82fe2599d6d`) and
`bun run runtime-budget.ts`. Final same-run measurements and limits are
consolidated in `docs/spec.md` section 23 (M3 final acceptance evidence).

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

## Composed Capture Proof

At `8ac343c`, the same command passes all 15 replay/lifecycle Chromium
scenarios with required-services enabled, Caddy, NATS, ClickHouse and MinIO.
The `/capture` upstream fixture contains no SDK: Caddy injects the shipped
classic build. Worker and worker-src-none runs assert redacted 500 fetch
diagnostics with trace IDs, uploaded-map original function/file/line and
fingerprint, missing-map raw fallback, coalesced console occurrence counts,
actual LCP and CLS/INP/LoAF, rage/dead/slow/API-error clicks, merged session
counters and capped session frustration. Repeated pagehide emits one score.
Complete replay NDJSON restores CSS and masked typed input; deletion returns
204 then replay returns 404. Existing retry, lifecycle and deployment tests
remain in place.

Analytics-only retains errors, vitals and frustration without network/replay
or a recorder request. Undecided uses the injected cookieless SDK and produces
no errors/network/replay/frustration; denied consent injects nothing.
A cross-origin base proves effective-destination body/trace privacy and
origin-anchored injected transport. The latter fixes a defect found by this
scenario: relative ingest/renew URLs previously followed the document base.

SDK checks pass: TypeScript, 528 tests, build, wire check and size. Injected
startup is 17,151 gzip bytes (cap 18,357); ESM startup is 18,313 (cap 18,706).
The removed test only copied injected options; browser delivery now covers
the affected endpoint behavior. All 13 ci-config tests pass; CI is unchanged.
This is not full item 20 budget verification or M3 closure.

## Current SDK Graph Budgets

Measured in the CI image at `c042711` with the current manifest, not the
historical filenames in `size-cap.json`; re-verified byte-identical at the
final M3 head `211e93e` in main pipeline 8360 e2e job 39035 (retained
`benchmark-results/sdk` graph and deployed bytes) and in the acceptance
sandbox:

| Graph | Startup gzip | Lazy performance gzip | Recorder + worker gzip |
| --- | ---: | ---: | ---: |
| Classic (`7257411eb1c43cf4.js`) | 17,151 | 16,422 | 64,985 |
| ESM (`turmeric.js` static closure) | 18,313 | 12,088 | 64,442 |

Startup caps remain 18,357 classic and 18,706 ESM: cumulative growth since
the recorded 16,688 / 17,005 baselines is 463 / 1,308 bytes, leaving 1,206 /
393 bytes. These are fixed cumulative ceilings, not per-change allowances.
Recorder plus mandatory worker is capped at 75,000 gzip bytes per format,
leaving 10,015 classic / 10,558 ESM bytes. The worker is unioned into each
recorder graph once; shared startup modules are excluded. Lazy performance
is reported separately and never charged as startup or recorder bytes.

`sdk-budget.spec.ts` executes the shared Bun graph tooling from Playwright's
Node process. It retains the current manifest, graph report, measured classic
and ESM bytes, and deployed classic gzip measurements in
`benchmark-results/sdk`, including reports on budget failure. Asset requests
use the same authentication gate as the deployed application.

The recorder boundary fixture uses a second allowed, authenticated Caddy
origin on port 4176. Its SDK forwards child mutations into the parent's
restored replay. Shadow snapshot/mutation assertions enforce composed masks;
canvas assertions decode emitted PNG pixels to verify CSS-scaled region
masking and exclusion of null-mask frames, rather than just recorder flags.

## R3 Runtime Budgets

After building SDK/UI assets, run `cargo build --release --locked -p turmeric`,
then `cd e2e && bun install --frozen-lockfile && bun run runtime-budget.ts`.
Use the real ClickHouse and S3 environment listed above. The harness starts
its own three local NATS nodes on client ports 4322-4324, route ports 6322-6324,
monitor ports 8322-8324, role ports 8181/8182 and OTLP receiver port 4318.
Do not run overlapping runtime harness instances. `TURMERIC_BIN` can select
another release binary; otherwise `CARGO_TARGET_DIR` is respected.

`budgets.json` owns the workload and unchanged RSS cap, with a 250 ms p99 target
and no throughput floor. `benchmark-results/runtime/report.json` retains both
telemetry modes, successful map warmup, actual exporter activity, RSS samples,
latency samples, ingest CPU normalization and R3 hard-leader-loss evidence.
The `runtime-budget` pipeline job always retains that directory, including
failure logs. See `docs/spec.md` section 23 for observed measurements and limits.

