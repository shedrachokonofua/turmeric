# Field guide

Remedies for failures that keep coming back. Each entry is a path or command
in this repository, not general advice. The offline Rust toolchain check stays
in `AGENTS.md`; do not copy it here with different wording.

## Formatting and `--locked` failures

The writer container has no `cargo`. Builds and tests run in the pinned CI
image through Cicada's `ci_exec` tool, as `AGENTS.md` describes: push the
commit first, then run the command against that head.

Before a full service or e2e pipeline, run in that image:

```sh
cargo fmt --all
cargo fmt --all --check
cargo metadata --locked --no-deps --format-version 1
cargo clippy --workspace --all-targets --locked -- -D warnings
```

`cargo fmt --all` writes the fix; `--check` is what CI fails on. Do both.

After a change to a manifest dependency, resolve and update `Cargo.lock` in
that same MR and commit the lockfile `cargo` wrote. Then rerun the locked
commands above. Do not hand-edit `Cargo.lock`.

Pipeline [9402](https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/9402)
failed on fmt/clippy. Pipeline
[9360](https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/9360) failed because
the lockfile was not updated with the manifest.

## Service-test evidence

A service test that returns early when its URL is unset is an intentional
local skip, not a passed integration run. Do not report that skip as green.

CI and any live-service verification set `TURMERIC_REQUIRE_SERVICES=1` plus
the service URLs in `AGENTS.md`: `TURMERIC_DATABASE_URL`, `TURMERIC_NATS_URL`,
`TURMERIC_CLICKHOUSE_URL`, `TURMERIC_S3_ENDPOINT`, `TURMERIC_S3_BUCKET`,
`TURMERIC_S3_REGION`, `TURMERIC_S3_ACCESS_KEY_ID` and
`TURMERIC_S3_SECRET_ACCESS_KEY`. With the strict flag set, the existing guards
fail instead of returning. Those guards already enforce strict mode, so a
blanket skip lint is not warranted.

## TTL and day-boundary tests

Temporal correctness (expiry, UTC day rollover, cache TTL) uses a controlled
clock or a cache constructed with the TTL under test. A live database lock
test is for single-flight and pool behavior: a blocked Postgres query, one
in-flight lookup, waiters sharing it. Do not use a short sleep against the
shared CI database to prove both.

`project_keys_origins_and_ttl` in
`crates/turmeric-ingest/tests/project_services.rs` already splits this. Long-lived
snapshot assertions use `ProjectCache::with_ttl(..., Duration::from_secs(3600))`.
Expiry after rotation, origin change and negative-cache fill uses a separate
cache with `Duration::from_millis(100)`. Do not fold those back together.

The ingest quota evaluator's day boundaries are `TestClock` in
`crates/turmeric-ingest/tests/quota.rs`, not wall-clock sleeps.

## Runtime-budget p99

The target is the fixed 250 ms in `e2e/budgets.json` (`ingestP99MsTarget`).
`docs/spec.md` §23 disallows a latency retry and an automatic rebaseline.
This entry does not raise that cap, mark the job `allow_failure`, add a
retry-until-green step, or suggest an empty commit. Writing it down does not
make a red runtime-budget job green.

On a failure, read the retained artifacts before changing ingest or the host:

- `e2e/benchmark-results/runtime/report.json` (written on success and failure
  by `e2e/runtime-budget.ts`): `environment`, both `modes`, every
  `latenciesMs` sample, and `p99Ms`.
- Both telemetry modes. A miss that exists only with OTLP on is not the same
  failure as a miss in both.
- Role and NATS logs beside the report (`ingest.log`, `worker.log`, `api.log`,
  and the NATS logs in that directory).
- The environment block: kernel, CPU, cgroup quota, release build, shared-host
  topology.

Two red jobs, both against the 250 ms target:

- [job 43167](https://gitlab.home.shdr.ch/so/turmeric/-/jobs/43167/raw):
  telemetry off 211.86 ms, on 283.01 ms.
- [job 43021](https://gitlab.home.shdr.ch/so/turmeric/-/jobs/43021/raw):
  telemetry off 200.47 ms, on 283.69 ms.

Those two observations do not prove shared-host interference rather than a
regression. Keep the original failed `report.json` and job log. Compare that
head's ingest, worker and benchmark commits with the last green head, and
compare the environment blocks, before any diagnostic rerun. A rerun is
evidence about the new run; it does not replace the failed one.
