# Field guide

Remedies for failures that keep coming back. Each entry is a path or command
in this repository, not general advice. The offline Rust toolchain check stays
in `AGENTS.md`; do not copy it here with different wording.

## Formatting and `--locked` failures

The writer container has no `cargo`. Run checks in the pinned CI image with
`ci_exec` (see `AGENTS.md`). It runs a checkout of your last pushed commit, so
push first and test that head. That checkout is not a git repository, and any
rewrite made there never reaches your commit.

Gate the pushed head with one `ci_exec` call, as a single `&&` chain. ci_exec
runs the text with `sh -c` and no `set -e`, so only the last command's exit
code is reported; separate lines let a failing `--check` pass.

```sh
cargo fmt --all --check && cargo metadata --locked --no-deps --format-version 1 >/dev/null && cargo clippy --workspace --all-targets --locked -- -D warnings
```

Do not run `cargo fmt --all` without `--check` in the gate. It rewrites the
sandbox copy, so the check that follows passes on an unformatted head.

If the gate exits 1 at `--check`, stdout lists each unformatted hunk as
`Diff in <absolute path>:<line>:`, followed by `-` and `+` lines. Apply every
hunk to the same file in the writer checkout with `edit`, commit, push, and
rerun the gate on the new head. If the output tail is cut off, narrow it with
`cargo fmt -p <package> --check`.

Pipeline [9402](https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/9402) failed
on fmt/clippy. Its job 42993 (commit `7ed9b13f`) reported three hunks in
`crates/turmeric-ingest/src/replay.rs`, at lines 200, 219 and 615.

Lockfile: the writer cannot run cargo, so a `Cargo.lock` change is also produced
in `ci_exec`. Copy the file, run the resolving command, and print the difference:

```sh
cp Cargo.lock /tmp/before.lock
cargo update -p <crate>
diff -u /tmp/before.lock Cargo.lock
```

Apply those hunks with `edit` in the same MR as the manifest change, then rerun
the locked gate. Do not edit `Cargo.lock` by hand; apply only what `diff`
printed. Pipeline [9360](https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/9360)
failed because the lockfile was not updated with the manifest.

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

## ClickHouse `read_rows` is granule resolution

`read_rows` in `X-ClickHouse-Summary` counts every row in each granule the
primary-key index selects. A CI-size `turmeric.events` (a few thousand rows) is
one `index_granularity` (8192 rows) granule, so a project equality selects that
whole granule and reports the table size, including an absent project that
sorts between two present keys. That is the resolution of the index, not a lost
`project_id` predicate or a row-policy wrap.

Measure pruning on a private ClickHouse instance, never by dropping or
optimizing the shared CI database. Seed one part larger than a granule with
contiguous project ranges in one month, then compare selected parts and
granules with `EXPLAIN indexes=1`. A present project reads its boundary
granules, an absent id between keys reads at most one boundary granule, and an
absent id outside every key reads none. Clear both query caches before every
measured statement: `use_query_condition_cache` defaults on even though
`use_query_cache` defaults off, and a warm condition cache can report zero
reads without the index being involved.

`crates/turmeric-query/tests/project_pruning.rs` is the regression. Do not
change the table's `ORDER BY`, add a skip index, or weaken the row policy from
a CI-size measurement; those measurements cannot distinguish granule
resolution from a real loss of key extraction.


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

A notification-wake assertion holds the poll fallback future pending and waits
for the claim loop's idle readiness signal before enqueuing on real Postgres.
The claim then proves the listener woke the wait, independent of job execution
time. Prove the fallback separately by releasing a controlled future with no
listener. Do not time claim, compile, ClickHouse and persist against the poll
interval: `run_wakes_on_a_notification_instead_of_waiting_out_the_poll` in
`crates/turmeric-api` did that and went red when a loaded workspace run delayed
the job.

## Runtime-budget p99

The target is the fixed 250 ms in `e2e/budgets.json` (`ingestP99MsTarget`).
`docs/spec.md` §23 disallows a latency retry and an automatic rebaseline. This
entry does not raise that cap, mark the job `allow_failure`, add a
retry-until-green step, or suggest an empty commit. Writing it down does not
make a red runtime-budget job green.

`e2e/runtime-budget.ts` writes these files to `e2e/benchmark-results/runtime/`
on success and failure. Read them before changing ingest or the host:

- `report.json`: top-level `environment` (kernel, CPU, cgroup limits, topology
  note) and `error`, which is set on failure. `modes` has one entry per
  telemetry mode: `"telemetry": false` is off, `true` is on. Each entry's
  `throughput.p99Ms` is checked against the target, and
  `throughput.latenciesMs` holds all 200 sorted request latencies.
- Role logs, one set per mode: `false-ingest.log`, `false-worker.log` and
  `false-api.log` for off; `true-ingest.log`, `true-worker.log` and
  `true-api.log` for on. Compare the two sets. A miss that appears only with
  telemetry on is a different failure from a miss in both modes.
- `nats-0.log`, `nats-1.log` and `nats-2.log` (with their `.conf` files): the
  three JetStream nodes, started once per job and shared by both modes.
- `runtime.toml`: the e2e config with the replica and port overrides applied.

The artifact listings of jobs 43167 and 43021 contain these exact names.

Two red jobs, both against the 250 ms target. Both ran from
`refs/merge-requests/96/head`:

- [job 43167](https://gitlab.home.shdr.ch/so/turmeric/-/jobs/43167/raw), pipeline
  9466, commit `7453141e`: telemetry off 211.86 ms, on 283.01 ms.
- [job 43021](https://gitlab.home.shdr.ch/so/turmeric/-/jobs/43021/raw), pipeline
  9410, commit `2a622574`: telemetry off 200.47 ms, on 283.69 ms.

These two observations do not prove shared-host interference rather than a
regression. The two jobs ran different commits, so a code change is one
candidate. Keep each failed `report.json` and job log unchanged. Before any
diagnostic rerun, compare each job's `environment` block, its `runtime.toml`
and its commit with the last green run. A rerun is evidence about the new run;
it does not replace the failed one.
