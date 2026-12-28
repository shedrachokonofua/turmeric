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

### Duplicate MR pipelines on one head

Pipeline 13444 failed at commit `e62ca6ab` with telemetry off 304.28 ms and on
302.89 ms. The same commit also had pipeline 13443, created 0.5 s earlier and
successful, whose runtime-budget job reported off 94.08 ms and on 92.49 ms.
Both jobs ran on runner 108. Their execution overlapped from 02:36:15 to
02:38:22, and the failed run had the earlier fsync-bound uniform-slowdown
signature: p50 92.26/83.72 ms against 9.47/8.57 ms in the passing run, not a
telemetry-only regression. The environment block and `runtime.toml` were
identical.

`runtime-budget` now sets `resource_group: runtime-budget`, so duplicate
merge-request pipelines cannot run two three-replica JetStream bursts on the
shared host at once, and it flushes the e2e dependency install with a second
`sync`. The 250 ms target, the workload and the artifact evidence are
unchanged. Keep the failed and passed reports as the comparison; do not turn
this into a retry or a rebaseline.

### Runtime-budget pod CPU

Pipeline 13447 job 52899 (head `d1b881f`) failed at 277.52 ms off and
385.83 ms on. Its p50 was 89.20/88.16 ms and ingest CPU was 1.30/1.32 seconds.
No second runtime-budget job overlapped it. The parent commit's passing job
52876 measured 94.08/92.49 ms, p50 9.47/8.57 ms and 0.54/0.54 CPU seconds.
The report sees 16 host logical CPUs with `cgroupCpuMax: null`, but the shared
k8s runner pod defaults to 2 CPU / 4Gi; the parent cgroup quota is not visible
inside the container. The three JetStream nodes, three roles, load generator
and service stack oversubscribe that default.

Main pipeline 13150 job 52225 showed the other shape: off p50 8.41 ms but six
requests at 281-400 ms, so a transient host stall alone can fail p99 even when
the median is healthy. The job now requests and limits 3 CPU, the envelope of
the spec's accepted three-core run, and records the target/workload unchanged.
Keep the target and artifacts; do not turn either shape into a retry or a
rebaseline.

Pipeline 13569 job 52958 (head `ea28688`) failed at 196.10 ms off and
296.81 ms on with p50 10.64/27.63 ms. Main pipeline 13451 job 52925 at the
same host shape failed at 218.52/290.38 ms with p50 6.51/9.82 ms. Neither run
was branch-specific and neither was a uniform slowdown: the cgroup quota is
three cores while the container still reports the host's 16 CPUs, so each Go
and Rust runtime sizes its worker pool to 16. The accepted sandbox run had
four visible CPUs under a three-core quota, which is the envelope the target
was measured in.

`runtime-budget` requests and limits three CPUs. It gives the measured
request path (load generator, three JetStream nodes, ingest/worker/api and the
stall probe) CPUs `0-2`, and the `.services` servers (Postgres, shared NATS,
ClickHouse, MinIO) CPU `2`. The union is still the quota's three CPUs. The
earlier `taskset -c 0-3` covered only the benchmark tree: those services
stayed unpinned, sized their pools from the host's CPUs, and four visible CPUs
under the three-core quota let the cgroup use a fourth core until the kernel
throttled it. With every process on the same three CPUs, ClickHouse's inserts
and background work still used ~1.3 CPU-seconds of each measured burst and
competed with ingest and the R3 nodes; requests tailed at 50-80 ms with zero
`nr_throttled` and no probe overshoot. Isolating the storage servers on CPU
`2` cut ClickHouse to 0.67-0.91 CPU-seconds of the burst.

Each mode's `burst` in `report.json` records the attribution instead of
inferring it:

- `cpuStat`: the job cgroup's v2 `cpu.stat` path, before/after values and
  `delta` (`usage_usec`, `nr_periods`, `nr_throttled`, `throttled_usec`); when
  unreadable, the attempted paths and the error.
- `cpuSeconds`, `natsCpuSeconds`, `servicesCpuSeconds`, `loadCpuSeconds`,
  `probeCpuSeconds`: `/proc/<pid>/stat` deltas across the burst.
- `affinity`: `Cpus_allowed_list` for each role, NATS node, the load generator
  and the probe, proving the job's envelope reached every process.
- `probe.stalls`: the independent 1 ms sleep loop's wake-ups that overshot by
  at least 50 ms, with start/end epoch milliseconds.
- `slowRequests[*].server`: gated `TURMERIC_INGEST_TIMING=1` stage timings for
  the accepted batch: `validate_us`, `prepare_us` (with `fingerprint_us`,
  `lock_wait_us`, `locked_us`) and `publish_us`, joined by batch id.
- `slowRequests` and the counters: every request of at least 50 ms with
  `attribution` `cpu-throttled`, `scheduler-stall`, `client-event-loop`,
  `server-prepare`, `server-publish`, `server-validate` or `unexplained`, its
  overlapping probe/client stalls, `residualMs`, and separate counts for the
  throttled, client, server and unexplained classes.

At head `f35310b`, the old envelope (services unpinned, benchmark `0-3`)
measured `nr_throttled` 1/5 and `throttled_usec` 1.9/103.3 ms in the off/on
bursts, with 42/14 requests of at least 50 ms. Three `ci_exec` runs at head
`c84f8df` with the split envelope stayed at p90 21.6-34.3 ms and p99
29.3-49.4 ms, `nr_throttled` 0/0, `throttled_usec` 0/0 and no probe
overshoot; two requests reached 50.2/56.8 ms and are attributed to
`server-publish` (35.8 ms publish) and `server-prepare` (44.6 ms prepare,
40.1 ms of it waiting for the per-project prepare lock), with
`unexplainedSlowRequests` 0.

MR jobs 53055 (pipeline 13645, head `6c145f7`) and 53086 (pipeline 13648,
head `478f3cb`) on the 16-logical-CPU i9-13900H runner measured p90
19.6/15.4 and 17.4/15.7 ms and p99 26.6/21.0 and 22.9/32.1 ms, with zero
requests of at least 50 ms, zero probe stalls, zero unexplained, zero
throttling, `cgroupCpuMax: null` and affinity `0-2`; ClickHouse used
0.63/0.42 and 0.55/0.52 CPU-seconds. Earlier jobs 53040/53027 on the same
runner with all processes on `0-2` measured p90 21.3/23.9 and 23.1/26.6 ms but
1/4 requests of at least 50 ms; the split removes that tail.
The pin is not a retry, an allow-failure, or a rebaseline; the quota, workload,
250 ms target and failure semantics are unchanged.

### Error-row drain is not the p99 target

Pipeline 13784 job 53651 (head `927c5e5`) failed with `poll timeout: "175\n"`
after the telemetry-off burst. That is the post-burst
`SELECT count() FROM turmeric.errors` poll, not `ingestP99MsTarget`. The burst
itself was 1.66 s, p99 54.0 ms, 200 accepted requests, and JetStream held 408
messages (200 event batches plus 200 error batches). Warmup had already mapped
all 4 symbolicated rows. The worker spent 0.06 CPU-seconds of the burst; it
inserts one channel message at a time and symbolicates errors behind the event
inserts. ClickHouse used 1.66 CPU-seconds, about three times the 0.52 of the
passing main job 53156 on the i9-13900H (burst 0.53 s, p99 30.8 ms). Job 53651
ran on an AMD Ryzen 9 9950X reporting 32 logical CPUs, same three-CPU pin.
Thirty seconds of the shared `pollTimeoutMs` ended at 175 of 204 rows, still
rising. `drainTimeoutMs` waits only for those two error-count polls (warmup
mapping and the post-burst count). It does not retry the job, raise the 250 ms
target, or change the workload.


The telemetry-on receiver runs in the same Bun event loop as the latency
client. `runtime-budget.ts` buffers each OTLP export and drains the bodies only
before an evidence read; parsing a large export inside the receiver handler can
pause every in-flight `send` and put ~100 ms tail outliers into the sorted
`latenciesMs` while telemetry-off and ingest CPU match a green run. Keep the
parse outside the measured window when changing the evidence path.

## `chart:publish` fails on missing required values

Symptom: `chart:publish` fails in its chart check. `helm lint` logs
`missing required values` warnings, and `helm template` then stops with an error
such as `image.repository is required`. `helm lint` alone can exit 0, so it does
not prove that the chart renders. `helm-test` passes on the same commit, because
it passes the example values. Evidence: pipeline 33642.

Remedy: keep
`template_args: "--values deploy/helm/turmeric/values-example.yaml"` on the
`helm-chart` include in `.gitlab-ci.yml`. `chart:publish` and `chart:check` use
the same argument, so a merge request shows this failure before it reaches
`main`. Do not add defaults to `values.yaml` to make the empty chart render.
