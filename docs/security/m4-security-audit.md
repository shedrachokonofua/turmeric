# M4 milestone security audit

Retrospective whole-repository audit of the integrated turmeric tree after the
M4 data path, quota and deployment work landed. One audit for the milestone,
run with the writer's `security-audit` skill in its complete workflow; not a
per-merge-request review and not a substitute for the separate M5 milestone
audit required after the remaining M5 deliverables land.

- Item: 627 (M4 milestone security audit).
- Audited commit: `e32d0ec9bd50dae574e413e7232c5a4f0238a243` (`main`, merged
  after the representative ClickHouse project-pruning change).
- Integrated head: `cicada/item-627` on top of `origin/main` `61487070`
  (items 637 and 617). The last code head is `3e0b8b2`; this report is a docs
  commit on top, so the final merge-request head contains main and its
  pipeline is the gate.
- Fixes on the branch: `528dd06` (F5), `59386c2` (F4 and the encoded-email
  scanner), `41aaeb9` (F1 text floor), `3e0b8b2` (F1 URL scanner regression),
  merge `e3032f4`.
- Date: 2026-11-18.
- Skill: `security-audit` (complete workflow: discovery, hunting, validation
  and reporting, attack classes, coverage ledger), not an abbreviated review.

## Method

The skill's phases were executed in order:

1. **Discovery.** The skill's recon instructions were loaded and applied to the
   repository map: product and stack report, trust-boundary map, existing
   security controls, build and test commands. The recon output identified the
   surfaces below and the existing controls to test rather than re-derive.
2. **Hunting.** Candidate vulnerabilities were generated per trust boundary
   against the authoritative documents (`docs/spec.md`, `docs/decisions.md`,
   `spec/`); `docs/research/` was treated as background only. Candidates were
   grouped by the skill's attack classes (tenant and identity boundaries,
   ingress validation and normalization, persistence and read boundaries,
   secret handling and supply chain, deployment and configuration).
3. **Validation.** Each candidate was independently validated against the
  audited tree: source trace, reachable threat path, and either an executed
  reproduction or a documented boundary fact that made the path unreachable.
  Rejected candidates and boundary facts were kept in the skill's coverage
  ledger; the confirmed subset and its disposition are below.
4. **Fixes.** Every confirmed new finding was fixed here with a
   consumer-visible regression and a changed-path smoke, or linked to an
   existing exact owner; no confirmed new finding is silently deferred.
   Findings owned by another item were not reimplemented.
5. **Report and cleanup.** This report records the confirmed findings, the
   linked findings, the examined surfaces with no confirmed issue, the
   evidence, and the limits. Throwaway probes were not committed.

Environment: the repository's CI image for the audited commit
(`deploy/ci/Dockerfile`: Rust 1.99.0, Go toolchain, xcaddy 0.4.7, Helm 4.3.0,
bun 1.3.14, Playwright 1.50.1/Chromium, Postgres 17, NATS 2.11, ClickHouse
26.6.1.1193, MinIO `RELEASE.2025-09-07T16-13-09Z`, `mc`
`RELEASE.2025-08-13T08-35-41Z`). Checks ran with `ci_exec` on the pushed head;
services were launched from the image's own binaries with the `.services`
environment and `TURMERIC_REQUIRE_SERVICES=1`.

## Scope

Whole repository and cross-component trust boundaries:

- **Go edge** (`edge/caddy`): configuration, project resolution, token
  minting, client identity, origin enforcement, redaction and replay asset
  handling.
- **Browser SDK** (`sdk/browser`): wire encoding, redaction floors, replay
  capture and keys, asset and build output.
- **Ingest** (`crates/turmeric-ingest`): edge authentication, origins,
  normalization, gzip and depth caps, batch/session identity, retry and
  publication identities, retention.
- **Control plane** (`crates/turmeric-control`, `crates/turmeric-api`
  control routes, migrations): organizations, members, service accounts,
  credentials, token scopes, roles, audit records, tenant mutations.
- **ClickHouse access** (`crates/turmeric-chaccess`, `turmeric-store`,
  restricted-reader tests): provisioning, grants, row policies,
  dictionaries, and the M5 restricted native surfaces already in the tree.
- **API reads and persisted data** (`crates/turmeric-api`,
  `turmeric-objects`, `turmeric-symbolicate`): events, replay, sessions,
  objects and downloads, sourcemaps, usage, query jobs and persisted
  results.
- **Worker** (the `worker` role in `bins/turmeric`, `turmeric-control` query
  jobs): identity, query definitions, retention, fairness.
- **Build and deployment**: `Dockerfile`, `deploy/ci/Dockerfile`,
  `.gitlab-ci.yml`, `deploy/helm`, `edge/caddy` build path, secrets in
  repository artifacts.

## Findings

### F1. Percent-encoded email addresses escape the text floor (confirmed; text-floor part fixed here, URL and header scans owned by 425/174)

At `e32d0ec9`, the browser SDK redacted percent-encoded addresses only inside
`redactUrl` (`sdk/browser/src/redact.ts:51`); `redactText`
(`sdk/browser/src/redact.ts:43`) ran `EMAIL`, `JWT`, `CARD` and `DIGITS` but no
encoded-address pass. The ingest floor had no encoded-address pass at all
(`crates/turmeric-protocol/src/redact.rs:58`). A urlencoded form body or
captured text (`email=ada%40example.com`, a console message, a text preview)
therefore reached ClickHouse with the address intact; only URL-shaped inputs
were covered, and the Rust and browser floors disagreed.

- Threat path: any application embedding the SDK captures a urlencoded form
  body or text containing `%40` → the SDK event payload carries the address →
  ingest normalizes and stores it → API/UI readers expose it. The SDK's own
  `redactText` is the last gate before capture, so the gate must cover the
  text floor, not only URLs.
- Confirmed by source trace plus the shared-vector harness in both ports.
- Disposition: the **text-floor** part is fixed here (`41aaeb9`): the Rust
  `redact_text` and the SDK `redactText` run a linear encoded-address scan,
  with three shared vectors in `spec/redaction-vectors.json` (`text`:
  `contact ada%40example.com today`, JSON `{"email":"ada%40example.com"}`;
  `body`: `email=ada%40example.com&password=x`). The URL and header scans and
  their vectors are owned by item 425 (MR 124, head `18b65f2`), whose tree has
  the linear scan in `redactUrl`/`redactHeaders` and
  `redact_header_value`; item 174 (head `172467a`) owns the header-floor
  authority scan. 425's `redactText`/`redact_text` still lack the text-floor
  pass and its text/body vectors have no `%40` case, which is the failing
  vector named for the planner. This audit does not duplicate those scans.
- Regression: Rust `text_vectors_match_and_are_idempotent` and
  `body_vectors_use_the_text_floor` (shared vectors), SDK vector suite (540
  tests). The shared text and URL vectors cover an encoded delimiter before an
  encoded address (`ada%25%40example.com` -> `ada%25[REDACTED:email]`), and
  the capture test asserts `$current_url` and `$pathname` carry only that
  redacted form. The linear scan keeps the SDK's 1 MiB text-body test fast.

### F2. Frustration signals carried the raw path in `$page_group` and `$current_url` (confirmed; fixed here)

`sdk/browser/src/frustration.ts:57` and `:252` built the page group from
`location.pathname` with only the ID-segment template applied, and the signal
queue copied `$current_url` unchanged. A route segment holding an address or
a token (`/customers/ada@example.com/reset/<jwt>`) bypassed the capture gate:
the group and URL are event properties, so they left the page without the
`redactUrl` floor that URL events use.

- Threat path: SDK installed on a page whose route contains a secret or an
  address → a frustration signal is emitted (idle, page leave, score) → the
  event properties carry the raw path. This is reachable without any special
  configuration, and the value is exactly the kind of data the privacy floor
  must remove.
- Fix: `frustration.ts` routes both the page group and `$current_url` through
  `redactUrl` after grouping, so a tokenized or addressed segment becomes the
  same redaction token as elsewhere. Regression
  `page group redacts URL-derived addresses and tokens` in
  `sdk/browser/test/frustration.test.ts` asserts the group and that the
  serialized captured signals contain neither the address nor the JWT.

### F3. Ingest did not run the text rules over allowed header values (confirmed; owned by 174/425, not duplicated here)

At `e32d0ec9`, `crates/turmeric-protocol/src/redact.rs:238` replaced denied
header values with `[REDACTED:header]` and returned every other value
unchanged. The browser SDK did run its text floor over allowed header values,
so an allowed name such as `X-User-Email` or `Location` carried an address, a
JWT, a card or a long digit run into ingest while the same value was redacted
in the browser. That is a parity leak in the ingest floor.

- Severity: medium. Reachable through any captured request/response header
  whose name is not in the denylist and whose value holds a secret.
- Disposition: linked, not duplicated. Item 174 owns the header-rule text
  floor (branch head `172467a`); item 425's `redact_headers` runs the text
  rules over allowed values and its vectors include `X-User-Email`
  (`18b65f2`). The earlier header change in this branch was dropped when the
  ownership conflict was resolved; no second implementation ships here.
  Until those items land, main remains exposed on this path; the owner links
  are the disposition, not a claim that main is fixed.

### F4. The usage route read as the deployment writer instead of the project reader (confirmed; fixed here)

`crates/turmeric-api/src/control.rs:619` read daily usage through
`s.clickhouse`, the deployment writer, instead of the project's restricted
reader. The query still filtered by `project.ch_project_id`, but the read
bypassed the per-project credential, its grants and its row policies, and it
did not fail closed when the reader was absent — contrary to the spec's
requirement that project queries run under the per-project credential.

- Threat path: a project-scoped read that depends only on the SQL predicate;
  a predicate or scope bug, or a reader-provisioning failure, is not bounded
  by the database-side tenant policy. The route also made the per-project
  reader path untested: the API test provisioned no reader and used the admin
  client, so a reader regression would not fail the suite.
- Fix: the route calls `state.project_reader(&project.ch_project_id)` and
  reads through it; the API test provisions the reader with
  `turmeric_chaccess::ensure_project` and mounts a real `ReaderFactory`
  (`usage_is_exact_isolated_and_quota_patch_is_audited`). The quota e2e starts
  the API on an empty readers manifest, provisions the project's reader with
  `bootstrap clickhouse-sync --rotate`, writes the manifest and then exercises
  the usage route against the real ClickHouse reader.

### F5. Bun was installed from an unverified remote script in the shipped and CI images (confirmed; fixed here)

`Dockerfile:22` and `:32` (UI and SDK stages) and the CI image installed Bun
with `curl -fsSL https://bun.sh/install | bash`, with only a version argument,
while every other toolchain input is digest- or checksum-pinned. A compromised
installer, or a changed script at the same version, would run in the build of
the shipped UI/SDK and in the CI image, which produces the artifacts the
pipeline trusts.

- Threat path: build-time supply chain, no repository write required. The
  resulting image would contain whatever the installer chose.
- Fix (`528dd06`): download the versioned release archive from GitHub, verify
  the published SHA-256 separately for x64 and arm64 (`TARGETARCH` selects the
  asset), install the binary, and keep the version at 1.3.14. The CI config
  contract tests assert the pinned form and reject the unbound installer.

### F6. The shared worker had no per-batch symbolication memory bound (confirmed; fixed by item 637 on main at `61487070`)

At `e32d0ec9`, `turmeric-symbolicate` bounded one owned map string to
`MAX_OWNED_STRING_BYTES` = 4 MiB (that tree's
`crates/turmeric-symbolicate/src/lib.rs:94`; the constant is now `:101`),
but every resolved frame created a new owned source and function (that tree's
`:237-251`; `Symbolicator::original` is now `:301-320`), `ErrorInput.stack`
had no frame-count bound (`crates/turmeric-protocol/src/wire.rs:117`), and one
`Symbolicator` was shared by every project in the worker
(`bins/turmeric/src/main.rs:499`). A batch of resolved frames could therefore
retain hundreds of MiB of source and function strings in the worker that also
serves every other tenant.

- Severity: high. Threat path: any tenant submits error events whose frames
  resolve against a large uploaded sourcemap (the map body is allowed up to
  `MAX_MAP_BYTES` = 16 MiB); each frame copies its source and name, so one
  1 MiB errors batch (about 16,000 records) multiplies retained strings until
  the worker's memory is exhausted or its RSS target is broken, degrading or
  killing symbolication and delivery for all tenants.
- Disposition: fixed on main by item 637 (merge `61487070`, MR 144). The
  current tree has `MAX_SYMBOLICATED_BYTES_PER_BATCH` = 512 KiB
  (`crates/turmeric-symbolicate/src/lib.rs:119`), one `SymbolicationBudget`
  per errors batch shared by all its records (`symbolicate` at `:430-457`),
  and a frame that does not fit keeps its raw fields with
  `Reason::BudgetExhausted` (`:453-467`); spec §8.1/§8.2/§23 record the cap
  (`docs/spec.md:723`, `:863`, `:2429`).
- Evidence: `error_batch_budget_is_shared_across_records_and_stops_resolution`
  in `crates/turmeric-store/src/capture.rs:457` asserts the second record does
  not load its map after the first spends the budget, every frame of both
  records is stored, and only frames that fit retain an `original`;
  `batch_budget_bounds_resolved_output_for_a_near_cap_source` in
  `crates/turmeric-symbolicate/tests/symbolicate.rs:279` asserts a near-cap
  source retains 0 bytes against a 512 KiB budget, every frame stays raw with
  `BudgetExhausted`, and a normal stack still resolves under the same budget.

### F7. Uncached sourcemaps re-load and re-parse on the shared worker (confirmed; tracked by item 643)

The symbolicator caches a parsed map only while its accounted bytes fit the
8 MiB cache (`DEFAULT_CACHE_BYTES`,
`crates/turmeric-symbolicate/src/lib.rs:103`); an entry larger than that is
"used once but never cached" (crate docs, `:28`), and entries expire after
`CACHE_MAX_AGE` = 30 s (`:159`). Cache misses load the map from object storage
and parse it synchronously while the worker holds the single
`Arc<Mutex<Symbolicator>>` (`crates/turmeric-store/src/writer.rs:613-624`)
shared by every project: the writer consumer has `project: None`
(`bins/turmeric/src/main.rs:519`), so one project's errors batch takes the
lock. The single symbolicator is created at `bins/turmeric/src/main.rs:499`.
The current cache branch is `crates/turmeric-symbolicate/src/lib.rs:507-538`.
`ErrorInput.stack` still has no frame-count bound
(`crates/turmeric-protocol/src/wire.rs:117`).

- Severity: medium (cross-tenant availability, not a data exposure). Threat
  path: a tenant submits error batches whose stack maps are larger than the
  8 MiB cache or waits out the 30 s lifetime; every batch re-loads and parses
  up to 16 MiB while holding the shared symbolicator, so other projects'
  error batches queue behind it on the one worker.
- Disposition: confirmed at the audited tree and still present after the 637
  bound; tracked by item 643. The 637 budget bounds retained output, not the
  repeated load/parse work, so it does not close this finding.

### F8. The per-batch budget makes fingerprints depend on batch position (confirmed; tracked by item 644)

`Symbolicator::symbolicate` takes one `SymbolicationBudget` for all records of
an errors batch (`crates/turmeric-symbolicate/src/lib.rs:430-457`), and after
it is spent the remaining frames keep raw fields with
`Reason::BudgetExhausted` (`:453-467`). The fingerprint hashes up to five
in-app `original` frames and falls back to the message template when there are
none (`:1389-1415`). The same error record therefore receives a stack-based
fingerprint when it appears before the budget is spent and a message-based
fingerprint when it appears later in the same batch.

- Severity: medium (grouping/analytics correctness). Threat path: one
  tenant's near-cap map spends the batch budget with early records; identical
  later errors in that batch are grouped under a different fingerprint than
  the same errors in another batch, splitting an error group unpredictably.
- Evidence: the capture test above stores the second record with every
  `original` null after the first record spends the budget, so a fresh-budget
  batch would fingerprint the same error by stack while the later record uses
  the message template. Disposition: confirmed as a regression in the 637 fix
  (the audited tree had no budget and no position-dependent output); tracked
  by item 644.

### F9. `query_jobs` submissions have no queue-length or retention bound (confirmed; filed as proposal 646)

`POST /api/v1/projects/{project}/queries` is routed at
`crates/turmeric-api/src/queries.rs:26-28` and `submit` (`:39-80`) requires only
`Role::Viewer`/`Scope::QueryRead` (`:48`). `Control::enqueue_query_job`
(`crates/turmeric-control/src/query_jobs.rs:265-277`) inserts a durable
`queued` row whose only per-job bound is `MAX_INSIGHT_BYTES` = 64 KiB
(`:47`, `:273`). The existing bounds are occupancy/concurrency only:
`DEFAULT_PROJECT_QUERY_CONCURRENCY` = 4, `MAX_PROJECT_QUERY_CONCURRENCY` =
1000 and `MAX_GLOBAL_QUERY_CONCURRENCY` = 10,000 (`:53-55`), applied when a
job is claimed (`NEXT_CANDIDATE`, `:72-95`). Nothing caps the queued rows or
expires them.

- Severity: low (authorized storage exhaustion/queue delay; no payload or
  cross-tenant exposure). Threat path: a project principal with query read
  submits valid insights in a loop; each is compiled synchronously, then
  persisted as `queued`, growing `query_jobs` and the scheduler's scan until a
  runner drains it.
- Disposition: confirmed; filed outside this change as proposal 646 with the
  enqueue site, existing bounds and reachable principals. No code change is
  made here.

## Examined with no confirmed new finding

- **495's project-pruning report.** The original all-projects-scan hypothesis
  is not confirmed as a vulnerability at the audited tree: the representative
  fixture showed primary-key extraction and boundary-granule reads, and the
  landed change is the regression/docs case rather than a production predicate
  or index change. No new finding is raised here; the item remains the owner
  of its evidence.
- **Edge and token minting.** Project resolution, origin enforcement, token
  verification and client identity were traced; the existing negative tests
  (unknown kid, expired token, origin mismatch before token read, project
  mismatch) pass in the tree. No new confirmed finding.
- **Ingest caps and identities.** Raw body cap, decompression cap, depth cap,
  event count, channel payload cap, batch/session identity, retry identity,
  retention and publication identities were reviewed and their tests pass. No
  new confirmed finding.
- **Postgres control plane and migrations.** Organization/member/service
  account/token/scope/role/audit/tenant mutations and migration checksums were
  reviewed with their tests (cross-tenant references, last-owner protection,
  hashed and revocable credentials, atomic audit). No new confirmed finding.
- **Main deltas since the audited commit.** 617 (`e0e34ab`) removed an unused
  timezone read from ingest project verification and added a cold project
  resolution test against a locked `project_settings` row; 637 (`61487070`) is
  F6. Neither adds or removes a trust boundary reviewed here.
- **ClickHouse provisioning, grants, row policies and M5 restricted
  surfaces.** The disposable-service reader tests, quota tests and isolation
  tests pass. The restricted native surfaces that exist in the tree were
  reviewed; the unshipped M5 pieces (public restrictions, SQL, cache) were not
  audited as implemented and are not claimed as fixed here. Three property
  column questions were checked and produced negative results: the general
  project reader's table-level `SELECT` on every non-dictionary `turmeric`
  table (`crates/turmeric-chaccess/src/lib.rs:370-378`) does expose the four
  fixed materialized aliases (`prop_current_url`, `prop_pathname`, `prop_host`,
  `prop_event_type`; `crates/turmeric-query/src/materialized.rs:27-38`) and the
  raw JSON columns, by design for the trusted project reader. Restricted
  readers are granted only `granted_event_columns`
  (`crates/turmeric-chaccess/src/restricted.rs:682-699`), built from
  `ColumnSelector::ALL` (`crates/turmeric-query/src/policy.rs:54-81`), whose
  physical names are `properties`/`person_properties` and the canonical
  columns; no `prop_*` alias is in that list, so a direct `prop_*` read is
  refused by ClickHouse and the surface view exposes only its projection.
  Row policies are built on raw `properties` and the person dictionary
  (`events_policy_using` at `restricted.rs:563`), and sanitizer columns are
  backfilled with `MATERIALIZE COLUMN ... SETTINGS mutations_sync = 2` before
  the ready marker (`:1050-1051`, `:1117`); the repository's compiler emits no
  `PREWHERE` (no match in `crates`), so no restricted predicate is evaluated
  against an unbackfilled materialized default.
- **API reads and persisted data.** Event, replay, session, object/download,
  sourcemap, usage and query-job reads, and persisted query results, were
  reviewed; the replay/sourcemap crypto and path tests pass. The sourcemap
  path feeds the worker finding F6 and the uncached-map work is F7; the usage
  read was F4, and the query-job enqueue bound is F9. No other confirmed
  finding here.
- **Worker and query jobs.** Identity, definitions, retention, fairness and
  lease fencing were reviewed; their tests pass. The three confirmed worker
  symbolication findings are F6 (fixed by 637), F7 (643) and F8 (644); F9 is
  the query-job enqueue bound. No other confirmed finding.
- **Charts and deployment artifacts.** Helm rendering/lint and the CI config
  contract were reviewed; the build pin was the only confirmed supply-chain
  finding (F5).

## Ownership links

| Finding | Owner | Evidence appended |
| --- | --- | --- |
| F1 URL/header encoded-address scans | item 425 (MR 124, `18b65f2`) | linear scan in `redactUrl`/`redactHeaders`/`redact_header_value`; vectors at `18b65f2`; text floor still missing |
| F1/F3 header floor | item 174 (`172467a`) | header authority scan and header-floor vectors on the owner branch |
| F3 header value text rules | item 425 above (also 174) | `redact_headers` runs the text rules; `X-User-Email` vector |
| 495 pruning | item 495 | no new finding; representative fixture, no predicate/index change |
| Privacy/erasure/cache/access | existing privacy, 132, 147, 606–616 | not reopened; no new evidence against them |
| F6 per-batch symbolication memory | item 637 (merge `61487070`, MR 144) | `MAX_SYMBOLICATED_BYTES_PER_BATCH` = 512 KiB, budget test, spec §8.1/§8.2/§23 |
| F7 uncached-map cross-tenant stall | item 643 | shared symbolicator, 8 MiB cache, oversized-entry and 30 s reload path, no frame cap |
| F8 batch-position fingerprint | item 644 | per-batch budget and `original`-based fingerprint fallback, 637 regression |
| F9 query_jobs queue bound | proposal 646 | enqueue site, 64 KiB insight bound, running/orphan caps only |

## Verification

The audit examined `e32d0ec9`. The code and report fixes are on
`cicada/item-627`; the focused runs below are on `3e0b8b2`, which contains
main `61487070` (617 and 637) and the SDK scanner follow-up.

Full merge-request pipeline 14245 on `eeaaeb9` (the branch before the main
merge and the scanner follow-up) was green, with jobs: fmt 55021, clippy
55022, build 55023, go 55024, caddy-build 55025, helm-test 55026, rust-test
55027, sdk 55028, ui 55029, e2e 55030, runtime-budget 55031. The `rust-test`
job runs `cargo test --workspace --locked` against the real
Postgres/NATS/ClickHouse/MinIO service template; `e2e` runs the SDK and UI
builds, `cargo build --locked -p turmeric`, the local-module xcaddy build,
`e2e/data-path.ts`, `e2e/quota-path.ts`, the CI-config test and the strict
Playwright suite. Main's pipeline 14255 on `61487070` is green.

On `3e0b8b2` with the CI image (`ci_exec`, exit 0):

- `cargo test -p turmeric-protocol --locked`: the shared-vector suite passes,
  including the new text and URL encoded-delimiter vectors.
- `cd sdk/browser && bun install --frozen-lockfile && bunx tsc --noEmit &&
  bun test && bun run build && bun run wire:check && bun run size`: 540 tests
  pass, including the encoded-delimiter and capture regressions; tsc, build
  and wire check pass; size reports no violations (injected startup 17,306 B
  against an 18,357 B cap).
- A direct probe of
  `https://example.test/customers/ada%25%40example.com` returns
  `https://example.test/customers/ada%25[REDACTED:email]`, and the same value
  is stable under a second pass.

The sandbox's earlier full run on `e3032f4` completed the workspace test
stage, then `e2e/data-path.ts` stopped in `bootstrap clickhouse-sync` because
the persistent ClickHouse held every project created by the workspace tests
and the script's CLI timeout is 60 s. That is sandbox state, not the changed
path; pipeline 14245's e2e job starts empty services and passed. The pipeline
on the pushed head is the landing gate; no result is claimed here for it.

## Limits and residual risk

- The audited tree contains M4 and the landed part of M5. The unshipped M5
  work (public restrictions, SQL, cache) and M6–M8 do not exist at
  `e32d0ec9`; this audit does not judge them, and the separate M5 milestone
  audit remains required after those deliverables land.
- F1's URL and header coverage, and F3 entirely, depend on the linked owner
  items landing. Main is not fixed on those paths by this change; only the
  text-floor leak is fixed here.
- F7 and F8 remain open and are tracked by items 643 and 644; F9 is filed as
  proposal 646. This change does not fix them. F6 is fixed on main by 637.
- The audit itself examined `e32d0ec9`; the verification head `e3032f4` adds
  617 and 637 from main. 637 is F6's fix; 617 was reviewed as the main delta
  above and adds no confirmed finding.
- No external identity provider or network endpoint was exercised; token and
  origin behavior was validated against the repository's tests and local
  launch, not against a live IdP.
- The ClickHouse restricted-reader scenario was exercised in disposable
  service state, not against a live persistent bootstrap/access scenario; the
  rolling materialization ledger was not cleared between runs.
- aether-owned cluster objects and secrets are out of scope; the repository
  ships artifacts only.
- No payload, secret or hidden-sentinel telemetry, no new runtime/SDK cap and
  no new latency SLO was introduced by the fixes.
