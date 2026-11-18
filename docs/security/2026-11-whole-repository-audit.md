# Whole-repository security audit — 2026-11

- Item: 638 (`cicada/item-638`)
- Audited commit: `6148707050cb5871118320e9bd7e9e02cadf0539` (merge base of `origin/main` at audit start)
- Scope: every tracked subsystem at that commit — Rust workspace (`turmeric-{api,control,store,ingest,query,symbolicate,protocol,chaccess,token,telemetry,objects}` and `bins/turmeric`), the browser SDK, the Caddy module, the Svelte UI, Helm/dev deployment and CI/Dockerfiles, protocol/spec/schema/SQL, and the operator docs. Security-relevant specs: `docs/spec.md`, `spec/edge.md`, `spec/replay.md`, `spec/redaction-vectors.json`.
- Method: the `security-audit` skill. A coverage ledger enumerated every boundary and attack class; eight first-wave hunters and four second-wave hunters reviewed the uncovered seams. Every candidate was re-read against the source and, where executable, reproduced with a failing test. A separate verifier judged each confirmed finding (severity, confidence, exploitability). Fixes are on this MR with a regression that fails on the audited commit and passes on the MR head.
- Environment: Linux x64; Rust 1.99.0 and bun 1.3.14 (CI image); Postgres, NATS JetStream, ClickHouse and MinIO for service tests. Commands were run through `ci_exec` on the pushed branch. Service tests use `TURMERIC_REQUIRE_SERVICES=1`.

This report is the item's central deliverable. Findings are fixed in this MR, split to a filed proposal, rejected with evidence, or accepted as a documented risk. The spec sections named under "accepted risk" are the record; Q1 is corrected in `docs/spec.md` because the old wording contradicted the code.

## Summary

| ID | Severity | Finding | Disposition |
|---|---|---|---|
| A-01 | high | Formula rendering expands exponentially into unbounded SQL | fixed — `formula_sql_length_is_bounded` |
| A-02 | medium | Text card redaction misses a PAN beside another digit group | fixed — `a_card_beside_another_digit_group_is_redacted`, `every_card_in_a_run_is_redacted` |
| A-03 | low | Encoded email/card delimiters bypass the text floor | fixed — `form_encoded_contacts_are_redacted` |
| A-04 | medium | Error-frame symbolication reads sourcemaps without charging the budget | fixed — `distinct_missing_maps_are_fetched_within_a_batch_budget` |
| A-05 | low | A replay chunk can name unbounded distinct assets | fixed — `a_chunk_with_too_many_assets_is_refused` |
| A-06 | low | A shredded replay chunk keeps its quota reservation | fixed — `shred_evicts_retained_replay_on_every_ingest_replica` |
| A-07 | low | A malformed replay KEK entry echoes key material into the startup error | fixed — `a_malformed_replay_kek_entry_does_not_echo_key_material` |
| A-08 | high | A sourcemap id sizes an index vector without a table bound | fixed — `parse_rejects_a_source_id_past_the_source_table` |
| A-09 | medium | A released shredded chunk retried as 503 instead of 410 | fixed — the same shred service test retries |
| A-10 | high | Data reads never apply an assigned effective-access policy | split — proposal 649 |
| A-11 | medium | Replay asset HEAD/PUT fan-out stays serial under the count cap | split — proposal 650 |
| A-12 | medium | Lookup-table rows are unbounded under the project lock | split — proposal 651 |
| A-13 | medium | Usage and audit exports read unbounded date spans | split — proposal 652 |
| A-14 | medium | Dashboard origin has no CSP and feeds event names to ECharts HTML | split — proposal 653 |
| A-15 | medium | Internal NATS has no broker auth and the writer trusts payload tenants | split — proposal 654 |
| A-16 | medium | The SDK re-signs persisted batches with the next identity | split — proposal 655 |
| A-17 | medium | CI image promotion retags without binding the digest | split — proposal 656 |
| A-18 | low | Sourcemap aggregates and pre-admission batch parsing have no bound | split — proposal 657 |
| A-19 | low | Edge stale cache can mint with a rotated key for up to 600 s | fixed by contract — `spec/edge.md:23` |
| A-20 | low | Edge identity headers rely on a preceding `forward_auth` | accepted risk — `spec/edge.md:69` |
| A-21 | low | Insight person/funnel predicates multiply per-row work | accepted risk — `docs/spec.md:1668-1681` |
| A-22 | low | A token keeps its minted actor role after the issuer is demoted | rejected — bearer-token contract |
| A-23 | low | An org Admin can revoke the platform-actor token bound to the org | rejected — org administration contract |
| A-24 | low | Events/counts rely on ClickHouse-client `?` bind escaping | rejected — client serializes bind values |
| A-25 | low | Quota evidence binds a whole day's identities into one query | rejected — bounded by retained state and the refresh mutex |
| A-26 | low | Dev compose publishes services on all interfaces | rejected — local dev artifact |
| Q1 | low | A retained retry re-derives `client_ts` from the retry body | fixed by contract — `docs/spec.md:414-421` |
| Q2 | low | Replay reservations live for the evaluator's lifetime | accepted risk — `docs/spec.md:573-577` |
| Q3 | low | Retention accounting excludes heap/node overhead | accepted risk — `docs/spec.md:447-449` |
| Q4 | low | Project-cache misses can starve on eight shared permits | accepted risk — `docs/spec.md:273-282` |

## Fixed findings

### A-01 — formula template expansion (high)

- Evidence: `crates/turmeric-query/src/compile_formula.rs:12,44,67` and `crates/turmeric-query/src/formula.rs:29`. `render` recursed with no output bound; a right-nested division re-emits its right subtree three times, so a ~30-character formula at depth 8 is ~131 KB and depth 14 ~96 MB. `crates/turmeric-query/src/compile.rs:655` rendered before any bound existed.
- Preconditions: any Viewer-scoped token with `QueryRead`; one `POST /api/v1/projects/{id}/queries`. Compilation runs synchronously in the shared API process.
- Fix: `render` checks each node's computed rendered length with `checked_add`/`checked_mul` before `format!`, refuses anything over 64 KiB with `InsightError::FormulaTooLarge` (400, code `formula-too-large`), and never materializes the rejected node.
- Regression: `cargo test -p turmeric-query --test formula formula_sql_length_is_bounded` — failed on the audited head at the 64 KiB assertion for the depth-10 case, passes now (3/3).

### A-02 — card beside another digit group (medium)

- Evidence: `crates/turmeric-protocol/src/redact.rs:187-259`, `sdk/browser/src/redact.ts:213-286`. The candidate regex spans up to 19 digits, so `4111 1111 1111 1111 12/25` failed whole-candidate Luhn and passed through; `crates/turmeric-ingest/src/normalize.rs:377` stores the result.
- Preconditions: a captured same-origin form/text body, error message or replay text containing a PAN next to an expiry, CVV, leading group or a second card.
- Fix: both floors walk runs of digits, treat space/tab/`+`/`-`/`%20` as separators, and redact **every** non-overlapping 13-19 digit window of whole runs that passes Luhn, longest first. `%20` is one alternative, so its `2` and `0` are never digits. The SDK scan is a linear single pass; it no longer runs a counted regex over 150 KB bodies.
- Regression: `cargo test -p turmeric-protocol --test redaction` 8/8 (`a_card_beside_another_digit_group_is_redacted`, `every_card_in_a_run_is_redacted`, plus the shared vectors); the SDK suite covers both cards and idempotency.
- Performance: the SDK scan is one pass and builds one digit string per group, not one substring per window. A 150 KiB body of `a` takes about 37 ms, the adversarial `1 ` body about 176 ms, and the body test that timed out at 139 s completes in under a second.

### A-03 — encoded delimiters in the text floor (low)

- Evidence: `crates/turmeric-protocol/src/redact.rs:24-31`, `sdk/browser/src/redact.ts:23-26`. `EMAIL` required a literal `@`; the card rule only knew space separators. A `URLSearchParams` body stores `alice%40example.com` and `4111+1111+1111+1111`.
- Preconditions: default same-origin form-body capture, or any text field carrying percent-encoded contacts.
- Fix: `%40` and `%20` are matched before the plain rules; the card scanner treats `%20` as a separator. `%2E`, `%2D`, `%2B` and `%09` remain uncovered; they are not what `URLSearchParams` emits and are recorded as a residual, not a new gap.
- Regression: `form_encoded_contacts_are_redacted` (Rust) and the `redactText form-encoded contacts` table (SDK).

### A-04 — error-frame sourcemap reads (medium)

- Evidence: `crates/turmeric-symbolicate/src/lib.rs:542-546`. `resolve` loaded a map per frame on a miss; the request budget charged only owned strings, so an error request with 50 distinct frame URLs could force 50 × 16 MiB reads on the one process-wide symbolicator.
- Preconditions: a `tmt1` holder sends an errors batch whose frames point at distinct stored maps.
- Fix: a miss charges one read from `MAX_MAP_READS_PER_BATCH` (128) before `artifacts.load_map`; hits stay free; the batch stops resolving at the cap.
- Regression: `cargo test -p turmeric-symbolicate --test symbolicate` 6/6, including 500 distinct URLs bounded at 128 reads.

### A-05 — replay asset count (low)

- Evidence: `crates/turmeric-ingest/src/replay.rs:167-170` and `crates/turmeric-protocol/src/replay_assets.rs:34`. `accept` extracted every distinct asset at or above `asset_min_bytes` (default 256) inside the 8 MiB decompressed cap.
- Preconditions: an authenticated ingest token; one chunk with many small `data:` assets.
- Fix: `MAX_CHUNK_ASSETS` (1024) rejects a larger deduped set as 413 `too_many_assets` before any storage call.
- Regression: `cargo test -p turmeric-ingest --lib` 83/83 (`a_chunk_with_too_many_assets_is_refused`). The remaining serial HEAD/PUT loop is A-11.

### A-06 — shredded replay reservation (low)

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs:513-569`. The store marked the chunk `Ambiguous` before `open_session`; the Shredded arm evicted retention and returned 410 without releasing the day's `replay_bytes` residual.
- Preconditions: a token holder submits distinct chunk ids for an already-shredded session; with a finite `max_replay_bytes_per_day`, later chunks of that project are refused.
- Fix: the tombstone is checked first; an unattempted chunk is recorded as `DefiniteFailure` so `finish` zeroes its residual. A prior attempt is left charged. `Ambiguous` is recorded only after the tombstone check and before the chunk write, under the per-chunk operation lock.
- Regression: `TURMERIC_REQUIRE_SERVICES=1 cargo test -p turmeric-ingest --test replay_services shred_evicts_retained_replay_on_every_ingest_replica` — failed before on the reservation assertion (6860 -> 6860), passes now.

### A-07 — replay KEK echo (low)

- Evidence: `bins/turmeric/src/config.rs` KEK parsing and `ReplayConfig::validate`. A `TURMERIC_REPLAY_KEKS` entry without `kid=` stored the raw entry as the map key, and the decode error formatted the key.
- Preconditions: an operator sets `TURMERIC_REPLAY_KEKS` to key text without the `kid=` prefix; startup fails and the error reaches container logs.
- Fix: a separator-less entry keeps neither half; validation reports only the 1-based entry position (`replay kek entry N is not a valid key`), never the kid or value. Any UTF-8 kid, including a 36-character UUID, is accepted again, so existing deployments upgrade.
- Regression: `cargo test -p turmeric --bin turmeric` 7/7, including the four malformed shapes and `a_uuid_replay_kek_id_still_loads`.

### A-08 — sourcemap source-id index (high)

- Evidence: `crates/turmeric-symbolicate/src/lib.rs:1340` (`dense_id` resized `seen` to `raw + 1`) with `check_map_elements` counting elements, separators and owned bytes but never a segment field's magnitude. One mapping inside a 16 MiB body could demand a multi-gigabyte allocation in the shared worker.
- Preconditions: a member with `SourcemapsWrite` uploads a map with one mapping whose source/name id is far past the table; any later error resolves to it.
- Fix: before `dense_id`, a token's source id and name id must be present in the parser's source/name table; an out-of-table id is `InvalidMap`. `dense_id` is then bounded by the table, and the existing element budgets bound the table.
- Regression: `parse_rejects_a_source_id_past_the_source_table` (a VLQ-encoded id of 1,000,000 against one source).

### A-09 — shredded retry 503 (medium)

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs:513-525` checked `publishable` before the tombstone. After A-06's release, the retained decision is still Accepted but the outcome is `DefiniteFailure`; `publishable` rejects it, so the handler mapped the retry to 503 and the SDK retried the oldest chunk forever.
- Preconditions: the first 410 is unobserved (for example a `sendBeacon`), then the same chunk retries on the same replica and day.
- Fix: `open_session` runs before `publishable`; the tombstone proves the session is shredded, so the store returns 410 and never surfaces the terminal quota outcome as a retryable error. `publishable` still gates a non-shredded store.
- Regression: the same shred service test retries the released chunk and asserts `"session shredded"` (it failed with `"replay not publishable"` before the reorder).


## Other dispositions

Each is confirmed on the audited commit and filed as a proposal unless stated; none is claimed fixed here.

### A-10 — effective access is never applied (high) — proposal 649

- Evidence: `crates/turmeric-control/src/access.rs:483` defines `resolve_effective_access`; the only callers are `crates/turmeric-control/tests/access_policies.rs`. `crates/turmeric-api/src/events.rs` (`list`, `counts`), `crates/turmeric-api/src/queries.rs` (`submit`, `read`) and `crates/turmeric-api/src/runner.rs` authorize role and scope, then read through the unrestricted project reader.
- Preconditions: an operator binds an access policy to a member/service account. The member's ordinary Viewer token still reads every row; a tombstoned assignment does not fail closed. Assignment has no HTTP route yet, so the gap matters once a policy is bound through the library.
- Disposition: split — proposal 649, with a service test for row hiding and tombstone failure.

### A-11 — replay asset write fan-out (medium) — proposal 650

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs` `admit_new` issues one serial HEAD per asset and `store_chunk` one conditional PUT per asset, each with only a per-call 60 s timeout; `crates/turmeric-objects/src/lib.rs:48,218`.
- Preconditions: an authenticated ingest token; one accepted chunk with up to `MAX_CHUNK_ASSETS` (1024) assets. The loop holds the per-chunk publication lock and the shared S3 client for its duration.
- Disposition: split — proposal 650 (bounded concurrency plus one overall deadline).

### A-12 — unbounded lookup rows (medium) — proposal 651

- Evidence: `crates/turmeric-control/src/definitions.rs` `DefinitionInput::validate` checks key shape and value type only; `put_definition` takes `FOR UPDATE` on the project row and runs one INSERT per row; `definition_mirror_page` aggregates every retained key under the same lock. No row cap exists in the migration or schema.
- Preconditions: any member with `definition:write` sends one PUT with a large row map inside the body cap.
- Disposition: split — proposal 651 (documented row cap, 400 over it).

### A-13 — usage and audit read spans (medium) — proposal 652

- Evidence: `crates/turmeric-api/src/control.rs:618-644` accepts any nonempty date pair; `crates/turmeric-store/src/usage.rs:106` fetches every grouped day with no LIMIT. The audit export has the same shape.
- Preconditions: a Viewer token with `MeteringRead` (usage) or the audit scope; one request for an arbitrarily wide range. Whether ClickHouse's `max_result_rows`/`max_execution_time` already caps it is not in the repository.
- Disposition: split — proposal 652 (API-level span/row bound or a paged export).

### A-14 — dashboard origin and ECharts sink (medium) — proposal 653

- Evidence: `crates/turmeric-api/src/assets.rs:84` serves UI files with only `Content-Type`; `ui/src/routes/+page.svelte` stores the bearer in `localStorage`; `ui/src/lib/chart.ts:12` puts the stored event name into the ECharts option with tooltip and scroll legend enabled.
- Preconditions: a project member opens the dashboard; a stored event name is attacker-controlled. Whether ECharts 6.0.0 renders that name through `innerHTML` is not verifiable in this container (no `node_modules`), which is why the disposition is a split, not a confirmed XSS.
- Disposition: split — proposal 653 (CSP/nosniff plus `tooltip.renderMode: 'richText'`).

### A-15 — internal NATS trust (medium) — proposal 654

- Evidence: `deploy/helm/turmeric/templates/configmap.yaml` renders the NATS URL (with userinfo) into a ConfigMap; the chart's NATS subchart has no broker auth; `crates/turmeric-store` derives tenant identity from the payload; `edgeconfig.go` allows an `http` API URL.
- Preconditions: an attacker with cluster-internal network access or a substituted NATS service; not reachable from the public edge alone.
- Disposition: split — proposal 654 (Secret-backed URL, broker auth/TLS, producer-bound payload).

### A-16 — SDK outbox identity (medium) — proposal 655

- Evidence: `sdk/browser/src/delivery.ts` persists batches; `sdk/browser/src/transport.ts` signs them with the current token. A logout/login on the same browser re-signs queued batches as the next user.
- Preconditions: two accounts share a browser profile and the first account has queued batches at the switch.
- Disposition: split — proposal 655 (bind or drop batches on identity change).

### A-17 — CI image promotion (medium) — proposal 656

- Evidence: `.gitlab-ci.yml` promotion retags the mutable inputs-hash image without recording the built digest; `deploy/ci/Dockerfile` is the trusted image base.
- Preconditions: an actor who can push a substituted image to the registry tag between build and promotion.
- Disposition: split — proposal 656 (promote by digest and verify it).

### A-18 — sourcemap aggregate and batch parse bounds (low) — proposal 657

- Evidence: `crates/turmeric-api/src/sourcemaps.rs` has no per-project count/size aggregate; `crates/turmeric-ingest/src/pipeline.rs` expands and parses up to the 4 MiB body before quota admission with no in-process semaphore.
- Preconditions: a member with `SourcemapsWrite` uploads many maps, or an authenticated client sends many large batches concurrently.
- Disposition: split — proposal 657.

### Q1 — retry `client_ts` (low) — contract corrected

- Evidence: `crates/turmeric-ingest/src/quota.rs:100-114` carries the first attempt's corrected `ts` as `retained_ts`; `crates/turmeric-ingest/src/batch_quota.rs` overwrites each record's `ts` from it, but `client_ts` is excluded from the fingerprint (`batch_quota.rs:953`) and re-derived from the retry body (`normalize.rs:267-299`).
- Preconditions: a matching logical retry of a retained batch whose record was already admitted; the retry body carries a different raw timestamp.
- Disposition: fixed by correcting the contract — `docs/spec.md:414-421` now says the corrected `ts`, charge days and charges are retained, while `client_ts` and enrichment come from the retry. No code change; the stored corrected timestamp is already pinned.

## Accepted risks

### A-19 — edge stale signing key (low)

- Evidence: `edge/caddy/edgeconfig.go:106` sets `staleUntil = freshUntil + 600s` and serves that snapshot on any refresh failure. `spec/edge.md:23` said rotation becomes visible within `max_age_secs`, which is only true while the API is reachable.
- Preconditions: a signing key is rotated during an edge refresh outage; the edge keeps minting tokens with the old key until the next successful fetch (at most 600 s past freshness).
- Disposition: contract corrected in `spec/edge.md:23` — rotation is visible within `max_age_secs` while the API is reachable, and within the 600 s stale bound if the rotation lands during an outage. Ingest still verifies the previous key until it is explicitly revoked (`docs/spec.md` §7), so the stale edge does not widen token acceptance.

### A-20 — edge identity headers (low)

- Evidence: `edge/caddy/inject.go` reads configured identity headers; `spec/edge.md:69` requires gateway cookie authentication / `forward_auth` to run before turmeric. The edge cannot distinguish a trusted `forward_auth` response from an application response.
- Preconditions: a deployment exposes the edge directly without a preceding `forward_auth`.
- Disposition: accepted risk, documented at `spec/edge.md:69`; the shipped examples put the edge behind the gateway. A deployment check is the operator's contract.

### A-21 — insight predicate fan-out (low)

- Evidence: `crates/turmeric-query/src/compile.rs` expands person filters and funnel exclusions into ClickHouse expressions; the work grows with the request's defined buckets, not with tenant count.
- Preconditions: a Viewer token submits an insight with many filters over a wide range; the per-project reader runs the query.
- Disposition: accepted risk, documented at `docs/spec.md:1668-1681` (the insight contract bounds the interval to at least 1000 buckets and the compiler owns every predicate). The request is tenant-scoped; no cross-tenant effect.

### Q2 — replay reservation lifetime (low)

- Evidence: `crates/turmeric-ingest/src/quota.rs:942-952` keeps every `Contribution::Replay` reservation while batch reservations expire at charge day + 2. Each accepted chunk adds one small reservation.
- Preconditions: a long-lived process accepts many replay chunks; no replay quota cap is configured (the default is unlimited), so growth is process memory only.
- Disposition: accepted risk, documented at `docs/spec.md:573-577`. The reservation holds a chunk key, fingerprint and counters, never plaintext; admission rate bounds growth. A later item may add a retention window, but none is promised here.

### Q3 — retention accounting (low)

- Evidence: `crates/turmeric-ingest/src/retention.rs:428-473` charges the slot, key copies and `Vec` capacities but not a `Charge`'s `Contribution::Replay` heap string or hash/index node overhead.
- Preconditions: a process retains enough replay charges or map entries that node overhead matters; the 64 MiB default is a metadata budget.
- Disposition: accepted risk, documented at `docs/spec.md:447-449`; the gauge is a lower bound on resident memory, and the 64 MiB default is a metadata budget, not an RSS promise.

### Q4 — project-cache miss permits (low)

- Evidence: `crates/turmeric-control/src/project_cache.rs:27-31` allows eight concurrent misses and returns 503 after 500 ms; hits never take a permit. The positive/negative maps keep one expiry record per live entry (`project_cache.rs:49-131`).
- Preconditions: a cold or unknown-project miss flood consumes the eight permits; cache hits are unaffected, but legitimate cold lookups can wait 500 ms and then fail.
- Disposition: accepted risk, documented at `docs/spec.md:273-282` (the timeout bounds permit admission, not the database lookup; cache hits are unaffected; quota refresh shares the control pool).

## Rejected findings

- **A-22 token actor outlives issuer (low).** Evidence: `crates/turmeric-control/src/resources.rs:240-256` caps `min_role` and scopes at issuance; `crates/turmeric-api/src/control.rs:367-479` authorizes the token from its stored actor. Preconditions: an Admin mints a token for another member, then the issuer is demoted or removed; the token keeps its minted role until expiry or explicit revocation. Rejected: this is the bearer-token contract in `docs/spec.md` §10 — a token is a capability until expiry or explicit revocation, and demotion does not retroactively revoke it.
- **A-23 org Admin revokes the platform-actor token (low).** Evidence: `crates/turmeric-api/src/control.rs:107-110` exposes org token list/create/revoke; `crates/turmeric-control/src/resources.rs:240-256` lets an Admin create an actor token. Preconditions: an org Admin with `TokensWrite` lists and revokes a token bound to that org. Rejected: org Admins administer org tokens (`docs/spec.md` §10); the platform actor is not an operator secret outside that scope.
- **A-24 positional `?` binds (low).** Evidence: `crates/turmeric-api/src/events.rs:135-160` and `:263-278` build SQL with `?` placeholders and call `.bind(...)`; no value is formatted into the string. Preconditions: a caller controls an event name, session id or timestamp value. Rejected: the ClickHouse client serializes each bind as an escaped literal; the query shape is fixed.
- **A-25 quota evidence query (low).** Evidence: `crates/turmeric-ingest/src/quota.rs:385-397` freezes one day's reservations and calls `read_evidence` once per day; `crates/turmeric-store/src/usage.rs:159-169` binds them as one `Array(String)` and groups over one project/day. Preconditions: a project has many retained contributions in one day. Rejected: the candidate set is this process's pruned ledger (batch: day + 2; replay: lifetime but one per accepted chunk), and refresh is serialized per project.
- **A-26 dev compose (low).** Evidence: `deploy/dev/compose.yaml:16-17,31-32,50-52,77-78` publishes Postgres, NATS, ClickHouse and MinIO on all host interfaces. Preconditions: a developer runs the dev compose on a host reachable by others. Rejected: it is a local development file, not a deployment artifact; production uses the Helm chart and `docs/spec.md` §19.

## Hardening notes (not findings)

- `Dockerfile`/`deploy/ci/Dockerfile` install bun with a version-pinned `curl | bash` and no checksum. It runs only in builder stages; the runtime copies the binary. Accepted as a builder-only supply-chain risk; proposal 656 covers digest pinning of promoted images.
- `turmeric.ingest.warnings` uses `ch_project_id` as a label. It is a bounded public tenant key (`^[a-z0-9_-]{1,64}$`), not payload; the series grows with tenant count. Accepted.
- Object-storage `Error::Status` logs the S3 XML body; signatures live in the presigned query string, not that body. Accepted.
- NATS URL Debug output includes userinfo. Accepted until the Secret-backed URL lands with proposal 654.
- `turmeric_sid`/`turmeric_did` omit `Secure` on HTTP; `spec/edge.md:65` says cookies use `Secure` on HTTPS, so this is documented behavior of an HTTP deployment.
- Cross-origin iframe replay capture (`sdk/browser/src/recorder.ts:73`) was outside the covered replay boundary; it is filed with proposal 657's follow-up family and has no demonstrated exploit here.

## Verification

Run on the MR branch head with the CI image; service tests use `TURMERIC_REQUIRE_SERVICES=1`.

| Command | Result |
|---|---|
| `cargo test -p turmeric-query --test formula formula_sql_length_is_bounded` | pass (failed on the audited head) |
| `cargo test -p turmeric-protocol --test redaction` | 8 passed |
| `cargo test -p turmeric-symbolicate --test symbolicate` | 6 passed |
| `cargo test -p turmeric-symbolicate --lib parse_rejects_a_source_id_past_the_source_table` | pass |
| `cargo test -p turmeric-ingest --lib` | 83 passed |
| `cargo test -p turmeric-ingest --test replay_services shred_evicts_retained_replay_on_every_ingest_replica` | pass, including the 410 retry |
| `cargo test -p turmeric --bin turmeric` | 7 passed |
| `cargo clippy --workspace --all-targets --all-features -- -D warnings` | pass |
| `cargo fmt --all --check` | pass |
| `cd sdk/browser && bun test` | 543 passed (34 files) |

The regression tests were also run on the audited tree before the fixes: the formula, card, encoded-email, sourcemap, replay-asset, shred and KEK tests failed there. The access-policy, usage-span, dashboard and NATS findings are split, not claimed fixed.
