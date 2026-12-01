# Whole-repository security audit — 2026-11

- Item: 638 (`cicada/item-638`)
- Audited commit: `6148707050cb5871118320e9bd7e9e02cadf0539` (merge base of `origin/main` at audit start). The follow-up source review for this report used integrated main `9663b8f3911556282448775fbf04c32faad809e2`, which adds other-goal work (including item 627), and the branch head named in the MR.
- Scope: every tracked subsystem at the audited commit — Rust workspace (`turmeric-{api,control,store,ingest,query,symbolicate,protocol,chaccess,token,telemetry,objects}` and `bins/turmeric`), the browser SDK, the Caddy module, the Svelte UI, Helm/dev deployment and CI/Dockerfiles, protocol/spec/schema/SQL, and the operator docs. Security-relevant specs: `docs/spec.md`, `spec/edge.md`, `spec/replay.md`, `spec/redaction-vectors.json`.
- Method: the `security-audit` skill. A coverage ledger enumerated every boundary and attack class; eight first-wave hunters and four second-wave hunters reviewed the uncovered seams. Every candidate was re-read against the source and, where executable, reproduced with a failing test. A separate verifier judged each confirmed finding (severity, confidence, exploitability). Fixes are on this MR with a regression that fails on the audited commit and passes on the MR head.
- Environment: Linux x64; Rust 1.99.0 and bun 1.3.14 (CI image); Postgres, NATS JetStream, ClickHouse and MinIO for service tests. Commands were run through `ci_exec` on the pushed branch. Service tests use `TURMERIC_REQUIRE_SERVICES=1`.

This report is the item's central deliverable. Findings are fixed in this MR, split to a filed proposal, tracked by another in-flight item, rejected with evidence, accepted as a documented risk, or confirmed open when a proposed fix was dropped. The spec sections named under "accepted risk" are the record. Q1 is fixed in code and the contract is updated; Q2 is confirmed open pending policy question 427; Q3 is rejected after fixing its replay midnight path; Q4 remains the documented permit trade-off.

## Summary

| ID | Severity | Finding | Disposition |
|---|---|---|---|
| A-01 | high | Formula rendering expands exponentially into unbounded SQL | fixed — `formula_sql_length_is_bounded` |
| A-02 | medium | Text card redaction can leave the tail of a PAN when a false-prefix window overlaps it | fixed — `overlapping_card_windows_are_merged`, `a_card_beside_another_digit_group_is_redacted`, `every_card_in_a_run_is_redacted` |
| A-03 | low | Encoded email/card delimiters bypass the text floor | fixed — `form_encoded_contacts_are_redacted` |
| A-04 | medium | Error-frame symbolication reads sourcemaps without charging the budget | fixed — `distinct_missing_maps_are_fetched_within_a_batch_budget` |
| A-05 | low | A replay chunk can name unbounded distinct assets | fixed — `a_chunk_with_too_many_assets_is_refused` |
| A-06 | low | A shredded replay chunk keeps its quota reservation | fixed — `releasing_a_shredded_first_attempt_drops_its_reservation`, service shred test |
| A-07 | low | A malformed replay KEK entry echoes key material into the startup error | fixed — `a_malformed_replay_kek_entry_does_not_echo_key_material` |
| A-08 | high | A sourcemap id sizes an index vector without a table bound | fixed — `parse_rejects_a_source_id_past_the_source_table` |
| A-09 | medium | A released shredded chunk retried as 503 instead of 410 | fixed — the same shred service test retries |
| A-10 | high | Data reads never apply an assigned effective-access policy | tracked by item 608 (other goal, in flight) |
| A-11 | medium | Replay asset HEAD/PUT fan-out stays serial under the count cap | split — proposal 664 |
| A-12 | medium | Lookup-table retained rows are unbounded under the project lock | split — proposal 651 |
| A-13 | medium | Org audit export has no cursor page bound | split — proposal 652 |
| A-14 | medium | Dashboard ECharts tooltip renders stored event names as HTML | rejected — pinned ECharts 6.0.0 encodes names |
| A-15 | medium | NATS broker trust and producer tenant binding | split — proposals 660, 663 |
| A-16 | medium | The SDK renews queued batches under the next browser identity | split — proposal 655 |
| A-17 | medium | CI image promotion retags without binding the digest | split — proposal 656 |
| A-18 | low | Sourcemap listing and active batch lifecycles have no process bound | split — proposals 661, 662 |
| A-19 | low | Edge stale cache can mint with a rotated key for up to 600 s | accepted risk — `docs/spec.md:292-298` |
| A-20 | low | Edge identity headers rely on a preceding `forward_auth` | accepted risk — `spec/edge.md:69` |
| A-21 | low | Insight person/funnel predicates multiply per-row work | accepted risk — `docs/spec.md:1668-1681` |
| A-22 | low | A token keeps its minted actor role after the issuer is demoted | rejected — bearer-token contract |
| A-23 | low | An org Admin can revoke the platform-actor token bound to the org | rejected — org administration contract |
| A-24 | low | Events/counts rely on ClickHouse-client `?` bind escaping | rejected — client serializes bind values |
| A-25 | low | Quota evidence binds a whole day's identities into one query | rejected — bounded by retained state and the refresh mutex; cross-ref Q2 |
| A-26 | low | Dev compose publishes services on all interfaces | rejected — local dev artifact |
| A-27 | low | Usage reads accept an arbitrary date span | rejected — one grouped row per day, bound by stored dates |
| Q1 | low | A retained retry re-derives `client_ts` from the retry body | fixed — `a_retained_retry_keeps_the_first_client_ts`; contract updated |
| Q2 | medium | Evaluator request decisions and replay reservations are outside the byte budget | confirmed open — proposal 669 dropped; policy question 427 |
| Q3 | medium | Cross-tenant retention churn changes a finished batch decision or retry outcome | rejected — recovery, eviction and midnight replay tests |
| Q3b | low | Retention accounting excludes allocator/hash-index overhead | accepted risk — `docs/spec.md:450-452` |
| Q4 | low | Project-cache misses can starve on eight shared permits | accepted risk — `docs/spec.md:273-282` |

## Fixed findings

### A-01 — formula template expansion (high)

- Evidence: `crates/turmeric-query/src/compile_formula.rs:12,44,67` and `crates/turmeric-query/src/formula.rs:29`. `render` recursed with no output bound; a right-nested division re-emits its right subtree three times, so a ~30-character formula at depth 8 is ~131 KB and depth 14 ~96 MB. `crates/turmeric-query/src/compile.rs:655` rendered before any bound existed.
- Preconditions: any Viewer-scoped token with `QueryRead`; one `POST /api/v1/projects/{id}/queries`. Compilation runs synchronously in the shared API process.
- Fix: `render` checks each node's computed rendered length with `checked_add`/`checked_mul` before `format!`, refuses anything over 64 KiB with `InsightError::FormulaTooLarge` (400, code `formula-too-large`), and never materializes the rejected node.
- Regression: `cargo test -p turmeric-query --test formula formula_sql_length_is_bounded` — failed on the audited head at the 64 KiB assertion for the depth-10 case, passes now (3/3).

### A-02 — card beside another digit group (medium)

- Evidence: `crates/turmeric-protocol/src/redact.rs:180-274`, `sdk/browser/src/redact.ts:206-307`. The candidate spans up to 19 digits, so `4111 1111 1111 1111 12/25` failed whole-candidate Luhn and passed through; `crates/turmeric-ingest/src/normalize.rs:377` stores the result. A leading group can also form a Luhn-valid window that overlaps the real PAN: `111111111111+4111 1111 1111 1111` made the old walk redact the first 16 digits and leave the PAN's last 12.
- Preconditions: a captured same-origin form/text body, error message or replay text containing a PAN next to an expiry, CVV, leading group or a second card.
- Fix: both floors walk runs of digits, treat space/tab/`+`/`-`/`%20` as separators, collect every Luhn-valid 13-19 digit window of whole runs, and merge overlapping windows before redacting the union. `%20` is one alternative, so its `2` and `0` are never digits. The SDK scan is a linear single pass; it no longer runs a counted regex over 150 KB bodies.
- Regression: `cargo test -p turmeric-protocol --test redaction` 9/9 (`a_card_beside_another_digit_group_is_redacted`, `every_card_in_a_run_is_redacted`, `overlapping_card_windows_are_merged`, plus the shared vectors); the SDK suite covers both cards, the overlap case and idempotency.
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

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs:513-555` and `crates/turmeric-ingest/src/quota.rs:781-805`. The Shredded arm zeroed the residual with `DefiniteFailure` but kept the reservation, and replay reservations are never pruned.
- Preconditions: a token holder submits distinct chunk ids for an already-shredded session; with a finite `max_replay_bytes_per_day`, later chunks of that project are refused, and each attempt pins a permanent metadata entry.
- Fix: the tombstone is checked first; when the prior outcome is absent or already `DefiniteFailure`, `Evaluator::release` removes the reservation, updates `reservation_days` and retotals the day. `release` refuses a possibly-published reservation. `Ambiguous` is recorded only after the tombstone check and before the chunk write.
- Regression: `cargo test -p turmeric-ingest --lib releasing_` (two unit tests) proves the entry is gone for an unattempted and a definite-failed chunk; the live-service shred test still asserts reservation release and the 410 retry.

### A-07 — replay KEK echo (low)

- Evidence: `bins/turmeric/src/config.rs:438-452` (parse) and `:668-675` (validate). A `TURMERIC_REPLAY_KEKS` entry without `kid=` stored the raw entry as the map key, and the decode error formatted the key.
- Preconditions: an operator sets `TURMERIC_REPLAY_KEKS` to key text without the `kid=` prefix; startup fails and the error reaches container logs.
- Fix: a separator-less entry keeps neither half; validation reports only the 1-based entry position (`replay kek entry N is not a valid key`), never the kid or value. Any UTF-8 kid, including a 36-character UUID, is accepted again, so existing deployments upgrade.
- Regression: `cargo test -p turmeric --bin turmeric` 7/7, including the four malformed shapes and `a_uuid_replay_kek_id_still_loads`.

### A-08 — sourcemap source-id index (high)

- Evidence: `crates/turmeric-symbolicate/src/lib.rs:1340` (`dense_id` resized `seen` to `raw + 1`) with `check_map_elements` counting elements, separators and owned bytes but never a segment field's magnitude. One mapping inside a 16 MiB body could demand a multi-gigabyte allocation in the shared worker.
- Preconditions: a member with `SourcemapsWrite` uploads a map with one mapping whose source/name id is far past the table; any later error resolves to it.
- Fix: before `dense_id`, a token's source id and name id must be present in the parser's source/name table; an out-of-table id is `InvalidMap`. `dense_id` is then bounded by the table, and the existing element budgets bound the table.
- Regression: `parse_rejects_a_source_id_past_the_source_table` (a VLQ-encoded id of 1,000,000 against one source).

### A-09 — shredded retry 503 (medium)

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs:520-571`. The old order checked `publishable` before the tombstone. After A-06's terminal outcome, the retained decision is still Accepted but the outcome is `DefiniteFailure`; `publishable` rejects it, so the handler mapped the retry to 503 and the SDK retried the oldest chunk forever.
- Preconditions: the first 410 is unobserved (for example a `sendBeacon`), then the same chunk retries on the same replica and day.
- Fix: `open_session` runs before `publishable`; the tombstone proves the session is shredded, so `store_locked` releases the reservation and returns 410. A retry after the release admits a new reservation, sees the tombstone and releases it again. `publishable` still gates a non-shredded store.
- Regression: the shred service test retries the released chunk and asserts `"session shredded"` (it failed with `"replay not publishable"` before the reorder).


## Other dispositions

Each item below is confirmed on the audited commit unless the disposition says otherwise. Split items name their proposal; one item is tracked by another goal; Q1 is fixed in this MR and its contract is updated; Q2 is confirmed open; Q3's batch effects are rejected and its replay residual is accepted.

### A-10 — effective access is never applied (high) — tracked by item 608

- Evidence: `crates/turmeric-control/src/access.rs:483` defines `resolve_effective_access`; the only callers are `crates/turmeric-control/tests/access_policies.rs`. `crates/turmeric-api/src/events.rs` (`list`, `counts`), `crates/turmeric-api/src/queries.rs` (`submit`, `read`) and `crates/turmeric-api/src/runner.rs` authorize role and scope, then read through the unrestricted project reader.
- Read paths item 608 must cover: `GET /api/v1/events`, `/events/counts`, `POST` and `GET` project queries, the async query runner re-resolving the submitter's current access (persisted jobs carry a principal label string only), replay stream and asset routes.
- Preconditions: a policy is bound to a member/service account. No HTTP, bootstrap or MCP surface can create or assign a policy on main (`docs/spec.md:1391-1395`), so this is a sequencing gap, not an activated admin fail-open. Once assigned, the ordinary Viewer token still reads every row, and a tombstoned assignment must fail closed.
- Disposition: tracked by item 608 (other goal, in flight). It already wires `resolve_effective_access`, `ReadCapability`, `restricted_descriptor` and fail-closed `restricted_reader_unavailable` across these paths; its reviewer must check none is missed.

### A-11 — replay asset write fan-out (medium) — proposal 664

- Evidence: `crates/turmeric-ingest/src/replay_quota.rs` admits one HEAD per asset and `store_chunk` one conditional PUT per asset, each with only a per-call timeout and no overall deadline. `MAX_CHUNK_ASSETS` (created by this item) bounds the count at 1024.
- Preconditions: an authenticated ingest token; one accepted chunk with many assets. The loop holds the per-chunk publication lock and the uncapped reqwest client for its duration. It is 2N-3N serial calls, not a cross-tenant lock.
- Disposition: split — proposal 664, blocked by this item because `MAX_CHUNK_ASSETS` exists only on this branch. Fix is bounded concurrency plus one overall deadline.

### A-12 — retained lookup rows (medium) — proposal 651

- Evidence: `crates/turmeric-control/src/definitions.rs:71` (`put_definition`) takes `FOR UPDATE` on the project row and runs one INSERT per row; `crates/turmeric-control/src/definition_mirror.rs:22` (`definition_mirror_page`) aggregates every retained key under the same lock. `DefinitionInput::validate` checks key shape and value type only. No row cap exists in the migration or schema.
- Preconditions: any member with `definition:write` sends one PUT with a large row map inside the body cap. Rows are never hard-deleted, so tombstones count against the same definition.
- Disposition: split — proposal 651. Bound the retained live plus tombstoned union per definition, document the cap, and return 400 over it.

### A-13 — org audit export page bound (medium) — proposal 652

- Evidence: the org audit JSON/OCSF export accepts a caller-chosen range with no cursor page cap; the list already orders by `at,id`.
- Preconditions: an Admin token with the audit scope; one request for a wide range. The usage endpoint is a separate case: its SQL groups one row per day and the stored `Date` bounds the result shape, so it is recorded as A-27, not a span finding here.
- Disposition: split — proposal 652. Add bounded cursor pages for the org audit JSON/OCSF export; do not add an arbitrary usage date-span cap.

### A-14 — ECharts tooltip and dashboard headers (medium) — rejected

- Evidence: `ui/bun.lock` pins `echarts@6.0.0` with SHA-512 `Tte/grDQRiETQP4xz3iZWSvoHrkCQtwqd6hs+mifXcjrCuo2iKWbajFObuLJVBlDIJlOzgQPd1hsaKt/3+OMkQ==`. The default axis tooltip flows through `seriesFormatTooltip.js:78-96` into `tooltipMarkup.js:163-234`, whose `wrapInlineNameHTML` encodes the name with `encodeHTML` before insertion. `ui/src/lib/chart.ts:12` has no custom HTML formatter, and the legend is Canvas.
- Preconditions: a project member opens the dashboard and a stored event name is attacker-controlled. The claimed stored-event XSS is not reachable through the default tooltip sink.
- Disposition: rejected with the pinned dependency evidence. Missing CSP/nosniff/referrer is defense-in-depth only, not this finding; a blanket CSP must not break SvelteKit bootstrap.

### A-15 — NATS broker trust and tenant binding (medium) — proposals 660, 663

- Evidence: the shipped Helm defaults render a NATS URL with no credential; only a supplied `nats://user:pass@…` override puts userinfo in the rendered ConfigMap. `crates/turmeric-store` derives tenant identity from the payload; `crates/turmeric-ingest` publishes every channel with a project subject but no producer-bound tenant check.
- Preconditions: an attacker with cluster-internal network access to 4222 or a substituted NATS service. This is not reachable from the public edge alone. The defaults do not prove production is unauthenticated.
- Required boundary: `docs/spec.md:623` requires one NATS account for Turmeric services only, credentials from OpenBao, and a CiliumNetworkPolicy restricting 4222 to Turmeric pods. `docs/spec.md:2356-2371` and `docs/decisions.md:3-6` assign the namespace, account, Cilium and OpenBao provisioning to aether/tofu; Turmeric ships artifacts and consumes `existingSecret`. That requirement is unwaived, not an accepted bypass.
- Verification limitation: the actual aether integration revision, redacted Helm/account/Secret references, OpenBao provenance, additive Cilium policies and auth/network denial probes were not available (no cluster context or canonical core-aether remote). Do not claim cluster isolation. Proposals 660 (Secret/log credential cutover and diagnostic URL disclosure) and 663 (all-channel subject/payload tenant equality) are the bounded existing-contract tranche; neither authenticates a compromised broker or adds a signed internal protocol.
- Disposition: split — proposals 660, 663; production verification remains open and is not satisfied by the two slices.

### A-16 — queued batches across an identity change (medium) — proposal 655

- Evidence: the SDK never signs batches; ingest verifies a short-lived server token. On the same session, a renewal under a different browser authentication supplies a new `claims.user`, and ingest overrides each record's `distinct_id` with it. Persisted event, diagnostic and replay queues therefore have no capture-time principal binding.
- Preconditions: two accounts share a browser profile and the first account has queued work when the renewal happens; this is not a cross-tenant read escalation.
- Disposition: split — proposal 655. Persist the capture-time principal and compare all actual send tokens; drop mismatches, including an offline restart without a reset, across every queue and legacy unbound entries.

### A-17 — CI image promotion (medium) — proposal 656

- Evidence: the promotion job retags the mutable inputs-hash image without recording the built digest; `deploy/ci/Dockerfile` is the trusted image base.
- Preconditions: an actor who can push a substituted image to the registry tag between build and promotion.
- Disposition: split — proposal 656. Publish the pushed/selected manifest digest artifact, promote by digest source, fail hard on a mismatch, and start downstream jobs from the digest-pinned image. This fixes the promotion TOCTOU/integrity gap, not pre-poisoned cache provenance; registry credentials and policies are outside the repository evidence.

### A-18 — sourcemap listing and active batch lifecycles (low) — proposals 661, 662

- Evidence: `crates/turmeric-api/src/sourcemaps.rs` lists a project's maps and builds the full response in memory; `crates/turmeric-ingest/src/pipeline.rs` expands and parses up to the 4 MiB body before quota admission with no in-process semaphore. These are separate: a listing response buffer and an active payload lifecycle.
- Preconditions: a member with `SourcemapsWrite` uploads many maps, or an authenticated client sends many large batches concurrently.
- Disposition: split — proposal 661 bounds active batch lifecycles (permits before body read through payload lifetime, immediate 503 when full) and proposal 662 bounds the sourcemap listing response. The persistent per-project sourcemap inventory budget is a distinct product policy and remains OPEN outside this tranche; neither slice establishes it.

### A-27 — usage read span (low) — rejected

- Evidence: `crates/turmeric-api/src/control.rs:618-644` accepts a date pair, but `crates/turmeric-store/src/usage.rs:106` groups by day and reads at most one row per day from stored dates. A query for a wider span changes the row count by one per day, not by raw-event count. Item 627 (other goal) moves usage reads onto the capped per-project reader.
- Preconditions: a Viewer token with `MeteringRead`; the response is bounded by the number of days the database has, not by an arbitrary event span.
- Disposition: rejected. The org audit export remains A-13/proposal 652.

### Q1 — retry `client_ts` (low) — fixed

- Evidence: `crates/turmeric-ingest/src/quota.rs:99-120` now carries both the first attempt's corrected `ts` (`retained_ts`) and its raw `client_ts` on `Charge`. `admit_new` measures a network body through `delivery_ts` (`crates/turmeric-ingest/src/batch_quota.rs:265-326,381-404`) before pinning the retained `client_ts`; `apply_projection` (`batch_quota.rs:713-792`) pins `client_ts` after its body lookup. The retry body's timestamp is only used to find a body in that attempt.
- Preconditions: a matching logical retry of a retained batch whose record was already admitted; the retry body carries a different raw timestamp.
- Downstream: ClickHouse `MergeTree` deduplication is block-hash based for these inserts, so a changed `client_ts` changed the stored block and defeated dedup. Pinning both columns keeps the stored row identical.
- Fix and regression: `a_retained_retry_keeps_the_first_client_ts` sends a different wire `ts` on an event retry and asserts both `ts` and `client_ts` equal the first attempt. `evicted_record_metadata_keeps_the_reserved_network_charge` does the same for a repacked network record and asserts its body is still published without another charge. The spec contract at `docs/spec.md:421-428` and `:441-450` now promises both timestamps unchanged.

### Q2 — evaluator ledger memory outside the byte budget (medium) — confirmed open

- Evidence: `[ingest] quota_retention_bytes` (`bins/turmeric/src/config.rs:165`, default 64 MiB) accounts only the adapter's `Retention` entries (`crates/turmeric-ingest/src/retention.rs:431-473`). The evaluator keeps a separate `State` (`crates/turmeric-ingest/src/quota.rs:279-297`): `requests` holds every unique `batch_id` decision for 48 h, including quota-rejected variants (`admit` at `:620-631`), and `reservations` holds accepted batch charges through charge day + 2 plus every accepted replay charge for the process lifetime. `State::prune` (`:981-1010`) is time-based; it has no byte or cardinality cap. There is no request-rate limit in the ingest path.
- Per-entry cost measured in the CI image by a temporary `size_of` probe: `Charge` 120 B, `Request` 96 B, `RequestId` 24 B, `Reservation` 168 B, plus owned key/charge vectors and HashMap/BTreeMap nodes. A first decision stores the charge vector twice (the request's `charges` and its `decisions` entry), so a 500-record channel costs about 120 KiB in charges per variant before the key and index overhead; the pipeline allows up to 500 records in each of events, network, errors and vitals, so one request can carry up to 2,000 charges. Replay adds a 168 B reservation plus the chunk key and `reservation_days` vector per accepted chunk.
- Rate controls that exist: raw body 512 KiB, decompressed body 4 MiB, 500 records per channel, JSON depth 32, and body/HTTP timeouts. These bound one request, not cumulative unique ids. A token holder can create unique batch ids (including ones that quota rejects) at request rate for 48 h, and unique accepted replay chunk ids for the process lifetime. This is shared ingest process memory on one replica.
- Disposition: confirmed open. Proposal 669 was dropped: a finite eviction of the evaluator ledger would break the retained-decision and replay-reservation semantics at `docs/spec.md:433-450`. No child item exists. The remaining policy choice is operator question 427. A finite admission quota does not cap rejected-id or replay metadata, and the spec no longer claims admission rate bounds growth (`docs/spec.md:593-596`). Severity is medium: availability/memory pressure on the shared replica, no cross-tenant data read.

### Q3 — cross-tenant retention churn (medium) — rejected

- Evidence: the adapter's process-wide LRU (`crates/turmeric-ingest/src/retention.rs`) holds only adapter copies. A retry first checks its own batch entry, then `Evaluator::retained_variant` (`crates/turmeric-ingest/src/quota.rs:889-919`) and `retained_reservation` (`:848-863`). Retention eviction does not touch evaluator state; the only release path is a proven-unattempted shredded replay (`Evaluator::release`, `quota.rs:781-805`), which another project's churn cannot call.
- Finished batch decisions: `byte_eviction_recovers_the_evaluators_finished_decision` and `an_evicted_rejected_batch_stays_rejected_after_the_quota_rises` evict the adapter entry with `retention.shrink(0)` and assert the accepted/final-rejected decision is unchanged. `evicted_record_metadata_keeps_the_reserved_network_charge` covers the record entry, including a retry whose raw timestamp differs from the first attempt and still publishes the reserved body; `a_changed_network_payload_after_eviction_is_a_conflict` shows the only conflict is a changed logical payload, which is the sender's own change. `an_evicted_degraded_batch_is_accepted_again_with_new_skew` is the body-free retry the lens claimed would 503: it is accepted with the retained decision and charges.
- Interrupted preparation: an earlier rejection is not a final variant. `retained_variant` returns `None`, the retry resumes the ladder through `admit_new`, and rejected variants never inserted a reservation. `an_unfinished_degradation_resumes_on_retry` covers the failed read between variants. An unfinished step may be re-decided against the current quota, but it is not a finished decision and cannot double-charge; no reservation exists for the rejected variant.
- Replay: adapter eviction makes the retry a new admission for its corrected timestamps, but `admit_new` now reuses the existing reservation's charge day (`crates/turmeric-ingest/src/replay_quota.rs:386-407`). A restamped `sent_at` that moves `first_ts` across UTC midnight therefore cannot add a second day's reservation; growth beyond the existing reservation is refused by `admit`. `an_evicted_replay_retry_keeps_one_reservation_across_midnight` covers the midnight case. A shredded first attempt releases its reservation, and the retry admits and releases again (A-06/A-09).
- Boundaries: adapter request/replay entries and evaluator request decisions expire 48 h after first preparation; record identities at charge day + 3; batch reservations at charge day + 2; replay reservations last for the process lifetime except released shreds. Cross-tenant churn can evict the adapter copy earlier, causing re-normalization and CPU work, but not a decision, charge, reservation drop, 503 or conflict for an identical logical retry. The metadata/CPU cost is Q2/Q3b.
- Disposition: rejected with the source path and the named tests. The earlier lens claim that a victim's degraded batch retry returns 503 is contradicted by `an_evicted_degraded_batch_is_accepted_again_with_new_skew`; the replay midnight overcount is fixed rather than accepted.

### Q3b — retention accounting overhead (low) — accepted risk

- Evidence: `crates/turmeric-ingest/src/retention.rs:431-473` charges the slot, three key copies, the charge vectors and each replay charge's `Contribution::Replay` string capacity. It does not include HashMap/BTreeMap node overhead or allocator slack. The `Charge` size is 120 B in the CI image, including the new `client_ts`.
- Preconditions: a process retains enough charges or map entries that node/allocator overhead matters; the 64 MiB default is a metadata budget.
- Disposition: accepted risk, documented at `docs/spec.md:450-452`; the gauge is a lower bound on resident memory, not an RSS promise. The earlier report incorrectly said replay identity heap was omitted.

### Q4 — project-cache miss permits (low) — accepted risk

- Evidence: `crates/turmeric-control/src/project_cache.rs:27-31` allows eight concurrent misses and returns 503 after 500 ms; hits never take a permit. The positive/negative maps keep one expiry record per live entry; the database work itself has no query deadline.
- Preconditions: a cold or unknown-project miss flood consumes the eight permits; legitimate cold lookups can wait 500 ms and then fail. Cache hits are unaffected, and quota refresh shares the same control pool.
- Disposition: accepted risk, documented at `docs/spec.md:273-282`. The timeout bounds permit admission, not the database lookup; this is a current capacity boundary, not a throughput promise.

## Accepted risks

### A-19 — edge stale signing key (low)

- Evidence: `edge/caddy/edgeconfig.go:106` sets `staleUntil = freshUntil + 600s` and serves that snapshot on any refresh failure. `spec/edge.md:23` said rotation becomes visible within `max_age_secs`, which is only true while the API is reachable.
- Preconditions: a signing key is rotated during an edge refresh outage; the edge keeps minting tokens with the old key until the next successful fetch (at most 600 s past freshness).
- Disposition: accepted risk, documented at `docs/spec.md:292-298` and `spec/edge.md:23`. Rotation is visible within `max_age_secs` while the API is reachable, and within the 600 s stale bound if the rotation lands during an outage. The serving code is unchanged. Ingest still verifies the previous key until it is explicitly revoked (`docs/spec.md` §7), so the stale edge does not widen token acceptance.

### A-20 — edge identity headers (low)

- Evidence: `edge/caddy/inject.go` reads configured identity headers; `spec/edge.md:69` requires gateway cookie authentication / `forward_auth` to run before turmeric. The edge cannot distinguish a trusted `forward_auth` response from an application response.
- Preconditions: a deployment exposes the edge directly without a preceding `forward_auth`.
- Disposition: accepted risk, documented at `spec/edge.md:69`; the shipped examples put the edge behind the gateway. A deployment check is the operator's contract.

### A-21 — insight predicate fan-out (low)

- Evidence: `crates/turmeric-query/src/compile.rs` expands person filters and funnel exclusions into ClickHouse expressions; the work grows with the request's defined buckets, not with tenant count.
- Preconditions: a Viewer token submits an insight with many filters over a wide range; the per-project reader runs the query.
- Disposition: accepted risk, documented at `docs/spec.md:1668-1681` (the insight contract bounds the interval to at least 1000 buckets and the compiler owns every predicate). The request is tenant-scoped; no cross-tenant effect.

## Rejected findings

- **A-22 token actor outlives issuer (low).** Evidence: `crates/turmeric-control/src/resources.rs:240-256` caps `min_role` and scopes at issuance; `crates/turmeric-api/src/control.rs:367-479` authorizes the token from its stored actor. Preconditions: an Admin mints a token for another member, then the issuer is demoted or removed; the token keeps its minted role until expiry or explicit revocation. Rejected: this is the bearer-token contract in `docs/spec.md` §10 — a token is a capability until expiry or explicit revocation, and demotion does not retroactively revoke it.
- **A-23 org Admin revokes the platform-actor token (low).** Evidence: `crates/turmeric-api/src/control.rs:107-110` exposes org token list/create/revoke; `crates/turmeric-control/src/resources.rs:240-256` lets an Admin create an actor token. Preconditions: an org Admin with `TokensWrite` lists and revokes a token bound to that org. Rejected: org Admins administer org tokens (`docs/spec.md` §10); the platform actor is not an operator secret outside that scope.
- **A-24 positional `?` binds (low).** Evidence: `crates/turmeric-api/src/events.rs:135-160` and `:263-278` build SQL with `?` placeholders and call `.bind(...)`; no value is formatted into the string. Preconditions: a caller controls an event name, session id or timestamp value. Rejected: the ClickHouse client serializes each bind as an escaped literal; the query shape is fixed.
- **A-25 quota evidence query (low).** Evidence: `crates/turmeric-ingest/src/quota.rs:385-397` freezes one day's reservations and calls `read_evidence` once per day; `crates/turmeric-store/src/usage.rs:159-169` binds them as one `Array(String)` and groups over one project/day. Preconditions: a project has many retained contributions in one day. Rejected: the candidate set is this process's pruned ledger (batch: day + 2; replay: lifetime but one per accepted chunk), and refresh is serialized per project. This bounds one query's candidate set; it is not a cardinality bound on the evaluator ledger, which is Q2.
- **A-26 dev compose (low).** Evidence: `deploy/dev/compose.yaml:16-17,31-32,50-52,77-78` publishes Postgres, NATS, ClickHouse and MinIO on all host interfaces. Preconditions: a developer runs the dev compose on a host reachable by others. Rejected: it is a local development file, not a deployment artifact; production uses the Helm chart and `docs/spec.md` §19.

## Hardening notes (not findings)

- `Dockerfile`/`deploy/ci/Dockerfile` install bun with a version-pinned `curl | bash`; the checksum defect is fixed on integrated main by item 627, not by this MR. It runs only in builder stages; the runtime copies the binary.
- `turmeric.ingest.warnings` uses `ch_project_id` as a label. It is a bounded public tenant key (`^[a-z0-9_-]{1,64}$`), not payload; the series grows with tenant count. Accepted.
- Object-storage `Error::Status` logs the S3 XML body; signatures live in the presigned query string, not that body. Accepted.
- NATS URL Debug output includes userinfo. Accepted until the Secret-backed URL lands with proposal 660.
- `turmeric_sid`/`turmeric_did` omit `Secure` on HTTP; `spec/edge.md:65` says cookies use `Secure` on HTTPS, so this is documented behavior of an HTTP deployment.
- The `%40` email-scanner coverage in this MR overlaps the same fix on integrated main from item 627; both use the shared vectors and this branch's regression must not be dropped at merge. Cross-origin iframe replay capture (`sdk/browser/src/recorder.ts:73`) was outside the covered replay boundary; it has no demonstrated exploit or actionable owner here and remains a coverage limitation, not a filed follow-up.

## Verification

The last completed CI-image run was at `d8ec3464`. The body/replay fixes changed code after it; the MR pipeline at `ae15567a` runs the required locked service gate and the SDK job. Rows below marked “pending” are not claimed as passes.

| Command | Result |
|---|---|
| `cargo fmt --all --check` | pass |
| `cargo metadata --locked --no-deps --format-version 1` | pass |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | pass |
| `cargo test -p turmeric-protocol --test redaction` | 9 passed |
| `cargo test -p turmeric-ingest --lib releasing_` | 3 passed (both new release tests) |
| `cargo test -p turmeric-ingest --test batch_quota a_retained_retry_keeps_the_first_client_ts` | pass at `d8ec3464` |
| `cargo test -p turmeric-ingest --test batch_quota evicted_record_metadata_keeps_the_reserved_network_charge` | pending at `ae15567a`; the test now changes the retry's raw `ts` |
| `cargo test -p turmeric-ingest --lib an_evicted_replay_retry_keeps_one_reservation_across_midnight` | pending at `ae15567a` |
| `TURMERIC_REQUIRE_SERVICES=1 cargo test --workspace --locked` | started at `d8ec3464` with services; the shared sandbox was killed after 13 test binaries (exit 137), not a source failure. The MR pipeline reruns it at `ae15567a`. |
| `cd sdk/browser && bun test` | not run here: the CI image has no installed `@happy-dom/global-registrator`; the MR `sdk` job runs `bun install --frozen-lockfile && bunx tsc --noEmit && bun test ...`. |

Earlier runs at `15c22e04` recorded formula 3/3, symbolicate 6/6, `bins/turmeric` 7/7, redaction 8/8, ingest lib 83/83 and SDK 543/543. This refresh changed redaction (the overlap union), ingest (retained `client_ts` and replay release) and their tests, so those ingest/redaction counts are superseded by the rows above; the formula, symbolicate and binary sources were not changed by the refresh.

The regression tests were also run on the audited tree before the fixes: the formula, card, encoded-email, sourcemap, replay-asset, shred and KEK tests failed there. Access policy is tracked by item 608, the audit export and lookup/sourcemap/NATS findings are split, the ECharts XSS is rejected, and none is claimed fixed here except the named fixed findings and Q1.
