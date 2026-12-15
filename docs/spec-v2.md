# Turmeric v2 Architecture & Implementation Plan

> **Core rule:** Turmeric is the source of truth for user experience, behavioral intelligence, replay/DOM evidence, and per-product UX telemetry. External agent runtimes and Aether's sibling services are consumers and investigators of that evidence.

Turmeric stays 100% functional as a standalone, self-hosted, deterministic product with zero required external AI services — while integrating cleanly with **Daimyo** (pluggable `AgentRuntime`), **Augur** (per-product OTel UX metrics), **Meridian** (MCP), **Inquest**, **Deskplane**, **Cicada**, and **Sourcegull**.

---

## 1. Ownership Boundaries

| Capability | Turmeric owns | External owner |
| --- | --- | --- |
| **UX & behavioral capture** | Browser SDK, Caddy edge injection, release stamp, coverage flags, optional `outcome()` | Pop / app deployers (supply release header) |
| **Replay & DOM evidence** | Encrypted `rrweb` storage, time-indexed lookup, point-in-time DOM reconstruction, subtree zoom, `dom_diff`, `EvidenceRef` provenance | Deskplane / Playwright (optional on-demand PNG render) |
| **Deterministic findings & stats** | Direct-ID causal linking, statistical baselines/rates, continuous deterministic detectors (incl. instrumentation degradation), durable Findings inbox, alert evaluation, post-release verification | Augur (self-learning cross-stack neural/statistical anomaly & early-warning episodes) |
| **Per-product OTel export** | Opt-in per-project low-cardinality UX/RUM OTel metrics under each product's OTel `Resource` | OTel Collector → ClickHouse `otel.otel_metrics_*` → Augur & Grafana |
| **Agent execution** | Pluggable `AgentRuntime` trait, durable `investigations` records, portable Evidence Bundle, scoped read-only MCP grant, post-run citation verification, erasure lifecycle | **Daimyo** (initial concrete plugin); future plugins e.g. **AWS Bedrock AgentCore** |
| **Code intel, repro, remediation, incidents** | Portable `EvidenceBundle` / `Finding` contract + symbolicated stacks + verification criteria | Sourcegull, Deskplane, Cicada, Inquest, coding agents |

---

## 2. Architectural Invariants

1. **Zero in-process LLM loop:** Remove the single-shot `TURMERIC_LLM_*` chat-completion path and the fake `executor = "direct" | "daimyo"` split. All agent reasoning flows through the pluggable `AgentRuntime` trait or external MCP clients.
2. **Honest standalone mode:** When `[api.agent_runtime] kind = "none"`, Turmeric never fabricates a canned "AI investigation" — UI and API honestly report `runtime: "none"` alongside full deterministic telemetry/findings and `/mcp` instructions.
3. **Evidence provenance over invented percentages:** Every causal/analytical link carries an explicit classification — `observed`, `directly_linked`, `correlated`, or `hypothesized` — never hardcoded confidence percentages (`92%`, `88%`, etc.).
4. **Single source of truth for contracts:** Domain enums/schemas (scanner/detector kinds, ratings, insight specs, finding/evidence schemas) live in Rust and drive OpenAPI, MCP schemas/examples, UI, and `terraform-provider-turmeric` with executable CI tests.
5. **Bounded resources & cardinality:** SDK stays within `sdk/browser/size-cap.json`; per-product OTel metrics strictly exclude `session_id`, `distinct_id`, raw URLs, and error fingerprints; every replay/DOM/investigation operation has explicit byte/item/time bounds.
6. **Full data lifecycle:** Erasure API purges/invalidates derived findings, investigation artifacts, and scanner/detector results alongside events and crypto-shredded replays.

---

## 3. Pluggable `AgentRuntime` Layer (Daimyo First, AgentCore-Ready)

Replace `call_llm_chat` / `TURMERIC_LLM_*` with a clean async trait in `turmeric-api` (or a dedicated `crates/turmeric-agent` crate):

```rust
pub trait AgentRuntime: Send + Sync {
    fn kind(&self) -> &'static str; // "none" | "daimyo" | future: "agentcore"
    fn capabilities(&self) -> RuntimeCapabilities;
    async fn submit_investigation(&self, req: InvestigationRequest) -> Result<RunHandle, RuntimeError>;
    async fn poll_run(&self, handle: &RunHandle) -> Result<RunStatus, RuntimeError>;
    async fn cancel_run(&self, handle: &RunHandle) -> Result<(), RuntimeError>;
}
```

- **Configuration (`turmeric.toml` + Helm `values.yaml`):**
  ```toml
  [api.agent_runtime]
  kind = "daimyo" # "none" (default) | "daimyo" (future: "agentcore")

  [api.agent_runtime.daimyo]
  endpoint = "http://daimyo-api.daimyo.svc:80"
  org = "personal"
  agent = "turmeric-investigator"
  timeout_secs = 120
  # token / auth via env var (e.g. TURMERIC_DAIMYO_TOKEN), never hardcoded
  ```
- **`NoneRuntime` (default):** `capabilities().enabled = false`; API returns honest `501` / capability metadata instead of fake canned summaries.
- **`DaimyoRuntime` (only external runtime implemented now):**
  - Dispatches durable investigation tasks to Daimyo with the portable `EvidenceBundle` / context, explicit read-only scope, budget/timeout limits, and Turmeric MCP connection reference.
  - Polls/tracks run state (`queued` → `running` → `completed` / `failed` / `cancelled`) persisted in Postgres `investigations` (`id`, `project_id`, `finding_id?`, `session_id?`, `question`, `runtime_kind`, `external_run_id`, `status`, `report_json`, `evidence_refs`, `verified`, `error`, timestamps).
  - Runs **post-run citation verification** against Turmeric's evidence store before marking claims verified; flags unsupported citations explicitly.
- **Future extensibility (`agentcore`, etc.):** Adding AWS Bedrock AgentCore later only requires implementing `AgentRuntime` + a `[api.agent_runtime.agentcore]` config block — zero changes to UI, Findings, MCP, or Evidence contracts.

---

## 4. Per-Product OTel UX Metrics Export (Augur Integration)

Keep Decision #5 (raw product events/sessions never enter `otel.otel_logs`). Add an opt-in **per-project OTel metrics exporter** in `turmeric-worker` so Augur (and Grafana/ClickStack) get user-to-metal visibility automatically via `otel.otel_metrics_*`:

- **Per-project settings (Postgres + REST/OpenAPI + OpenTofu):**
  ```json
  "otel_export": {
    "enabled": false,
    "service_name": "orion",
    "service_namespace": "orion",
    "deployment_environment": "home"
  }
  ```
- **Entity attribution rule (per `augur/docs/entities.md`):**
  - Emit each project's metrics using a dedicated OTel `Resource` for that **target product** (`service.name`, `service.namespace`, `deployment.environment.name`, `turmeric.project_id`, `telemetry.sdk.name = "turmeric"`), separate from `turmeric-worker`'s own self-telemetry resource so Augur binds Orion UX drift to **Orion**, never to `turmeric-worker`.
  - Stamp `service.version` from normalized `release` (when present, capped cardinality).
- **Low-cardinality metric instruments:**
  - `turmeric.ux.sessions` (u64 counter, attrs: `service.version`)
  - `turmeric.ux.frustration.signals` (u64 counter, attrs: `signal.kind`, `service.version`)
  - `turmeric.ux.errors` (u64 counter, attrs: `error.kind`, `service.version`)
  - `turmeric.ux.network.requests` (u64 counter, attrs: `http.response.status_class`, `service.version`)
  - `turmeric.ux.network.duration` (f64 histogram ms, attrs: `http.response.status_class`, `service.version`)
  - `turmeric.ux.vitals.lcp`, `.inp`, `.cls`, `.ttfb` (f64 histograms, attrs: `service.version`)
  - `turmeric.ux.capture.coverage` (u64 counter, attrs: `coverage.reason`, `service.version`)
- **Strict cardinality guard:** Never emit `session_id`, `distinct_id`, raw URLs, error messages, or fingerprints as metric attributes.

---

## 5. Phased Implementation Plan (P0 → P6)

### P0 — Fix Existing Broken Contracts & Misleading Behavior
1. **MCP `describe_schema` & catalog contracts:**
   - Fix all 3 broken insight examples (`Trends`, `Funnels`, `Retention`) in `crates/turmeric-api/src/mcp/dispatch.rs` to match `crates/turmeric-query` M5 schema.
   - Add an executable unit/integration test asserting every example returned by `describe_schema` parses and compiles cleanly via `turmeric-query`.
   - Fix invalid enum descriptions in `mcp/catalog.rs` (derive valid enum values from shared Rust constants/types).
2. **Root-cause accuracy (`crates/turmeric-derive/src/root_cause.rs`):**
   - Resolve `$network_uuid`, `$error_uuid`, and `$trace_id` explicitly from event properties FIRST before falling back to temporal window heuristics.
   - Replace invented percentage confidence constants (`92%`, `88%`, `85%`, `80%`, `60%`) with explicit provenance (`observed`, `directly_linked`, `correlated`, `hypothesized`).
   - Fix false `api_failure` on slow-but-2xx requests (classify as `slow_api` / latency), fix `backend_failure` on OK spans (require error status / non-OK code), and fix `chain.last()` misclassifying when a JS error follows a backend span.
3. **Repro bundle selector extraction (`crates/turmeric-derive/src/repro.rs`):**
   - Fix element selector parsing to match `@turmeric/browser`'s actual wire schema (`tag`, `id`, `classes`, `attributes`) rather than legacy PostHog keys (`tag_name`, `attr__*`).
4. **Replay time-window chunk selection (`crates/turmeric-api/src/replay.rs`):**
   - Push `since_ms` / `until_ms` filtering into ClickHouse `replay_index` (`last_ts >= since AND first_ts <= until`) BEFORE applying `.take(max_chunks)` so inspecting late moments in long sessions works reliably.
5. **Statistical / denominator fixes (`compare.rs`, `insights.rs`, `alerts.rs`):**
   - `compare.rs`: return `insufficient_data` (not `100%` crash-free) when sessions == 0; enforce minimum sample threshold and rate-based regression comparison instead of raw count spikes.
   - `insights.rs`: exclude frustration synthetic events from the physical click denominator so frustrated-element rates don't double-count.
   - `alerts.rs`: implement actual `metric_threshold` simulation logic instead of falling through to release comparison.
6. **UI & OpenTofu parity:**
   - Fix `AiHubView.svelte` (fix `14 Tools` → `37 Tools`, fix broken `kind: 'scout'` and missing error handling, surface citations and honest runtime capability state).
   - Add missing `GET` / `PUT` handlers for `/api/v1/projects/{project}/ai/scanners/{id}` (or aligned detector/finding resource) and align `terraform-provider-turmeric` field names (`executor`, valid kinds) and OpenAPI.
   - Consolidate `SessionsView.svelte` so loading a session doesn't reload the ClickHouse + OTel session bundle 3× in parallel.

### P1 — Portable Evidence Contract, Shared Schemas & Evaluation Corpus
1. Add versioned `spec/evidence-bundle.schema.json` (portable `Finding` / `EvidenceBundle` with `schema_version`, `finding_id`, `project`, `category`, `impact`, `release`, `observations`, `evidence_refs`, `relationships` + provenance, `alternative_explanations`, `coverage`, `reproduction_spec`, `verification_criteria`).
2. Add `EvidenceRef` resolution (`get_evidence` MCP tool / REST helper) and ensure erasure purges derived findings/investigations/scanner results.
3. Add a deterministic **evaluation test suite** in `crates/turmeric-derive/tests/` covering the failure modes from the audit (concurrent failed requests picking the SDK-linked UUID, slow-but-200 API, unrelated background request, missing trace, missing replay chunks, healthy session producing zero findings, 0-session / low-volume / doubled-traffic release comparisons).

### P2 — 10/10 Browser SDK & Edge Collection
Stay within `sdk/browser/size-cap.json` budgets:
1. **Shared `$interaction_id` (UUIDv7):** Minted on `click`/`submit`/`change`, attached to `$autocapture`, frustration signals, `fetch`/`XHR` `NetworkRecord`s started in the active interaction window, JS errors, and resulting SPA navigations.
2. **UI state & test-id attributes (`sdk/browser/src/elements.ts`):** Allowlist `data-testid`, `data-test`, `data-cy`, `data-slot`, `data-state`, `disabled`, `aria-disabled`, `aria-invalid`, `aria-expanded`, `aria-selected`, `aria-checked`, `aria-busy`, `aria-current`, `aria-controls`.
3. **Streaming SSE fix + `WebSocket` / `EventSource` (`sdk/browser/src/network.ts`):**
   - Exclude `text/event-stream` from full-body `readBody()` buffering so streaming fetches emit promptly with TTFB/status/stream error metadata instead of hanging until close.
   - Capture `WebSocket` and `EventSource` open/error/abnormal-close lifecycle events.
4. **Click geometry & occlusion (`sdk/browser/src/autocapture.ts`):** Record `$click_x`, `$click_y`, `$viewport_w`, `$viewport_h`, target `$el_rect`, `$el_disabled`, and `$occluded_by` (when `document.elementFromPoint(x, y)` is outside the target).
5. **Missing failure classes (`sdk/browser/src/errors.ts`):** Capture `securitypolicyviolation` (CSP) and capture-phase failed resource loads (`<script>`, `<link>`, `<img>`).
6. **Coverage flags & optional `turmeric.outcome(name, { ok, ... })`:** Surface explicit session/batch coverage flags (`replay_blocked`, `errors_rate_capped`, `network_body_truncated`, `idle_paused`) and add a tiny opt-in semantic outcome helper.
7. **Aether release attribution:** Wire `release_header` / `release` in Aether's Caddy templates (`ansible/playbooks/home_gateway_stack/caddy/Caddyfile.j2`) for instrumented apps (Orion, Cicada, etc.) — note: leave live cluster apply for user approval per Aether `AGENTS.md`.

### P3 — 10/10 Replay & DOM Evidence Engine (`crates/turmeric-api/src/replay.rs` + MCP)
Works retroactively on all existing S3 replays:
1. **Live point-in-time DOM reconstruction (`at_ms`):** Apply `FullSnapshot` (`type=2`) + all subsequent `IncrementalSnapshot` mutations (`type=3, source=0`: `adds` with `parentId`/`nextId`, `removes`, `attributes`, `texts`) up to `at_ms`.
2. **Compact HTML serializer + surgical zoom (`inspect_dom` / upgraded `inspect_replay`):**
   - Strip `<script>`, `<style>`, `<link>`, `<noscript>`, `<svg>` paths, and inline data URIs.
   - Keep `id`, `class`, `role`, `disabled`, `hidden`, `aria-*`, `data-testid`, `data-state`, `data-slot`, `href`, `type`, `name`, `placeholder`, masked input lengths, scrubbed text.
   - Support scoping by `node_id`, `selector`, `search_text`, `ancestor_levels`, and `max_depth` within `max_bytes`.
3. **Cause-and-effect `diff_dom` (`since_ms` → `until_ms`) + richer `timeline`:**
   - Emit meaningful DOM `adds` (visible text, dialogs, alerts, error banners), `removes`, and state-attribute flips (`disabled`, `aria-invalid`, `aria-expanded`, `aria-busy`, `hidden`, `data-state`, `class`).
   - Add `diff_dom` and `inspect_interaction` MCP tools returning structured provenance + coverage metadata.

### P4 — Per-Product OTel Export (Augur), Continuous Detectors & Durable Findings
1. Implement per-project `otel_export` config and worker-side low-cardinality UX OTel metric emission under each product's OTel `Resource` (Section 4).
2. Add Postgres `findings` + `finding_occurrences` + `detectors` tables and lifecycle (`detected → confirmed → monitoring → resolved / reopened / dismissed / insufficient_evidence`).
3. Implement a lightweight background detector loop in `turmeric-worker` (or `turmeric-api` background task) evaluating deterministic detectors (error spikes, frustration/action failure regressions, responsive ergonomics spikes, **instrumentation degradation**) with deduplication, exposure-based baselines, alert webhook delivery, and automatic post-release recovery checks.

### P5 — Pluggable `AgentRuntime` (`DaimyoRuntime`), Contextual UI & Verification
1. Implement `AgentRuntime` trait, `NoneRuntime`, and `DaimyoRuntime` (Section 3) + Postgres `investigations` table + post-run citation verification.
2. Remove `TURMERIC_LLM_*` / `call_llm_chat` dead code and update Helm chart (`deploy/helm/turmeric/`) for `[api.agent_runtime]` configuration.
3. Upgrade UI: replace the bolted-on chat/broken scanner showcase with a **Findings Inbox** + **Agent Runtime status** + contextual click-to-seek replay from every key moment/finding + inline "Investigate" triggering `AgentRuntime` when configured.

### P6 — Verification & Repo Hygiene
- Verify all workspaces cleanly via `nix develop` in `/Users/shdrch/projects/turmeric`:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets -- -D warnings`
  - `cargo test --workspace --lib` (plus new eval/contract/replay tests)
  - `cd sdk/browser && bun test && bun run build && bun run size`
  - `cd ui && bun run check && bunx tsc --noEmit && bun test src && bun run build`
  - `cd edge/caddy && go vet ./... && go test ./...`
  - `cd terraform-provider-turmeric && go vet ./... && go test ./...`
  - `helm lint deploy/helm/turmeric && ./deploy/helm/render-test.sh`
- Update `spec/openapi.json` and `README.md` to reflect the shipped v2 system accurately.
