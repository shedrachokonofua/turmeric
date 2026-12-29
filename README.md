# Turmeric

**Self-hosted, multi-tenant product analytics, session intelligence, and evidence-grade AI frontend debugging in a single Rust binary — zero-touch edge capture, unsampled encrypted replay with point-in-time DOM reconstruction, automatic Responsive Ergonomics, a ClickHouse query compiler joined to backend OpenTelemetry traces, continuous deterministic findings with a pluggable external agent runtime, per-product OTel UX metrics export, a 40-tool MCP server, and an OpenTofu provider.**

Put Turmeric in front of any React, Svelte, Vue, or server-rendered web app behind Caddy and you get any-element autocapture (with `$interaction_id` correlation, UI state/test attributes, and click-occlusion geometry), 12 off-main-thread frustration signals, automatic mobile Responsive Ergonomics detection, Core Web Vitals attribution & LoAF, console/CSP/broken-asset/symbolicated frontend errors, same-origin `fetch`/XHR/SSE/`WebSocket` capture (with bodies and W3C `traceparent` propagation), and unsampled `rrweb` session replay — **without adding a single line of code to the app**.

```caddyfile
app.example.com {
    forward_auth auth.example.com {
        uri /oauth2/auth
        copy_headers X-Auth-Request-User X-Auth-Request-Email
    }

    turmeric {
        api http://turmeric-api.turmeric.svc.cluster.local:8082
        ingest http://turmeric-ingest.turmeric.svc.cluster.local:8081
        project 019a0000-0000-7000-8000-000000000001
        credential {$TURMERIC_EDGE_CREDENTIAL}
        release_header X-Release
    }

    reverse_proxy app:3000
}
```

The Caddy module streams the hashed, SRI-verified SDK bootstrap into `<head>`, inherits authenticated identity from your `forward_auth` headers (never trusting client-claimed user IDs), stamps the upstream release (static or from `release_header`), mirrors `<meta name="traceparent">`, sets `Document-Policy: js-profiling`, mints short-lived session-bound HMAC ingest tokens, enforces cookieless pre-consent & CSP nonces/hashes, proxies `/_turmeric/*` same-origin, and fails open on any error so your app never notices if analytics is down.

---

## Why Turmeric: How It Compares

Most analytics and RUM tools force you to choose between a shallow counter, a SaaS bill with enterprise-gated basics, or a 10-service open-source stack whose SSO, RBAC, and multi-tenancy are Cloud-only. **No existing product combines zero-touch edge capture, unsampled replay with point-in-time DOM reconstruction + backend OTel trace join, retroactive product analytics, evidence-grade AI debugging over MCP with a pluggable agent runtime, per-product OTel UX export, and production multi-tenant self-hosting.**

Every cell below is synthesized from primary-source research across 20+ tools in [`docs/research/README.md`](docs/research/README.md) and [`docs/research/gaps/README.md`](docs/research/gaps/README.md):

| Capability | **Turmeric** | **PostHog** | **FullStory** | **LogRocket** | **Datadog RUM** | **Sentry** | **OpenReplay** | **Clarity** |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Zero-touch edge injection + proxy-header identity** | **Yes** (`edge/caddy`, `forward_auth` identity, `release_header`) | No (snippet + `identify()`) | No (snippet + `identify()`) | No (snippet + `identify()`) | Partial (proxy module, no auth identity) | No (SDK + `setUser()`) | No (snippet + `setUserID()`) | No (snippet + `identify()`) |
| **Any-element autocapture & retroactive events** | **Yes** (all elements, UI state/test attrs, occlusion, query-time virtual events) | Partial (interactive tag allowlist) | Yes | Partial | Partial (click labels) | No | Partial | Partial |
| **Frustration & mobile Responsive Ergonomics** | **Yes** (12 signals + 6 responsive checks) | Partial | Yes (no responsive checks) | Yes (no responsive checks) | Yes (no responsive checks) | Partial | Yes (no responsive checks) | Partial |
| **Unsampled DOM replay + default network bodies** | **Yes** (encrypted, deduped, bodies on, `at_ms` DOM reconstruction & `diff_dom`) | Partial (bodies opt-in) | Partial (bodies opt-in) | Yes (bodies on by default) | Partial (bodies opt-in) | Partial (bodies opt-in) | Partial (bodies opt-in) | No bodies (30d replay) |
| **Web Vitals attribution, LoAF & JS profiling** | **Yes** (attribution, LoAF, `Document-Policy`) | Partial (headline vitals) | Partial | Yes | Yes | Partial | Partial | Partial |
| **OpenTelemetry traces & product UX metrics** | **Yes** (W3C `traceparent` → `otel.otel_traces` + per-product OTLP UX metrics export) | Partial | No | Partial | Yes | Yes (`sentry-trace`) | Partial | No |
| **Product analytics (Funnels, Retention, Paths) + SQL** | **Yes** (single ClickHouse compiler + raw SQL) | Yes (Cloud; reduced in OSS) | Yes (SQL `$`) | Yes (SQL partial) | `$` / Partial | No | Partial | Partial / No SQL |
| **AI debugging, coding-agent MCP & agent runtime** | **Yes** (40-tool MCP, `EvidenceBundle`, DOM zoom/`diff_dom`, Findings, pluggable `AgentRuntime`) | Yes (Cloud) | `$` | `$` | Yes | Yes | No | Yes (summaries) |
| **Production multi-tenant self-host (SSO, RBAC, audit)** | **Yes** (1 Rust binary, `<100 MiB`/role, ClickHouse row policies) | Hobby MIT only (single box, ~10 services, no SSO/RBAC) | No (SaaS only) | `$` (enterprise on-prem) | No (SaaS only) | Yes (FSL, heavy stack) | Yes (AGPL) | No (SaaS only) |
| **Declarative IaC provider** | **Yes** (OpenTofu provider, 8 resources, `If-Match` ETags, `managed_by`) | Partial | No | No | Yes | Partial | No | No |

> **What Turmeric deliberately leaves out:** feature flags, A/B experiments, in-app surveys/tours, warehouse/CDP reverse ETL, revenue/ad attribution, mobile/server SDKs, general log/metric/LLM observability, and an in-process LLM loop. Keeping separate products out of scope is what lets Turmeric deliver full web session intelligence + product analytics in a single `< 100 MiB` Rust binary instead of a 10-service monolith.

---

## What Makes Turmeric Different

- **Zero-touch capture and rich interaction telemetry at the edge.** `edge/caddy` injects the browser SDK (`~17.8 KiB` gzipped startup), derives authenticated identity directly from `forward_auth` headers, stamps the release (static or via `release_header`), mints short-lived session-bound `tmt1.` HMAC tokens, injects `<meta name="traceparent">` so frontend clicks and JS exceptions join straight to backend spans in `otel.otel_traces`, and emits `Document-Policy: js-profiling` — all fail-open. Inside the browser, the SDK links every user action to its resulting network requests and errors via `$interaction_id`, records UI state and test attributes (`role`, `aria-disabled`, `data-testid`, form validity), captures click geometry and `$occluded_by` overlay blockers, tracks streaming SSE and `WebSocket` lifecycle without buffering long streams, captures CSP violations and broken `<script>`/`<link>`/`<img>` loads, emits explicit coverage flags, and exposes optional `turmeric.outcome("checkout", { ok: true })` hooks.
- **Built for evidence-grade AI debugging — not guesses.** Every captured session compiles into a portable, schema-validated **`EvidenceBundle`** ([`spec/evidence-bundle.schema.json`](spec/evidence-bundle.schema.json)) with explicit provenance (`observed`, `directly_linked`, `correlated`, `hypothesized`) and coverage/truncation flags, alongside a compact **AI Session Dossier**, **Click-to-Root-Cause** chain, and **HAR 1.2 Repro Bundle**. Over the **40-tool Streamable HTTP MCP server** (`POST /mcp`), coding agents can jump straight to any epoch millisecond in an encrypted `rrweb` replay (`inspect_replay` with `at_ms`), reconstruct the live DOM tree and zoom into compact HTML subtrees by `node_id`, CSS selector (`tag`, `#id`, `.class`, `tag#id`, `tag.class`, `[attr]`, `[attr="val"]`), or `search_text`, diff DOM mutations across a time window (`diff_dom`), and inspect full `$interaction_id` causal chains (`inspect_interaction`).
- **Continuous findings and optional investigation.** The API monitors closed hours, compares rates against historical exposure and checks recovery after releases. Standalone mode keeps all deterministic evidence available. Daimyo can investigate findings on request.
- **Per-product OpenTelemetry UX metrics export.** Any project can opt into exporting closed-minute, low-cardinality UX cumulative sums and delta histograms (errors, frustration, Core Web Vitals, interaction/network failures) to your OTLP/HTTP collector stamped with that product's own OTel `Resource` (`service.name`, `service.namespace`, `deployment.environment`) — letting downstream observability and SRE tooling (Grafana, HyperDX, Augur) correlate user-visible degradation directly alongside backend latency and errors.
- **Automatic UX & Responsive Ergonomics detection.** Beyond 12 off-main-thread frustration signals (`$rageclick`, `$dead_click`, `$slow_click`, `$error_click`, `$api_error_click`, `$mouse_thrash`, `$excessive_scroll`, `$hover_thrash`, `$field_thrash`, `$zero_click_page`, `$inactivity`, `$back_and_forth`), the SDK automatically detects mobile and narrow-viewport layout defects — `horizontal_overflow`, `chrome_crowding` (sticky/fixed bars eating viewport), `small_tap_target` (`<36px`), `crowded_tap_targets` (`<6px` gap), `pinch_zoom` (`>=1.25x`), `input_auto_zoom` (`<16px` focused inputs), and `keyboard_occlusion` — surfacing them in `ux_diagnostics`, Session Dossiers, MCP, and the UI.
- **Unsampled by default, bounded by design.** Every session records events, frustration, Responsive Ergonomics, Web Vitals/LoAF, console/errors, same-origin network headers/bodies, and `rrweb` replay (with idle-pause capture, sanitized canvas frames, and cross-origin iframe support). Storage stays bounded via content-addressed asset deduplication, ZSTD compression, per-project TTLs, and an ordered quota degradation ladder (`replay → bodies → console → events`) rather than blind sampling.
- **Privacy & encryption baked into the wire format.** A non-overridable header, URL, and body PII redaction floor runs identically in TypeScript and Rust (enforced by shared test vectors in `spec/redaction-vectors.json`). Replay chunks are envelope-encrypted with per-session keys so crypto-shredding via the Erasure API immediately renders a session unreadable and purges linked findings, investigations, and scanner results. Reconstructed replay HTML, DOM diffs, and scanner outputs pass through the same PII masking floor.
- **Database-enforced multi-tenancy & modern auth.** Tenant and access-policy isolation does not rely on application-layer `WHERE` clauses. `turmeric-chaccess` provisions per-project and per-access-policy ClickHouse users with native row policies, withheld column grants, and materialized JSON-key sanitizers, backed by a versioned reader manifest reloaded live without restarts. Auth supports scoped API tokens, **OIDC PKCE browser SSO**, and **OIDC / workload Bearer JWT verification** (asymmetric-only `RS*`/`PS*`/`ES*`/`EdDSA` with cached JWKS discovery, multi-org principals, per-agent workload grants, and `catalog_only` MCP federation accounts).
- **One query compiler for every surface.** `turmeric-query` compiles a typed JSON insight spec (`spec/insight.schema.json`) into guarded ClickHouse SQL for **Trends, Funnels, Retention, Stickiness, Lifecycle, and Paths** — with retroactive virtual events, property rules, lookup tables, endpoint patterns, bot/AI-agent taxonomy, formulas, breakdowns, and read-time identity resolution. The UI, REST API, Alerts, and MCP agents always compute the exact same numbers.

---

## Architecture

```mermaid
flowchart TB
  SDK["<b>Browser + @turmeric/browser</b><br/>~17.8 KiB gz · $interaction_id · rrweb · vitals · responsive"]:::ext
  CADDY["<b>Caddy + edge/caddy</b><br/>HTML inject · forward_auth · release_header · HMAC · CSP · fail-open"]:::turmeric

  APP["<b>Your Web App</b><br/>React · Svelte · Vue · SSR"]:::ext
  OTEL["<b>OTel Collector</b><br/>backend traces · product UX metrics"]:::ext

  INGEST["<b>turmeric ingest</b><br/>token verify · PII floor · quota ladder"]:::turmeric
  NATS[("<b>NATS JetStream</b><br/>R3 · mTLS")]:::store
  WORKER["<b>turmeric worker</b><br/>symbolication · encryption · asset dedupe · OTel UX export"]:::turmeric

  subgraph Data["Data & State"]
    CH[("<b>ClickHouse</b><br/>turmeric.* + otel.otel_traces<br/>per-project row policies")]:::store
    S3[("<b>S3 Object Storage</b><br/>encrypted replay · deduped assets<br/>sourcemaps")]:::store
    PG[("<b>PostgreSQL 17</b><br/>control plane · RBAC · findings<br/>investigations · OCSF audit")]:::store
  end

  API["<b>turmeric api</b><br/>M5 compiler · DOM replay & evidence · findings · pluggable AgentRuntime · JWT"]:::turmeric

  UI(["<b>Exploration UI</b><br/>/app · OIDC SSO"]):::consumer
  MCP(["<b>Coding Agents</b><br/>/mcp · 40 tools"]):::consumer
  AGENT(["<b>Pluggable AgentRuntime</b><br/>Daimyo · AgentCore-ready"]):::ext
  IAC(["<b>OpenTofu / REST</b><br/>/api/v1 · OpenAPI 3.1"]):::consumer

  SDK <-->|"HTML · /_turmeric/*"| CADDY
  CADDY -->|"reverse_proxy + traceparent"| APP
  CADDY -->|"/_turmeric/e"| INGEST

  APP --> OTEL
  OTEL -.->|"shared trace_id"| CH

  INGEST -->|"PubAck R3"| NATS
  NATS --> WORKER
  WORKER --> CH
  WORKER --> S3
  WORKER -.->|"per-product OTLP metrics"| OTEL

  CH --> API
  S3 --> API
  PG <--> API

  API --> UI
  API --> MCP
  API <-->|"async investigations + scoped MCP"| AGENT
  API <--> IAC

  classDef turmeric fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#451a03
  classDef ext fill:#f1f5f9,stroke:#64748b,stroke-width:1.5px,color:#0f172a
  classDef store fill:#e0f2fe,stroke:#0284c7,stroke-width:1.5px,color:#0c4a6e
  classDef consumer fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#14532d
  style Data fill:transparent,stroke:#94a3b8,stroke-dasharray:4 4
```

> `turmeric ingest`, `turmeric worker`, and `turmeric api` all run from one multi-role Rust binary (`bins/turmeric`); `edge/caddy` also proxies hashed SDK assets from `/_turmeric/s/*.js`.

---

## Evidence Engine, Pluggable Agent Runtime & Product OTel Export

### Point-in-Time DOM Replay & Portable `EvidenceBundle`

Instead of forcing humans or agents to scrub raw `rrweb` JSON or guess what was on screen when a click failed, Turmeric indexes replay chunks by timestamp (`replay_index`) and reconstructs masked DOM state on demand:

- **`get_evidence`** returns a portable [`EvidenceBundle`](spec/evidence-bundle.schema.json) for a session (or dereferences a single observation by UUID) with explicit evidence provenance (`observed`, `directly_linked`, `correlated`, `hypothesized`), replay/network/sourcemap coverage flags, and truncation markers so agents know what was observed vs. missing.
- **`inspect_replay`** accepts `at_ms` to reconstruct the DOM at any exact epoch millisecond and zoom into compact, PII-masked HTML via `node_id`, CSS `selector` (`tag`, `#id`, `.class`, `tag#id`, `tag.class`, `[attr]`, `[attr="val"]`), or `search_text`, alongside `summary` and `timeline` modes.
- **`diff_dom`** returns ordered, masked DOM mutations (added/removed nodes, text edits, attribute changes) between `since_ms` and `until_ms`.
- **`inspect_interaction`** pulls every event, network request, and error tied to a single SDK `$interaction_id`.

### Continuous Findings & Pluggable `AgentRuntime`

Turmeric separates **deterministic detection** (always on, inside Turmeric) from **autonomous reasoning** (opt-in, delegated to an external agent platform):

- **Findings** use a known previous release when it has sufficient exposure. Otherwise the API chooses comparable weekday hours, matching UTC hours, seven days or 28 days. Rate alerts require five current sessions, 30 historical sessions over three hours, three affected sessions and a smoothed increase above both 1.5× and two percentage points. LCP uses historical median and median absolute deviation. A missing hour is flagged only with recurring traffic. These are heuristics for triage.
- **Standalone by default (`kind = "none"`):** Zero LLM credentials or external runtimes are required. Findings, deterministic scanners, Replay/DOM inspection, and all 40 MCP tools work standalone; `ai_investigate` honestly returns HTTP `501` until an external runtime is configured.
- **Opt-in Daimyo runtime (extensible to AgentCore & others):** Configure `[api.agent_runtime]` with `TURMERIC_DAIMYO_TOKEN` (or Helm `config.api.agentRuntime.daimyo.existingSecret` key `token`):

```toml
[api.agent_runtime]
kind = "daimyo"

[api.agent_runtime.daimyo]
endpoint = "http://daimyo-api.daimyo.svc:80"
org = "personal"
project = "turmeric"
agent = "turmeric-investigator"
operation = "investigate"
timeout_secs = 120
```

Explain uses Turmeric evidence. Investigate adds source and trace tools. Reproduce adds a fresh Deskplane sandbox for an explicitly supplied test URL. The three agent names share the base name with suffixes `-explain`, no suffix and `-reproduce`. Set Helm `config.api.agentRuntime.daimyo.oauthUrl` for client credentials using client `turmeric-runtime` and the existing Secret's token key as client secret. Without that URL the key is a bearer token. The investigator workload must present its task identity and investigation ID. Calls are limited to 12 across evidence, interaction, replay, DOM changes and root cause. Citation verification checks record existence. External copies require separate retention controls.

Optional `config.api.signals.url` and `config.api.signals.existingSecret` (key `key`) enqueue new and reopened findings for signed HTTPS delivery. The receiver must implement Daimyo webhook signing and accept the Turmeric finding envelope. Delivery retries up to five attempts. The retired Aether Inquest webhook remains disabled.

### Per-Product OTel UX Metrics Export

Product UX export defaults off. Set the worker's OTLP/HTTP collector endpoint via Helm `telemetry.otlpEndpoint`, then enable per-project export through `PUT /api/v1/projects/{project}/otel-export` or OpenTofu:

```hcl
resource "turmeric_otel_export" "web" {
  project_id             = turmeric_project.web.id
  enabled                = true
  service_name           = "orion"
  service_namespace      = "orion"
  deployment_environment = "home"
}
```

Each closed minute, `turmeric worker` emits best-effort OTLP cumulative sums and delta histograms under that product's OTel `Resource` with strict cardinality bounds (at most 8 normalized release labels per window; raw URLs, user/session IDs, error messages, and fingerprints are never exported).

---

## AI Frontend Debugging & 40-Tool MCP Server (`/mcp`)

Point Claude Code, Cursor, Antigravity, or any MCP-compatible agent or federation gateway at `POST https://turmeric.example.com/mcp` using either a scoped API token or an OIDC / workload Bearer JWT:

```json
{
  "mcpServers": {
    "turmeric": {
      "url": "https://turmeric.example.com/mcp",
      "headers": {
        "Authorization": "Bearer ${TURMERIC_API_TOKEN}"
      }
    }
  }
}
```

Every tool carries explicit MCP read-only / mutation annotations, enforces org/project RBAC + ClickHouse row policies, and logs MCP-originated actions in the OCSF audit trail:

| Domain | Tools | Capabilities |
| --- | --- | --- |
| **Discovery & Ops Health (7)** | `list_orgs`, `list_projects`, `get_project`, `project_usage`, `list_warnings`, `list_sourcemaps`, `list_audit` | Multi-org discovery, project/remote-SDK config, daily metered usage, ingestion/quota warnings, sourcemap coverage, OCSF audit log |
| **Session Intelligence, Replay & Debugging (15)** | `get_evidence`, `inspect_interaction`, `diff_dom`, `find_sessions`, `get_session`, `session_dossier`, `inspect_replay`, `list_errors`, `error_issue`, `root_cause`, `repro_bundle`, `get_trace`, `patterns`, `ux_diagnostics`, `compare_windows` | Portable `EvidenceBundle` with provenance & coverage flags, `$interaction_id` causal lookup, masked `diff_dom` mutations, decrypted `rrweb` inspection (`summary`, `timeline`, semantic `dom_snapshot`, and live `at_ms` DOM reconstruction with `node_id`/`selector`/`search_text` zoom), frustration search, chronological dossiers, symbolicated errors, click-to-root-cause chains, HAR 1.2 repro bundles, tenant-verified `otel.otel_traces` waterfalls, Drain3 clustering, Responsive Ergonomics diagnostics, Release Guard comparisons |
| **Product & Web Analytics, People & SQL (8)** | `web_analytics`, `heatmaps`, `list_people`, `get_person`, `list_events`, `query_insight`, `raw_sql`, `describe_schema` | Traffic + bot/AI-agent breakdown + Web Vitals P75/P95, click/rage/dead/scroll heatmaps, merged user profiles, raw event cursor search, M5 structured insights, row-policy-isolated ClickHouse SQL |
| **Findings, Investigations & Scanners (5)** | `ai_watch`, `ai_investigate`, `list_scanners`, `manage_scanner`, `run_scanner` | Prioritized "What to Watch" triage feed, durable investigation dispatch to the pluggable `AgentRuntime` (with verified citations; HTTP `501` in standalone mode), deterministic session scanning and result ratings |
| **Workspace Objects & Retroactive Definitions (5)** | `list_workspace_objects`, `save_workspace_object`, `simulate_alert`, `list_definitions`, `put_definition` | Saved insights, dashboards, deploy/incident annotations, cohorts, threshold alerts + 7-day dry-run simulation, and query-time `virtual-events`, `property-rules`, `lookup-tables`, and `endpoint-patterns` (with `dry_run` + `If-Match` ETags) |

---

## Embedded Exploration UI (`/app`)

Turmeric embeds its SvelteKit 5 + Bits UI (Radix) + Tailwind v4 + ECharts 6 static SPA directly into the Rust binary via `rust-embed`, with light/dark/system themes, deep-linkable routes (`/sessions/[id]`, `/errors/[fingerprint]`, `/people/[id]`), **OIDC PKCE SSO** (`/auth/login`), and Bearer token sign-in:

1. **Sessions & Replay** (`/sessions`) — Frustration/notability queue, human-readable AI Session Dossier, Click-to-Root-Cause chain, interactive decrypted `rrweb` player (`ReplayPlayer`), poll-grouped & failure-prioritized Network + Errors + OTel Trace tabs, and 1-click HAR 1.2 Repro Bundle export.
2. **Errors & Patterns** (`/errors`) — Fingerprinted Errors Inbox with symbolicated stacks, Drain3 clustered error/console/network templates, and Responsive Ergonomics / UX Diagnostics tables.
3. **Findings Inbox** (`/ai`) — Prioritized continuous findings showing exposed/affected session counts, release context, and lifecycle/recovery state; jump directly to an example session at the observation timestamp or dispatch an investigation to the configured `AgentRuntime` and inspect verified citations.
4. **Insights Studio** (`/insights`) — Visual M5 query builder for Trends, Funnels, Retention, Stickiness, Lifecycle, and Paths with ECharts visualization and Saved Insights library.
5. **SQL Editor** (`/sql`) — Read-only ClickHouse SQL workbench under the tenant's row-policy reader with debugging templates and CSV export.
6. **Web Analytics & Heatmaps** (`/web`) — Traffic KPIs, bot/AI-agent breakdown, top routes, referrers, Core Web Vitals P75/P95 (LCP/INP/CLS/TTFB), click/frustration hotspots, and scroll-depth distribution.
7. **People** (`/people`) — Identified user directory with merged profile properties and 30-day session history.
8. **Dashboards & Alerts** (`/dashboards`) — Multi-panel Dashboards, deploy/incident Annotations, Cohorts, and threshold Alerts with 7-day historical simulation.
9. **Live & Release Guard** (`/live`) — Live event stream, Ingestion Warnings monitor, and before/after Release Guard comparison.

---

## Infrastructure as Code (`terraform-provider-turmeric`) & OpenAPI 3.1

The live OpenAPI 3.1.0 contract is served at `GET /api/v1/openapi.json` and drift-checked in CI against [`spec/openapi.json`](spec/openapi.json).

`terraform-provider-turmeric` manages 8 resources (`turmeric_project`, `turmeric_definition`, `turmeric_member`, `turmeric_api_token`, `turmeric_edge_credential`, `turmeric_alert`, `turmeric_scanner`, `turmeric_otel_export`) and 2 data sources (`turmeric_project`, `turmeric_event_schema`):

```hcl
terraform {
  required_providers {
    turmeric = {
      source  = "tofu.home.shdr.ch/so/turmeric"
      version = "~> 0.1"
    }
  }
}

provider "turmeric" {
  endpoint   = "https://turmeric.example.com"
  managed_by = "opentofu"
}

resource "turmeric_project" "web" {
  org_id  = var.org_id
  slug    = "web-app"
  name    = "Web App"
  origins = ["https://app.example.com"]
}

resource "turmeric_edge_credential" "web" {
  project_id = turmeric_project.web.id
  name       = "web-edge"
}

resource "turmeric_definition" "signup" {
  project_id = turmeric_project.web.id
  kind       = "virtual-events"
  name       = "signup_completed"
  definition_json = jsonencode({
    matchers = [{ event = "form_submit", filters = [] }]
  })
}

resource "turmeric_alert" "error_spike" {
  project_id   = turmeric_project.web.id
  name         = "Frontend Error Spike"
  metric       = "error_count"
  operator     = "gt"
  threshold    = 25
  window_hours = 1
}

resource "turmeric_scanner" "checkout_friction" {
  project_id = turmeric_project.web.id
  name       = "Checkout Friction Scout"
  kind       = "frustration"
  executor   = "deterministic"
  prompt     = "Flag sessions with frustration signals."
}

resource "turmeric_otel_export" "web" {
  project_id             = turmeric_project.web.id
  enabled                = true
  service_name           = "web-app"
  service_namespace      = "web"
  deployment_environment = "prod"
}
```

---

## Engineering Budgets & Invariants

Turmeric enforces explicit operational budgets and cross-language invariants in CI ([`e2e/budgets.json`](e2e/budgets.json), [`sdk/browser/size-cap.json`](sdk/browser/size-cap.json), [`docs/spec.md`](docs/spec.md) §23):

| Budget / Invariant | Verified Target / Cap |
| --- | --- |
| **Idle memory per role** | `< 100 MiB` RSS each for `ingest`, `worker`, and `api` |
| **Ingest p99 latency** | `< 250 ms` across 200 concurrent batches (100 events + mapped error each) with JetStream R3 `PubAck` |
| **SDK startup bundle** | `~17.8 KiB` gzipped injected entry (`< 18.4 KiB` cap; ESM `< 19.5 KiB`); lazy `rrweb` recorder + gzip worker `< 75 KiB` cap |
| **Worker symbolication bounds** | Max 8 map fetches, 8 map parses (`<= 16 MiB` each), and `512 KiB` symbolicated output per batch |
| **Cross-language contract drift** | Rust, Go, and TypeScript validate against the same JSON schemas (`openapi.json`, `wire.schema.json`, `insight.schema.json`, `repro-bundle.schema.json`, `evidence-bundle.schema.json`), single-source generated scanner enums (`scanner.gen.ts` / `scanner_gen.go`), and shared token/redaction/remote-config test vectors in CI |
| **Packaging & operations** | Single multi-role container image, published OCI Helm chart (`0.1.0-g<sha>`) with NATS JetStream mTLS support, `rust-otel-kit` self-telemetry, and Grafana operations dashboard |

---

## Repository Layout

### Rust Workspace (`bins/` & `crates/`)

| Crate | Role |
| --- | --- |
| `bins/turmeric` | Single multi-role binary (`ingest`, `worker` incl. per-product OTel UX metrics export, `api`, `migrate`, `bootstrap`, `clickhouse-sync`) |
| `crates/turmeric-protocol` | Wire schema (`spec/wire.schema.json`), shared PII redaction floor, channel validation |
| `crates/turmeric-token` | Short-lived HMAC-SHA256 session-bound ingest tokens (`tmt1.`) |
| `crates/turmeric-ingest` | High-throughput `/_turmeric/e` HTTP ingest, streaming quota evidence & degradation ladder, NATS R3 publish |
| `crates/turmeric-store` | ClickHouse schema migrations, JetStream batch writer, replay envelope encryption, time-indexed replay reconciliation & asset dedupe |
| `crates/turmeric-symbolicate` | Bounded server-side sourcemap fetcher, cache, and stack frame symbolicator |
| `crates/turmeric-control` | PostgreSQL 17 control plane, multi-org RBAC, scoped tokens, access policies, OCSF audit, IaC ETags, workspace, findings, investigations & OTel export config |
| `crates/turmeric-chaccess` | Native ClickHouse per-project & per-access-policy row-policy, column grant, and JSON-key sanitizer reconciler |
| `crates/turmeric-query` | Typed M5 insight spec (`spec/insight.schema.json`) & ClickHouse SQL compiler |
| `crates/turmeric-derive` | Deterministic `EvidenceBundle`, Session Dossier, Repro Bundle (HAR 1.2), Root Cause, Drain3 Patterns, Release Guard, UX & Responsive Ergonomics Diagnostics |
| `crates/turmeric-api` | REST API, Debug & Replay DOM reconstruction APIs (`inspect_replay`, `diff_dom`, `inspect_interaction`, `get_evidence`), 40-tool Streamable HTTP MCP (`/mcp`), continuous Findings engine, pluggable `AgentRuntime` (Daimyo / standalone), OIDC & workload Bearer JWT auth, OpenAPI 3.1, embedded UI |
| `crates/turmeric-objects` | S3-compatible object store abstraction with envelope encryption |
| `crates/turmeric-telemetry` | OpenTelemetry lifecycle, HTTP spans, and NATS trace propagation (`rust-otel-kit`) |

### Edge, SDK, UI, IaC & Deployment

| Path | Description |
| --- | --- |
| `sdk/browser/` | TypeScript browser SDK (`@turmeric/browser`): `$interaction_id` causal linking, UI state/test attrs, click geometry & `$occluded_by`, 12 frustration + 6 Responsive Ergonomics checks, Web Vitals + LoAF, fetch/XHR/SSE/`WebSocket` + `traceparent`, console/CSP/broken-asset errors, coverage flags, `turmeric.outcome()`, idle-pause, lazy `rrweb` recorder, gzip worker, IndexedDB outbox |
| `edge/caddy/` | Go Caddy module (`http.handlers.turmeric`): streaming `<head>` injection, SRI + CSP nonce/hash rewriting, `forward_auth` identity, `release_header` stamping, consent, `Document-Policy: js-profiling`, `/_turmeric/renew`, `/_turmeric/*` proxy, fail-open guarantees |
| `ui/` | Embedded SvelteKit 5 + Bits UI + Tailwind v4 + ECharts 6 Exploration UI served at `/app` |
| `terraform-provider-turmeric/` | Go OpenTofu/Terraform provider (`terraform-plugin-framework`) for projects, members, tokens, edge credentials, definitions, alerts, scanners, per-product OTel export, and data sources |
| `schema/` | ClickHouse SQL schema (`events`, `sessions`, `network`, `errors`, `vitals`, `replay_index`, `person_distinct_id`, `definitions`, `usage`, `ingestion_warnings`, plus `$interaction_id` & time-window replay indexes) |
| `spec/` | Cross-language JSON schemas & test vectors (`openapi.json`, `wire.schema.json`, `insight.schema.json`, `repro-bundle.schema.json`, `evidence-bundle.schema.json`, `token-vectors.json`, `redaction-vectors.json`, `remote-config-vectors.json`) |
| `deploy/helm/turmeric/` | Production OCI Helm chart with NATS 2.11 JetStream subchart (mTLS), OIDC/Daimyo secrets, pre-upgrade migration hook, and render tests |
| `deploy/grafana/turmeric-operations.json` | Production Grafana operations dashboard for ingest, NATS lag, ClickHouse inserts/queries, replay dedupe, and cache hit rates |
| `e2e/` | Playwright end-to-end suite through real `xcaddy`-built Caddy, ingest, NATS, worker, ClickHouse, Postgres, S3, and API |

---

## Local Development

Requirements: Rust (toolchain pinned in [`rust-toolchain.toml`](rust-toolchain.toml)), Go, [Bun](https://bun.sh), Docker/Colima, [Task](https://taskfile.dev), and optionally `xcaddy` + `helm`.

```bash
# 1. Start local Postgres 17, NATS 2.11 JetStream, ClickHouse, and MinIO
task dev:up

# 2. Run migrations and seed a local org, project, credentials, and ClickHouse reader manifest
task dev:seed

# 3. Verify all workspaces
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --lib
cd ui && bun install --frozen-lockfile && bun run check && bunx tsc --noEmit && bun test src && bun run build
cd ../sdk/browser && bun test
cd ../edge/caddy && go vet ./... && go test ./...
cd ../terraform-provider-turmeric && go vet ./... && go test ./...
cd .. && helm lint deploy/helm/turmeric
```

---

## Documentation

- [`docs/research/README.md`](docs/research/README.md) — Primary-source landscape matrix across 20+ product analytics, replay, RUM, OSS, and collection tools
- [`docs/research/gaps/README.md`](docs/research/gaps/README.md) — Full competitor gap sweep & PostHog surface comparison
- [`docs/roadmap.md`](docs/roadmap.md) — Proposed integrations and acceptance tests
- [`docs/spec.md`](docs/spec.md) — Core platform design specification
- [`docs/spec-v2.md`](docs/spec-v2.md) — v2 specification: 10/10 capture, point-in-time DOM replay, portable `EvidenceBundle`, continuous Findings, pluggable `AgentRuntime`, and per-product OTel UX export
- [`docs/decisions.md`](docs/decisions.md) — Architectural decision log (decisions 1–25)
- [`docs/security/m4-security-audit.md`](docs/security/m4-security-audit.md) — Whole-repository M4 security audit report
- [`docs/field-guide.md`](docs/field-guide.md) — Recurring CI/test issues and proven remedies
- [`edge/caddy/README.md`](edge/caddy/README.md) — Caddy edge module behavior, CSP/consent rules, and directive reference
- [`deploy/helm/turmeric/README.md`](deploy/helm/turmeric/README.md) — Helm chart values and production deployment contract
- [`e2e/README.md`](e2e/README.md) — Running Playwright E2E and budget benchmarks
- [`spec/`](spec/) — Cross-language JSON schemas and test vectors
