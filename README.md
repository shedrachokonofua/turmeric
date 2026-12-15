# Turmeric

**Self-hosted, multi-tenant product analytics, session intelligence, and AI frontend debugging in a single Rust binary — zero-touch capture through your edge proxy, unsampled encrypted replay, automatic Responsive Ergonomics, a ClickHouse query compiler joined directly to backend OpenTelemetry traces, a 40-tool MCP server, and an OpenTofu provider.**

Put Turmeric in front of any React, Svelte, Vue, or server-rendered web app behind Caddy and you get any-element autocapture, 12 off-main-thread frustration signals, automatic mobile Responsive Ergonomics detection, Core Web Vitals attribution & LoAF, console logs, symbolicated frontend errors, same-origin network capture (with bodies and W3C `traceparent` propagation), and unsampled `rrweb` session replay — **without adding a single line of code to the app**.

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
    }

    reverse_proxy app:3000
}
```

The Caddy module streams the hashed, SRI-verified SDK bootstrap into `<head>`, inherits authenticated identity from your `forward_auth` headers (never trusting client-claimed user IDs), stamps the release, mirrors `<meta name="traceparent">`, sets `Document-Policy: js-profiling`, mints short-lived session-bound HMAC ingest tokens, enforces cookieless pre-consent & CSP nonces/hashes, proxies `/_turmeric/*` same-origin, and fails open on any error so your app never notices if analytics is down.

---

## Why Turmeric: How It Compares

Most analytics and RUM tools force you to choose between a shallow counter, a SaaS bill with enterprise-gated basics, or a 10-service open-source stack whose SSO, RBAC, and multi-tenancy are Cloud-only. **No existing product combines zero-touch edge capture, deep replay + RUM + backend OTel trace join, retroactive product analytics, AI debugging over MCP, and production multi-tenant self-hosting.**

Every cell below is synthesized from primary-source research across 20+ tools in [`docs/research/README.md`](docs/research/README.md) and [`docs/research/gaps/README.md`](docs/research/gaps/README.md):

| Capability | **Turmeric** | **PostHog** | **FullStory** | **LogRocket** | **Datadog RUM** | **Sentry** | **OpenReplay** | **Clarity** |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Zero-touch edge injection + proxy-header identity** | **Yes** (`edge/caddy`, `forward_auth` identity) | No (snippet + `identify()`) | No (snippet + `identify()`) | No (snippet + `identify()`) | Partial (proxy module, no auth identity) | No (SDK + `setUser()`) | No (snippet + `setUserID()`) | No (snippet + `identify()`) |
| **Any-element autocapture & retroactive events** | **Yes** (all elements, query-time virtual events) | Partial (interactive tag allowlist) | Yes | Partial | Partial (click labels) | No | Partial | Partial |
| **Frustration & mobile Responsive Ergonomics** | **Yes** (12 signals + 6 responsive checks) | Partial | Yes (no responsive checks) | Yes (no responsive checks) | Yes (no responsive checks) | Partial | Yes (no responsive checks) | Partial |
| **Unsampled DOM replay + default network bodies** | **Yes** (encrypted, deduped, bodies on by default) | Partial (bodies opt-in) | Partial (bodies opt-in) | Yes (bodies on by default) | Partial (bodies opt-in) | Partial (bodies opt-in) | Partial (bodies opt-in) | No bodies (30d replay) |
| **Web Vitals attribution, LoAF & JS profiling** | **Yes** (attribution, LoAF, `Document-Policy`) | Partial (headline vitals) | Partial | Yes | Yes | Partial | Partial | Partial |
| **W3C `traceparent` → backend OTel traces** | **Yes** (same-origin default → `otel.otel_traces`) | Partial | No | Partial | Yes | Yes (`sentry-trace`) | Partial | No |
| **Product analytics (Funnels, Retention, Paths) + SQL** | **Yes** (single ClickHouse compiler + raw SQL) | Yes (Cloud; reduced in OSS) | Yes (SQL `$`) | Yes (SQL partial) | `$` / Partial | No | Partial | Partial / No SQL |
| **AI debugging & coding-agent MCP** | **Yes** (40-tool MCP, Dossiers, Repro Bundles, Scanners) | Yes (Cloud) | `$` | `$` | Yes | Yes | No | Yes (summaries) |
| **Production multi-tenant self-host (SSO, RBAC, audit)** | **Yes** (1 Rust binary, `<100 MiB`/role, ClickHouse row policies) | Hobby MIT only (single box, ~10 services, no SSO/RBAC) | No (SaaS only) | `$` (enterprise on-prem) | No (SaaS only) | Yes (FSL, heavy stack) | Yes (AGPL) | No (SaaS only) |
| **Declarative IaC provider** | **Yes** (OpenTofu provider, `If-Match` ETags, `managed_by`) | Partial | No | No | Yes | Partial | No | No |

> **What Turmeric deliberately leaves out:** feature flags, A/B experiments, in-app surveys/tours, warehouse/CDP reverse ETL, revenue/ad attribution, mobile/server SDKs, and general log/metric/LLM observability. Keeping separate products out of scope is what lets Turmeric deliver full web session intelligence + product analytics in a single `< 100 MiB` Rust binary instead of a 10-service monolith.

---

## What Makes Turmeric Different

- **Zero-touch capture and cryptographic identity at the edge.** `edge/caddy` injects the browser SDK (`~17.8 KiB` gzipped startup), derives authenticated identity directly from `forward_auth` headers, mints short-lived session-bound `tmt1.` HMAC tokens, injects `<meta name="traceparent">` so frontend clicks and JS exceptions join straight to backend spans in `otel.otel_traces`, and emits `Document-Policy: js-profiling` — all with fail-open guarantees.
- **Built for AI-assisted frontend debugging — not just charts.** Every captured session compiles into a compact, citeable **AI Session Dossier**, a **Click-to-Root-Cause causal chain** (frustrated click → failing fetch/XHR → backend OTel error span → symbolicated JS exception), and a portable **Repro Bundle** (HAR 1.2 + ordered DOM actions + symbolicated stacks + Web Vitals + backend traces). Coding agents can also decrypt and inspect `rrweb` replays directly via `inspect_replay` (`summary`, `timeline`, or semantic `dom_snapshot`) over the **40-tool Streamable HTTP MCP server** at `POST /mcp`.
- **Automatic UX & Responsive Ergonomics detection.** Beyond 12 off-main-thread frustration signals (`$rageclick`, `$dead_click`, `$slow_click`, `$error_click`, `$api_error_click`, `$mouse_thrash`, `$excessive_scroll`, `$hover_thrash`, `$field_thrash`, `$zero_click_page`, `$inactivity`, `$back_and_forth`), the SDK automatically detects mobile and narrow-viewport layout defects — `horizontal_overflow`, `chrome_crowding` (sticky/fixed bars eating viewport), `small_tap_target` (`<36px`), `crowded_tap_targets` (`<6px` gap), `pinch_zoom` (`>=1.25x`), `input_auto_zoom` (`<16px` focused inputs), and `keyboard_occlusion` — surfacing them in `ux_diagnostics`, Session Dossiers, MCP, and the UI.
- **Unsampled by default, bounded by design.** Every session records events, frustration, Responsive Ergonomics, Web Vitals/LoAF, console/errors, same-origin network headers/bodies, and `rrweb` replay (with idle-pause capture, sanitized canvas frames, and cross-origin iframe support). Storage stays bounded via content-addressed asset deduplication, ZSTD compression, per-project TTLs, and an ordered quota degradation ladder (`replay → bodies → console → events`) rather than blind sampling.
- **Privacy & encryption baked into the wire format.** A non-overridable header, URL, and body PII redaction floor runs identically in TypeScript and Rust (enforced by shared test vectors in `spec/redaction-vectors.json`). Replay chunks are envelope-encrypted with per-session keys so crypto-shredding via the Erasure API makes a session immediately unreadable. AI scanner outputs pass through a strict server-side PII output gate.
- **Database-enforced multi-tenancy & modern auth.** Tenant and access-policy isolation does not rely on application-layer `WHERE` clauses. `turmeric-chaccess` provisions per-project and per-access-policy ClickHouse users with native row policies, withheld column grants, and materialized JSON-key sanitizers, backed by a versioned reader manifest reloaded live without restarts. Auth supports scoped API tokens, **OIDC PKCE browser SSO**, and **OIDC / workload Bearer JWT verification** (asymmetric-only `RS*`/`PS*`/`ES*`/`EdDSA` with cached JWKS discovery, multi-org principals, per-agent workload grants, and `catalog_only` MCP federation accounts).
- **One query compiler for every surface.** `turmeric-query` compiles a typed JSON insight spec (`spec/insight.schema.json`) into guarded ClickHouse SQL for **Trends, Funnels, Retention, Stickiness, Lifecycle, and Paths** — with retroactive virtual events, property rules, lookup tables, endpoint patterns, bot/AI-agent taxonomy, formulas, breakdowns, and read-time identity resolution. The UI, REST API, Alerts, and MCP agents always compute the exact same numbers.

---

## Architecture

```mermaid
flowchart TB
  SDK["<b>Browser + @turmeric/browser</b><br/>~17.8 KiB gz · autocapture · rrweb · vitals · responsive"]:::ext
  CADDY["<b>Caddy + edge/caddy</b><br/>HTML inject · forward_auth identity · HMAC tokens · CSP · fail-open"]:::turmeric

  APP["<b>Your Web App</b><br/>React · Svelte · Vue · SSR"]:::ext
  OTEL["<b>OTel Collector</b><br/>backend traces"]:::ext

  INGEST["<b>turmeric ingest</b><br/>token verify · PII floor · quota ladder"]:::turmeric
  NATS[("<b>NATS JetStream</b><br/>R3 · mTLS")]:::store
  WORKER["<b>turmeric worker</b><br/>symbolication · encryption · asset dedupe"]:::turmeric

  subgraph Data["Data & State"]
    CH[("<b>ClickHouse</b><br/>turmeric.* + otel.otel_traces<br/>per-project row policies")]:::store
    S3[("<b>S3 Object Storage</b><br/>encrypted replay · deduped assets<br/>sourcemaps")]:::store
    PG[("<b>PostgreSQL 17</b><br/>control plane · RBAC<br/>workspace · OCSF audit")]:::store
  end

  API["<b>turmeric api</b><br/>M5 query compiler · derive · AI scanners · OIDC / workload JWT"]:::turmeric

  UI(["<b>Exploration UI</b><br/>/app · OIDC SSO"]):::consumer
  MCP(["<b>Coding Agents</b><br/>/mcp · 40 tools"]):::consumer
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

  CH --> API
  S3 --> API
  PG <--> API

  API --> UI
  API --> MCP
  API <--> IAC

  classDef turmeric fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#451a03
  classDef ext fill:#f1f5f9,stroke:#64748b,stroke-width:1.5px,color:#0f172a
  classDef store fill:#e0f2fe,stroke:#0284c7,stroke-width:1.5px,color:#0c4a6e
  classDef consumer fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#14532d
  style Data fill:transparent,stroke:#94a3b8,stroke-dasharray:4 4
```

> `turmeric ingest`, `turmeric worker`, and `turmeric api` all run from one multi-role Rust binary (`bins/turmeric`); `edge/caddy` also proxies hashed SDK assets from `/_turmeric/s/*.js`.

---

## Evidence, investigation and product metrics

Apply the packaged PostgreSQL and ClickHouse migrations before rolling out the new API, worker and SDK. Refresh the ClickHouse reader views for time-window replay queries. Set Caddy `release_header X-Release` when the upstream returns its build identifier in that response header. The SDK accepts `turmeric.outcome("checkout", { ok: true })` after initialization.

The API evaluates the last closed hour against the preceding 24 hours. It requires at least 30 exposed sessions in each window, three affected sessions and a rate above 1.5 times baseline. It groups findings by project and category. Recovery needs a monitoring window and a later healthy observation on a different known release. A missing release can itself signal instrumentation degradation. Existing legacy scanners are disabled during migration. Review their kinds before re-enabling them. Prompts are descriptive metadata.

Use `get_evidence` with a project and session, optionally supplying an observation UUID. The [portable schema](spec/evidence-bundle.schema.json) covers links, coverage and verification criteria. `inspect_replay` accepts epoch `at_ms`, a node ID, text, or a simple tag, class or ID selector. A missing snapshot yields no HTML. Inspect coverage and truncation before drawing conclusions. Use `diff_dom` for mutations between two epoch milliseconds.

Standalone is the default. `[api.agent_runtime]` with `kind = "none"` leaves deterministic findings and MCP available and returns HTTP 501 on investigation requests. To opt into Daimyo, supply `TURMERIC_DAIMYO_TOKEN` or Helm `config.api.agentRuntime.daimyo.existingSecret` with key `token`, and configure the deployed operation.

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

The operation receives the question, bounded evidence, project and session identifiers, and a read-only MCP reference. Configure a dedicated workload JWT client named `turmeric-investigator` with project event read access. This client can call only `get_evidence` for the active investigation, up to 12 calls before its deadline. The agent should return a summary and an array of exact evidence references in `citations`. Verification checks reference membership and continued existence in storage. It cannot establish whether the conclusion follows from the citations. Session erasure removes local investigation records, linked findings and scanner results. Configure retention and deletion separately at the external runtime.

Product UX export defaults off. Set the worker’s OTLP/HTTP collector endpoint through Helm `telemetry.otlpEndpoint` and configure each project via `PUT /api/v1/projects/{project}/otel-export` or OpenTofu.

```hcl
resource "turmeric_otel_export" "web" {
  project_id             = turmeric_project.web.id
  enabled                = true
  service_name           = "orion"
  service_namespace      = "orion"
  deployment_environment = "home"
}
```

The worker sends closed-minute delta sums and histograms under the product resource, with up to eight normalized release labels per window. It omits raw URLs, user and session IDs, messages and fingerprints. Export is best effort and skips missed windows after downtime.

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
| **Session Intelligence, Replay & Debugging (15)** | `get_evidence`, `inspect_interaction`, `diff_dom`, `find_sessions`, `get_session`, `session_dossier`, `inspect_replay`, `list_errors`, `error_issue`, `root_cause`, `repro_bundle`, `get_trace`, `patterns`, `ux_diagnostics`, `compare_windows` | Frustration/notability search, chronological AI dossiers, safe decrypted `rrweb` inspection (`summary` / `timeline` / semantic `dom_snapshot` + random-access `chunk_seq`), symbolicated error issues, click-to-root-cause chains, HAR 1.2 repro bundles, tenant-verified `otel.otel_traces` waterfalls, Drain3 clustering, form/3P-tax/hydration/Responsive Ergonomics diagnostics, Release Guard comparisons |
| **Product & Web Analytics, People & SQL (8)** | `web_analytics`, `heatmaps`, `list_people`, `get_person`, `list_events`, `query_insight`, `raw_sql`, `describe_schema` | Traffic + bot/AI-agent breakdown + Web Vitals P75/P95, click/rage/dead/scroll heatmaps, merged user profiles, raw event cursor search, M5 structured insights, row-policy-isolated ClickHouse SQL |
| **AI Watch, Investigator & Scanners (5)** | `ai_watch`, `ai_investigate`, `list_scanners`, `manage_scanner`, `run_scanner` | Prioritized "What to Watch" triage feed, evidence-grounded NL investigation with citations, deterministic session scanning and ratings |
| **Workspace Objects & Retroactive Definitions (5)** | `list_workspace_objects`, `save_workspace_object`, `simulate_alert`, `list_definitions`, `put_definition` | Saved insights, dashboards, deploy/incident annotations, cohorts, threshold alerts + 7-day dry-run simulation, and query-time `virtual-events`, `property-rules`, `lookup-tables`, and `endpoint-patterns` (with `dry_run` + `If-Match` ETags) |

---

## Embedded Exploration UI (`/app`)

Turmeric embeds its SvelteKit 5 + Bits UI (Radix) + Tailwind v4 + ECharts 6 static SPA directly into the Rust binary via `rust-embed`, with light/dark/system themes, deep-linkable routes (`/sessions/[id]`, `/errors/[fingerprint]`, `/people/[id]`), **OIDC PKCE SSO** (`/auth/login`), and Bearer token sign-in:

1. **Sessions & Replay** (`/sessions`) — Frustration/notability queue, human-readable AI Session Dossier, Click-to-Root-Cause chain, interactive decrypted `rrweb` player (`ReplayPlayer`), poll-grouped & failure-prioritized Network + Errors + OTel Trace tabs, and 1-click HAR 1.2 Repro Bundle export.
2. **Errors & Patterns** (`/errors`) — Fingerprinted Errors Inbox with symbolicated stacks, Drain3 clustered error/console/network templates, and Responsive Ergonomics / UX Diagnostics tables.
3. **Findings inbox** (`/ai`) shows exposure, affected sessions, release and lifecycle state. Open the example session at the observation time or submit it to a configured runtime and inspect citations.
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
provider "turmeric" {
  endpoint   = "https://turmeric.example.com"
  managed_by = "opentofu"
}

resource "turmeric_project" "web" {
  org_id = var.org_id
  slug   = "web-app"
  name   = "Web App"
}

resource "turmeric_definition" "sdk_config" {
  project_id = turmeric_project.web.id
  kind       = "sdk_config"
  name       = "default"
  spec_json  = jsonencode({ capture_network = true, capture_replay = true, capture_vitals = true })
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
| **Cross-language contract drift** | Rust, Go, and TypeScript validate against the same JSON schemas (`openapi.json`, `insight.schema.json`, `repro-bundle.schema.json`, `wire.schema.json`) and shared token/redaction/remote-config test vectors in CI |
| **Packaging & operations** | Single multi-role container image, published OCI Helm chart (`0.1.0-g<sha>`) with NATS JetStream mTLS support, `rust-otel-kit` self-telemetry, and Grafana operations dashboard |

---

## Repository Layout

### Rust Workspace (`bins/` & `crates/`)

| Crate | Role |
| --- | --- |
| `bins/turmeric` | Single multi-role binary (`ingest`, `worker`, `api`, `migrate`, `bootstrap`, `clickhouse-sync`) |
| `crates/turmeric-protocol` | Wire schema (`spec/wire.schema.json`), shared PII redaction floor, channel validation |
| `crates/turmeric-token` | Short-lived HMAC-SHA256 session-bound ingest tokens (`tmt1.`) |
| `crates/turmeric-ingest` | High-throughput `/_turmeric/e` HTTP ingest, streaming quota evidence & degradation ladder, NATS R3 publish |
| `crates/turmeric-store` | ClickHouse schema migrations, JetStream batch writer, replay envelope encryption, index reconciliation & asset dedupe |
| `crates/turmeric-symbolicate` | Bounded server-side sourcemap fetcher, cache, and stack frame symbolicator |
| `crates/turmeric-control` | PostgreSQL 17 control plane, multi-org RBAC, scoped tokens, access policies, OCSF audit, IaC ETags, workspace & AI tables |
| `crates/turmeric-chaccess` | Native ClickHouse per-project & per-access-policy row-policy, column grant, and JSON-key sanitizer reconciler |
| `crates/turmeric-query` | Typed M5 insight spec (`spec/insight.schema.json`) & ClickHouse SQL compiler |
| `crates/turmeric-derive` | Deterministic Session Dossier, Repro Bundle (HAR 1.2), Root Cause, Drain3 Patterns, Release Guard, UX & Responsive Ergonomics Diagnostics |
| `crates/turmeric-api` | REST API, Debug APIs, 40-tool Streamable HTTP MCP (`/mcp`), OIDC & workload Bearer JWT auth, OpenAPI 3.1, AI Scanners, embedded UI |
| `crates/turmeric-objects` | S3-compatible object store abstraction with envelope encryption |
| `crates/turmeric-telemetry` | OpenTelemetry lifecycle, HTTP spans, and NATS trace propagation (`rust-otel-kit`) |

### Edge, SDK, UI, IaC & Deployment

| Path | Description |
| --- | --- |
| `sdk/browser/` | TypeScript browser SDK (`@turmeric/browser`): autocapture, 12 frustration + 6 Responsive Ergonomics checks, Web Vitals + LoAF, fetch/XHR + `traceparent`, console/errors, idle-pause, lazy `rrweb` recorder, gzip worker, IndexedDB outbox |
| `edge/caddy/` | Go Caddy module (`http.handlers.turmeric`): streaming `<head>` injection, SRI + CSP nonce/hash rewriting, `forward_auth` identity, consent, `Document-Policy: js-profiling`, `/_turmeric/renew`, `/_turmeric/*` proxy, fail-open guarantees |
| `ui/` | Embedded SvelteKit 5 + Bits UI + Tailwind v4 + ECharts 6 Exploration UI served at `/app` |
| `terraform-provider-turmeric/` | Go OpenTofu/Terraform provider (`terraform-plugin-framework`) for projects, members, tokens, edge credentials, definitions, alerts, scanners, and data sources |
| `schema/` | ClickHouse SQL schema (`events`, `sessions`, `network`, `errors`, `vitals`, `replay_index`, `person_distinct_id`, `definitions`, `usage`, `ingestion_warnings`) |
| `spec/` | Cross-language JSON schemas & test vectors (`openapi.json`, `wire.schema.json`, `insight.schema.json`, `repro-bundle.schema.json`, `token-vectors.json`, `redaction-vectors.json`, `remote-config-vectors.json`) |
| `deploy/helm/turmeric/` | Production OCI Helm chart with NATS 2.11 JetStream subchart (mTLS), OIDC secrets, pre-upgrade migration hook, and render tests |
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
- [`docs/spec.md`](docs/spec.md) — Authoritative design specification
- [`docs/decisions.md`](docs/decisions.md) — Architectural decision log (decisions 1–25)
- [`docs/security/m4-security-audit.md`](docs/security/m4-security-audit.md) — Whole-repository M4 security audit report
- [`docs/field-guide.md`](docs/field-guide.md) — Recurring CI/test issues and proven remedies
- [`edge/caddy/README.md`](edge/caddy/README.md) — Caddy edge module behavior, CSP/consent rules, and directive reference
- [`deploy/helm/turmeric/README.md`](deploy/helm/turmeric/README.md) — Helm chart values and production deployment contract
- [`e2e/README.md`](e2e/README.md) — Running Playwright E2E and budget benchmarks
- [`spec/`](spec/) — Cross-language JSON schemas and test vectors
