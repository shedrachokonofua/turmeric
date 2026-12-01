# Turmeric

**Self-hosted, multi-tenant product analytics, session intelligence, and AI frontend debugging in Rust — zero-touch capture through your edge proxy, unsampled encrypted replay, a single ClickHouse query compiler joined directly to backend OpenTelemetry traces, a 14-tool MCP server, and an OpenTofu provider.**

Put Turmeric in front of any React, Svelte, Vue, or server-rendered web app behind Caddy and you get autocapture, frustration signals, Core Web Vitals & LoAF, console logs, symbolicated frontend errors, same-origin network capture with W3C `traceparent` propagation, and unsampled `rrweb` session replay — **without adding a single line of code to the app**.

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

The Caddy module streams the SDK bootstrap into `<head>`, reads authenticated identity from your auth proxy headers, mints short-lived session-bound HMAC ingest tokens, handles consent and CSP nonces/hashes, proxies `/_turmeric/*` same-origin, and fails open on any error so your app never notices if analytics is down.

> **Status:** Complete (`1.0`). Every phase of [`docs/spec.md`](docs/spec.md) is implemented and verified — zero-touch Caddy capture, browser SDK, encrypted replay, server-side sourcemap symbolication, multi-tenant Postgres control plane, ClickHouse native tenant isolation, M5 query compiler, derived session intelligence (`turmeric-derive`), 14-tool Streamable HTTP MCP server (`/mcp`), 9-tab Exploration UI v1 + OIDC SSO, AI scanners/scouts with PII output gate, OpenAPI 3.1 (`spec/openapi.json`), Go OpenTofu provider (`terraform-provider-turmeric`), and Grafana operations dashboard.

---

## Why Turmeric

Most self-hosted product analytics tools force a trade-off: either a toy counter with no replay/debugging depth, or a sprawling ~10-service stack whose SSO, access controls, and enterprise features stay locked behind a cloud tier.

Turmeric takes a different path:

- **Zero-touch capture and identity at the edge.** A thin Go Caddy module (`edge/caddy`) injects the browser SDK, inherits authenticated identity from `forward_auth` headers (never trusting client-claimed user IDs), and propagates `traceparent` so a frustrated click or JS exception joins straight to backend spans in `otel.otel_traces`.
- **Built for AI-assisted frontend debugging.** Every captured session compiles into a compact, citeable **AI Session Dossier**, a **Click-to-Root-Cause causal chain** (frustrated click -> failing fetch/XHR -> backend OTel span -> JS exception), and a portable **Repro Bundle** (HAR 1.2 + DOM actions + symbolicated stacks + Web Vitals + backend traces) — all queryable directly by coding agents over Streamable HTTP MCP at `POST /mcp`.
- **Unsampled by default, bounded by design.** Every session records events, frustration signals, Web Vitals/LoAF, console/errors, network, and `rrweb` replay. Cost is controlled with content-addressed asset deduplication, ZSTD compression, per-project TTLs, and an ordered quota degradation ladder (`replay -> bodies -> console -> events`) rather than blind sampling.
- **Privacy and encryption baked into the wire format.** A non-overridable header, URL, and body PII redaction floor runs identically in both TypeScript and Rust (enforced by shared test vectors). Replay chunks are envelope-encrypted with per-session keys — shredding a session key makes its replay immediately unreadable. AI scanner outputs pass through a strict server-side PII output gate.
- **Database-enforced multi-tenancy.** Tenant isolation does not rely on application-layer `WHERE` clauses. `turmeric-chaccess` provisions per-project and per-access-policy ClickHouse users with native row policies, withheld column grants, and hidden JSON key sanitization, backed by a versioned reader manifest reloaded live.
- **One query compiler for every surface.** `turmeric-query` compiles a typed JSON insight spec (`spec/insight.schema.json`) into guarded ClickHouse SQL for Trends, Funnels, Retention, Stickiness, Lifecycle, and Paths — with retroactive virtual events, property rules, lookup tables, formulas, breakdowns, and read-time identity resolution. The UI, API, alerts, and MCP agents all read the exact same numbers.

---

## Architecture

```mermaid
flowchart TB
  subgraph Client["Any Web App (React, Svelte, SSR, 3rd-party)"]
    SDK["@turmeric/browser SDK\n(autocapture, frustration worker, vitals,\nfetch/XHR + traceparent, errors, rrweb)"]
  end

  subgraph Edge["Edge Proxy (Caddy)"]
    CADDY["edge/caddy module\n(HTML head injection, forward_auth identity,\nHMAC token minting, CSP & consent, fail-open)"]
  end

  subgraph Core["Turmeric Single Rust Binary (bins/turmeric)"]
    INGEST["turmeric ingest\n(token verify, redaction floor, quota ladder)"]
    WORKER["turmeric worker\n(JetStream consumer, sourcemap symbolication,\nreplay envelope encryption & asset dedupe)"]
    API["turmeric api\n(M5 Insights, ClickHouse SQL, Debug & Derive,\nMCP /mcp, AI Scanners, OIDC, Embedded UI /app)"]
  end

  subgraph Data["Data & Observability"]
    NATS["NATS JetStream (R3)"]
    CH["ClickHouse\n(turmeric.* + otel.otel_traces)"]
    PG["PostgreSQL 17\n(control plane, workspace, OIDC, AI)"]
    S3["S3 Object Storage\n(encrypted replay, deduped assets, sourcemaps)"]
  end

  SDK --> CADDY
  CADDY -->|"/_turmeric/e"| INGEST
  CADDY -->|"/_turmeric/s/*.js"| API
  INGEST --> NATS
  NATS --> WORKER
  WORKER --> CH
  WORKER --> S3
  API --> CH
  API --> PG
  API --> S3
```

---

## AI Frontend Debugging & MCP Server (`/mcp`)

Point Claude Code, Cursor, Antigravity, or any MCP-compatible agent at `POST https://turmeric.example.com/mcp` with a scoped Bearer token:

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

### Curated MCP Tools (14)

| Tool | Purpose |
| --- | --- |
| `list_projects` | Discover organizations and projects accessible to the token |
| `find_sessions` | Filter sessions by frustration score, notability, errors, replay, URL, or user |
| `session_dossier` | Generate a compact, citeable chronological Markdown & structured timeline for a session |
| `root_cause` | Correlate frustrated clicks -> failing network calls -> backend `otel.otel_traces` spans -> JS exceptions |
| `repro_bundle` | Export a portable bug bundle (`spec/repro-bundle.schema.json`) with HAR 1.2, DOM actions, symbolicated errors, vitals, and traces |
| `list_errors` | List grouped frontend errors and console failures ranked by occurrences and affected sessions |
| `error_issue` | Inspect symbolicated stack frames, release history, and sample occurrences for an error fingerprint |
| `get_trace` | Fetch tenant-verified backend OpenTelemetry waterfall spans from `otel.otel_traces` |
| `patterns` | Cluster error messages, console logs, or failed API endpoints into Drain3 templates |
| `ux_diagnostics` | Surface form abandonment, third-party script latency tax, dead/frustrating UI elements, and React/Svelte SSR hydration mismatches |
| `compare_windows` | Release Guard before/after comparison (crash-free rate, frustration, Web Vitals P75, new & spiking error fingerprints) |
| `query_insight` | Run any M5 structured insight (Trends, Funnels, Retention, Stickiness, Lifecycle, Paths) |
| `raw_sql` | Execute read-only ClickHouse SQL against the project's row-policy-isolated reader |
| `describe_schema` | Inspect Turmeric's ClickHouse tables, columns, and aggregation combinators |

---

## Exploration UI v1 (`/app`)

Turmeric embeds its full SvelteKit 5 + Tailwind v4 + ECharts 6 static SPA directly into the Rust binary via `rust-embed`, supporting both **OIDC PKCE SSO** (`/auth/login`) and **Bearer API token** authentication:

1. **Sessions & Replay** — Frustration/notability queue, AI Session Dossier, Click-to-Root-Cause chain, decrypted `rrweb` NDJSON timeline scrubber, synced Network + Errors + OTel Trace tabs, and 1-click Repro Bundle JSON download.
2. **Errors & Patterns** — Fingerprinted Errors Inbox with symbolicated stacks alongside Drain3 clustered log/error/network templates.
3. **AI Hub** — Natural-language AI Frontend Investigator, copy-paste MCP config snippet, prioritized **"What to Watch"** triage feed, and configurable **AI Scanners & Scouts** (LiteLLM/OpenAI-compatible `direct`, `daimyo`, or deterministic fallback, PII output gate, Good/Bad calibration).
4. **Insights Studio** — Visual M5 query builder for Trends, Funnels, Retention, Stickiness, Lifecycle, and Paths with ECharts visualization and Saved Insights library.
5. **SQL Editor** — Read-only ClickHouse SQL workbench with one-click debugging templates and CSV export.
6. **Web Analytics & Heatmaps** — Traffic KPIs, top routes, referrers, Core Web Vitals P75/P95 (LCP/INP/CLS/TTFB), click hotspots, and scroll-depth distribution.
7. **People** — Identified user directory with profile properties and full session history.
8. **Dashboards & Alerts** — Multi-panel Dashboards, release/incident Annotations, and threshold Alerts with historical simulation.
9. **Live & Release Guard** — Live event stream, Ingestion Warnings monitor, and before/after Release Comparison.

---

## Infrastructure as Code (`terraform-provider-turmeric`) & OpenAPI 3.1

Every control-plane and workspace resource supports idempotent `PUT`, `If-Match` ETag optimistic concurrency, `managed_by` ownership tracking, and RFC 9457 Problem Details errors. The live OpenAPI 3.1.0 contract is served at `GET /api/v1/openapi.json` and drift-checked against [`spec/openapi.json`](spec/openapi.json).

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
  kind       = "scout"
  prompt     = "Identify sessions with rage clicks or 5xx API failures on /checkout."
}
```

---

## Repository Layout

### Rust Workspace (`bins/` & `crates/`)

| Crate | Role |
| --- | --- |
| `bins/turmeric` | Single multi-role binary (`ingest`, `worker`, `api`, `migrate`, `bootstrap`, `clickhouse-sync`) |
| `crates/turmeric-protocol` | Wire schema (`spec/wire.schema.json`), shared PII redaction floor, channel validation |
| `crates/turmeric-token` | Short-lived HMAC-SHA256 session-bound ingest tokens (`tmt1.`) |
| `crates/turmeric-ingest` | High-throughput `/_turmeric/e` HTTP ingest, quota degradation ladder, NATS R3 publish |
| `crates/turmeric-store` | ClickHouse schema migrations, JetStream batch writer, replay encryption & asset dedupe |
| `crates/turmeric-symbolicate` | Bounded server-side sourcemap fetcher, cache, and stack frame symbolicator |
| `crates/turmeric-control` | PostgreSQL 17 control plane, RBAC, scoped tokens, OCSF audit, IaC ETags, workspace & AI tables |
| `crates/turmeric-chaccess` | Native ClickHouse per-project & per-access-policy row-policy/grant reconciler |
| `crates/turmeric-query` | Typed M5 insight spec (`spec/insight.schema.json`) & ClickHouse SQL compiler |
| `crates/turmeric-derive` | Deterministic Session Dossier, Repro Bundle (HAR 1.2), Root Cause, Drain3 Patterns, Release Guard, UX Diagnostics |
| `crates/turmeric-api` | REST API, Debug APIs, Streamable HTTP MCP (`/mcp`), OpenAPI 3.1, AI Scanners, OIDC, embedded UI |
| `crates/turmeric-objects` | S3-compatible object store abstraction with envelope encryption |
| `crates/turmeric-telemetry` | OpenTelemetry traces & `turmeric.*` metrics |

### Edge, SDK, UI, IaC & Deployment

| Path | Description |
| --- | --- |
| `sdk/browser/` | TypeScript browser SDK (`@turmeric/browser`): autocapture, frustration Web Worker, Web Vitals + LoAF, fetch/XHR + `traceparent`, console/errors, lazy `rrweb` recorder, gzip worker, IndexedDB outbox |
| `edge/caddy/` | Go Caddy module (`http.handlers.turmeric`): streaming `<head>` injection, CSP nonce/hash rewriting, consent, `/_turmeric/renew`, `/_turmeric/*` proxy, fail-open guarantees |
| `ui/` | Embedded SvelteKit 5 + Tailwind v4 + ECharts 6 Exploration UI v1 served at `/app` |
| `terraform-provider-turmeric/` | Go OpenTofu/Terraform provider (`terraform-plugin-framework`) for projects, members, tokens, edge credentials, definitions, alerts, scanners, and data sources |
| `schema/` | ClickHouse SQL schema (`events`, `sessions`, `network`, `errors`, `vitals`, `replay_index`, `person_distinct_id`, `definitions`, `usage`, `ingestion_warnings`) |
| `spec/` | Cross-language JSON schemas & test vectors (`openapi.json`, `wire.schema.json`, `insight.schema.json`, `repro-bundle.schema.json`, `token-vectors.json`, `redaction-vectors.json`, etc.) |
| `deploy/helm/turmeric/` | Production Helm chart with NATS 2.11 JetStream subchart, pre-upgrade migration hook, and render tests |
| `deploy/grafana/turmeric-operations.json` | Production Grafana operations dashboard for ingest, NATS lag, ClickHouse inserts/queries, replay dedupe, and cache hit rates |
| `e2e/` | Playwright end-to-end suite through real `xcaddy`-built Caddy, ingest, NATS, worker, ClickHouse, Postgres, S3, and API |

---

## Engineering Budgets & Invariants

Turmeric enforces explicit operational budgets in CI (`e2e/budgets.json`, `docs/spec.md` §23):

| Budget | Target / Cap |
| --- | --- |
| Idle memory per role | `< 100 MiB` RSS each for `ingest`, `worker`, and `api` |
| Ingest p99 latency | `< 250 ms` across 200 concurrent batches (100 events + mapped error each) with JetStream R3 `PubAck` |
| SDK core bundle | Gzipped core size cap verified in CI; `rrweb` recorder is lazy-loaded |
| Worker symbolication bounds | Max 8 map fetches, 8 map parses (<= 16 MiB each), and 512 KiB symbolicated output per batch |
| Cross-language contract drift | Rust, Go, and TypeScript all execute the same JSON schemas (`openapi.json`, `insight.schema.json`, `repro-bundle.schema.json`, `wire.schema.json`) and token/redaction vectors in CI |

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

## Roadmap (100% Complete)

- [x] **M1 — End-to-end event pipeline:** Wire contract, HMAC tokens, Rust `ingest`/`worker`/`api`, ClickHouse schema, NATS JetStream, browser SDK autocapture, embedded UI shell, Playwright E2E.
- [x] **M2 — Zero-touch Edge & Packaging:** Go Caddy module (streaming HTML injection, auth-header identity, consent, CSP, `/_turmeric/renew`, fail-open), embedded hashed SDK serving, Helm chart + NATS subchart.
- [x] **M3 — Deep Capture, Replay & Budgets:** Network + `traceparent`, Web Vitals/LoAF/profiling, frustration Web Worker, console/errors, server-side sourcemap symbolication, envelope-encrypted `rrweb` replay with content-addressed asset dedupe, runtime & storage budgets.
- [x] **M4 — Multi-Tenancy, Control Plane & Quotas:** Postgres control plane (`turmeric-control`), scoped API tokens, OCSF audit log, ClickHouse per-project row-policy isolation (`turmeric-chaccess`), quota engine & degradation ladder, metering API, M4 security audit.
- [x] **M5 — Query Engine, Identity, Access Policies & IaC API:** Insight spec contract, read-time identity, Trends, Funnels (core, strict, repeated-step), Retention, Stickiness, Lifecycle, Paths, retroactive definitions, materialized property columns, sampling, async query job queue, query result cache, raw ClickHouse SQL endpoint, bot taxonomy & test-account filtering, secured `ReadCapability` (`Access-04`), IaC ETag/`If-Match` rules, Erasure API.
- [x] **M6 — AI Frontend Debugging Core & MCP Server:** `turmeric-derive` (AI Session Dossier, Repro Bundle + HAR 1.2, Click-to-Root-Cause chain, Drain3 Patterns, Release Guard, UX Diagnostics), 15 Debug Read APIs with tenant-verified `otel.otel_traces` join, 14-tool Streamable HTTP MCP server at `POST /mcp`.
- [x] **M7 — Exploration UI v1, AI Hub, OpenTofu Provider & Ops:** 9-tab SvelteKit 5 + ECharts 6 Exploration UI, OIDC PKCE browser sessions, Saved Insights / Dashboards / Annotations / Cohorts / Alerts + historical simulation, AI Scanners & Scouts with PII output gate & calibration, OpenAPI 3.1 (`spec/openapi.json`), Go OpenTofu provider (`terraform-provider-turmeric`), Grafana operations dashboard (`deploy/grafana/turmeric-operations.json`).

---

## Documentation

- [`docs/spec.md`](docs/spec.md) — Authoritative design specification
- [`docs/decisions.md`](docs/decisions.md) — Architectural decision log (decisions 1–25)
- [`docs/security/m4-security-audit.md`](docs/security/m4-security-audit.md) — Whole-repository M4 security audit report
- [`docs/field-guide.md`](docs/field-guide.md) — Recurring CI/test issues and proven remedies
- [`edge/caddy/README.md`](edge/caddy/README.md) — Caddy edge module behavior, CSP/consent rules, and directive reference
- [`deploy/helm/turmeric/README.md`](deploy/helm/turmeric/README.md) — Helm chart values and production deployment contract
- [`e2e/README.md`](e2e/README.md) — Running Playwright E2E and budget benchmarks
- [`spec/`](spec/) — Cross-language JSON schemas (`openapi.json`, `insight.schema.json`, `repro-bundle.schema.json`, `wire.schema.json`) and test vectors
