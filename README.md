# Turmeric

**Self-hosted, multi-tenant product analytics and session intelligence in Rust — zero-touch capture through your edge proxy, unsampled encrypted replay, and a single query compiler joined directly to backend OpenTelemetry traces in ClickHouse.**

Put Turmeric in front of any web app behind Caddy and you get autocapture, frustration signals, Web Vitals, console logs, symbolicated frontend errors, same-origin network capture with W3C `traceparent` propagation, and unsampled `rrweb` session replay — without adding a line of code to the app.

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

The Caddy module streams the SDK bootstrap into `<head>`, reads identity from your auth proxy headers, mints short-lived session-bound HMAC ingest tokens, handles consent and CSP nonces/hashes, proxies `/_turmeric/*` same-origin, and fails open on any error so your app never notices if analytics is down.

> **Status:** Active development (`0.1`). The capture pipeline, browser SDK, Caddy edge module, replay storage & encryption, server-side sourcemap symbolication, multi-tenant Postgres control plane, ClickHouse native tenant isolation, quota engine, and insight query compiler are built and verified in CI. The full Exploration UI, MCP server, AI scanners/repro bundles, and OpenTofu provider are next (see [Roadmap](#roadmap)).

---

## Why Turmeric

Most self-hosted product analytics tools force a trade-off: either a toy counter with no replay/debugging depth, or a sprawling ~10-service stack whose SSO, access controls, and enterprise features stay locked behind a cloud tier.

Turmeric takes a different path:

- **Zero-touch capture and identity at the edge.** A thin Go Caddy module (`edge/caddy`) injects the browser SDK, inherits authenticated identity from `forward_auth` headers (never trusting client-claimed user IDs), and propagates `traceparent` so a frustrated click or JS exception joins straight to backend spans in `otel.otel_traces`.
- **Unsampled by default, bounded by design.** Every session records events, frustration signals, Web Vitals/LoAF, console/errors, network, and `rrweb` replay. Cost is controlled with content-addressed asset deduplication, ZSTD compression, per-project TTLs, and an ordered quota degradation ladder (`replay → bodies → console → events`) rather than blind sampling.
- **Privacy and encryption baked into the wire format.** A non-overridable header and URL PII redaction floor runs identically in both TypeScript and Rust (enforced by shared test vectors). Replay chunks are envelope-encrypted with per-session keys — shredding a session key makes its replay immediately unreadable.
- **Database-enforced multi-tenancy.** Tenant isolation does not rely on application-layer `WHERE` clauses. `turmeric-chaccess` provisions per-project and per-access-policy ClickHouse users with native row policies, withheld column grants, and hidden JSON key sanitization, backed by a versioned reader manifest reloaded live.
- **One query compiler for every surface.** `turmeric-query` compiles a typed JSON insight spec (`spec/insight.schema.json`) into guarded ClickHouse SQL for trends, funnels, retention, stickiness, lifecycle, and paths — with retroactive virtual events, property rules, lookup tables, formulas, breakdowns, and read-time identity resolution. The UI, API, alerts, and MCP agents all read the exact same numbers.
- **Built for AI-assisted frontend debugging.** Captured sessions, symbolicated stacks, network/console timelines, and backend OTel traces feed into citeable session dossiers, reproducible bug bundles, and a curated MCP server so coding agents can diagnose real UI bugs directly from production telemetry.

### Is it for you?

Turmeric is built to run on a self-hosted Kubernetes cluster (originally [Aether](https://github.com/shedrachokonofua/aether)) alongside ClickHouse, PostgreSQL 17, NATS JetStream, and S3-compatible object storage (Ceph RGW / MinIO / SeaweedFS). If you already run ClickHouse for OpenTelemetry and want deep session intelligence, error symbolication, and product analytics across many internal and external web apps in a single ~100 MiB-per-role Rust binary, this fits.

If you just want lightweight pageview counts on a static blog, Umami or Plausible will be much simpler.

---

## Architecture

```mermaid
flowchart TB
  subgraph Client["Browser & Edge"]
    APP["Web Apps (React, Svelte, etc.)<br/>@turmeric/browser SDK + lazy rrweb"]
    CADDY["Edge Proxy (edge/caddy)<br/>HTML injection · auth headers · /_turmeric/*"]
  end

  subgraph Core["turmeric (single Rust binary, role-split)"]
    ING["ingest role<br/>HMAC tokens · redaction floor · quotas"]
    WRK["worker role<br/>ClickHouse writer · symbolicator · def mirror"]
    API["api role<br/>REST · async query runner · control plane · UI · /mcp*"]
  end

  subgraph Infra["Storage & Transport"]
    NATS[("NATS JetStream (R3)<br/>6 channel streams")]
    CH[("ClickHouse<br/>turmeric.* + otel.otel_traces")]
    PG[("PostgreSQL 17 (CNPG)<br/>orgs · policies · jobs · audit")]
    S3[("S3 / Ceph RGW<br/>encrypted replays · deduped assets · sourcemaps")]
  end

  APP -->|same-origin /_turmeric/*| CADDY
  CADDY -->|config + keys| API
  CADDY -->|proxied batches| ING
  ING -->|PubAck before 200| NATS
  ING -.->|project/quota cache| PG
  NATS --> WRK
  WRK --> CH
  WRK --> S3
  WRK -.->|definitions + retention| PG
  API -->|per-project & restricted CH users| CH
  API --> PG
  API --> S3
```

*\* `/mcp` server is planned for Phase 2 (`turmeric-mcp`).*

### One binary, four roles

`bins/turmeric` compiles to a single Rust binary invoked by subcommand:

| Command / Role | Responsibility |
| --- | --- |
| `turmeric ingest` | Stateless HTTP ingest for all channels (`events`, `network`, `errors`, `vitals`, `replay`), HMAC token & origin verification, `sent_at` clock-skew correction, redaction floor, quota enforcement & degradation, embedded hashed SDK serving, JetStream R3 publish before ack. |
| `turmeric worker` | Supervised JetStream consumers writing deduplicated batches into ClickHouse and encrypted replay chunks/assets into S3; bounded server-side sourcemap symbolication; Postgres-to-ClickHouse definition mirror; read-time identity dictionary updates; usage reconciliation. |
| `turmeric api` | Authenticated REST API, durable async insight query executor with fair per-project scheduling and `KILL QUERY` cancellation, control-plane CRUD with strong ETags / `If-Match` / `managed_by` IaC semantics, replay streaming & shredding, erasure runner, sourcemap upload API, edge config endpoint, and embedded SvelteKit SPA at `/app`. |
| `turmeric migrate` / `bootstrap` | Applies ClickHouse and Postgres migrations, seeds orgs/projects/tokens/edge credentials, and provisions ClickHouse reader credentials (`turmeric-chaccess`). |

---

## What's Inside

### Rust Workspace (`crates/`, `bins/`)

| Crate | Role |
| --- | --- |
| `turmeric-protocol` | Shared wire schema, channel envelopes, PII redaction floor, header denylist, remote config types. |
| `turmeric-token` | Short-lived HMAC ingest tokens (`kid` rotation, origin & session binding) verified against cross-language vectors. |
| `turmeric-ingest` | HTTP ingest handlers, decompression/depth/size caps, per-project quota ledger, degradation adapter, SDK asset server. |
| `turmeric-store` | NATS JetStream producer/consumers, ClickHouse batch writers, dead-letter isolation, migration runner. |
| `turmeric-objects` | S3/RGW client, per-session AES-GCM replay envelope encryption, content-addressed asset deduplication, sourcemap storage. |
| `turmeric-symbolicate` | Bounded sourcemap resolver and stable error fingerprinting (capped per-batch fetch/parse/memory budgets). |
| `turmeric-control` | PostgreSQL 17 control plane (`sqlx`): orgs, projects, members/roles, hashed API tokens, signing keys, edge creds, retention, quotas, definitions, access policies, async query jobs, erasure jobs, audit log. |
| `turmeric-chaccess` | Native ClickHouse multi-tenant isolation: per-project & restricted-surface users, row policies, column grants, JSON key sanitization, versioned reader manifest. |
| `turmeric-query` | Insight spec contract (`spec/insight.schema.json`) and guarded ClickHouse SQL compiler for trends, funnels, retention, stickiness, lifecycle, and paths. |
| `turmeric-api` | Axum HTTP server, scoped bearer auth, async query runner, control/IaC/replay/sourcemap/erasure routes, embedded UI. |
| `turmeric-telemetry` | OpenTelemetry tracing & metrics (`tracing-opentelemetry` + OTLP) for Turmeric's own operations. |

### Edge, SDK, UI & Deployment

| Path | Description |
| --- | --- |
| `sdk/browser/` | TypeScript browser SDK (`@turmeric/browser`): any-element autocapture, element auto-naming, SPA navigation, frustration Web Worker (rage/dead/slow/error clicks, thrash, excessive scroll), Web Vitals + LoAF + JS self-profiling, fetch/XHR capture + `traceparent`, console/errors, lazy-loaded `rrweb` recorder, gzip worker, IndexedDB outbox, `sendBeacon`/`keepalive` unload splitting. |
| `edge/caddy/` | Go Caddy module (`http.handlers.turmeric`): streaming `<head>` injection, CSP nonce/hash rewriting, opt-in/cookieless consent, `/_turmeric/renew`, `/_turmeric/*` proxy, fail-open guarantees. See [`edge/caddy/README.md`](edge/caddy/README.md). |
| `ui/` | Embedded SvelteKit 5 + Tailwind v4 + ECharts static SPA served at `/app` *(currently the M1 live event stream & counts view; full Exploration UI is in progress)*. |
| `schema/` | ClickHouse SQL schema (`events`, `sessions` MV rollups, `network`, `errors`, `vitals`, `replay_index`, `person_distinct_id`, `definitions`, `usage`, `ingestion_warnings`). |
| `spec/` | Cross-language contracts with CI drift checks: `wire.schema.json`, `insight.schema.json`, `definition.schema.json`, `access-policy.schema.json`, `edge-config.schema.json`, `sdk-config.schema.json`, `token-vectors.json`, `redaction-vectors.json`, `remote-config-vectors.json`. |
| `deploy/helm/turmeric/` | Production Helm chart with NATS 2.11 JetStream subchart, migration hook, and render tests. See [`deploy/helm/turmeric/README.md`](deploy/helm/turmeric/README.md). |
| `e2e/` | Playwright end-to-end suite through real `xcaddy`-built Caddy, ingest, NATS, worker, ClickHouse, Postgres, S3, and API, plus storage & runtime budget harnesses. See [`e2e/README.md`](e2e/README.md). |

---

## Engineering Budgets & Invariants

Turmeric enforces explicit operational budgets in CI (`e2e/budgets.json`, `docs/spec.md` §23):

| Budget | Target / Cap |
| --- | --- |
| Idle memory per role | `< 100 MiB` RSS each for `ingest`, `worker`, and `api` |
| Ingest p99 latency | `< 250 ms` across 200 concurrent batches (100 events + mapped error each) with JetStream R3 `PubAck` |
| SDK core bundle | Gzipped core size cap verified in CI; `rrweb` recorder is lazy-loaded |
| Worker symbolication bounds | Max 8 map fetches, 8 map parses (≤ 16 MiB each), and 512 KiB symbolicated output per batch |
| Cross-language contract drift | Rust, Go, and TypeScript all execute the same JSON schemas and token/redaction/config vectors in CI |

---

## Local Development

Requirements: Rust (toolchain pinned in [`rust-toolchain.toml`](rust-toolchain.toml)), Go, [Bun](https://bun.sh), Docker/Colima, [Task](https://taskfile.dev), and optionally `xcaddy` + `helm`.

```bash
# 1. Start local Postgres 17, NATS 2.11 JetStream, ClickHouse, and MinIO
task dev:up

# 2. Run migrations and seed a local org, project, credentials, and ClickHouse reader manifest
task dev:seed

# 3. Run the Rust workspace tests, Go Caddy module tests, and Helm chart tests
task test
task edge:test
task chart:test
```

SDK and UI checks:

```bash
cd sdk/browser && bun test
cd ui && bun run check && bun test
```

See [`Taskfile.yml`](Taskfile.yml), [`e2e/README.md`](e2e/README.md), and [`AGENTS.md`](AGENTS.md) for running the full Playwright + Caddy end-to-end suite and `ci/rust-test.ts`.

---

## Roadmap

- [x] **M1 — End-to-end event pipeline:** Wire contract, HMAC tokens, Rust `ingest`/`worker`/`api`, ClickHouse schema, NATS JetStream, browser SDK autocapture, minimal embedded UI, Playwright E2E.
- [x] **M2 — Zero-touch Edge & Packaging:** Go Caddy module (streaming HTML injection, auth-header identity, consent, CSP, `/_turmeric/renew`, fail-open), embedded hashed SDK serving, Helm chart + NATS subchart.
- [x] **M3 — Deep Capture, Replay & Budgets:** Network + `traceparent`, Web Vitals/LoAF/profiling, frustration Web Worker, console/errors, server-side sourcemap symbolication, envelope-encrypted `rrweb` replay with content-addressed asset dedupe, runtime & storage budgets.
- [x] **M4 — Multi-Tenancy, Control Plane & Quotas:** Postgres control plane (`turmeric-control`), scoped API tokens, audit log, ClickHouse per-project row-policy isolation (`turmeric-chaccess`), quota engine & degradation ladder, metering API, M4 security audit.
- [ ] **M5 — Query Engine, Identity, Access Policies & IaC API** *(~85% complete — final MRs in flight)*:
  - [x] Insight spec contract, read-time identity, Trends, Funnels (core + strict), Retention, Stickiness, Lifecycle, Paths, retroactive definitions, materialized property columns, sampling, async query job queue, IaC ETag/`If-Match` rules, Erasure API, ClickHouse restricted read surfaces & replay data-view authz.
  - [ ] Remaining M5 MRs: secured insight read capability (`Access-04`), repeated-step ordered funnels, query result cache, raw SQL endpoint, bot taxonomy & test-account filtering.
- [ ] **Live Deployment & AI Frontend Debugging Core** *(next)*:
  - [ ] Production deployment on Aether (`turmeric.home.shdr.ch`) + zero-touch Caddy instrumentation for custom React/Svelte UIs.
  - [ ] Debug read APIs (sessions list/detail, fingerprinted error issues, per-session network/console/vitals timeline, `otel.otel_traces` join).
  - [ ] Session dossier & reproducible bug bundle export (`turmeric-derive`).
  - [ ] Curated MCP server (`/mcp` via `rmcp`, `turmeric-mcp`) for coding agents (`find_sessions`, `session_dossier`, `error_issue`, `root_cause`, `repro_bundle`, `query_insight`, `patterns`).
- [ ] **Exploration UI v1 (`ui/`) & Enterprise Auth:** Keycloak OIDC login, Replay Player (synced network/console/errors/OTel trace waterfall), Errors inbox, Insights Studio, SQL Editor, People/Profiles, Web Analytics, Heatmaps, Dashboards + auto-annotations, Alerts, Data Management.
- [ ] **AI Scanners, Scouts & OpenTofu Provider:** `turmeric-scanners` (breakage/frustration/summary/usability scanners, scheduled scouts, LiteLLM & [Daimyo](https://github.com/shedrachokonofua/daimyo) executors), `terraform-provider-turmeric`, derived analyses (release guard, hydration diffs, form analytics, offline axe-core audit, third-party script tax), SCIM, and Grafana ops dashboards.

---

## Documentation

- [`docs/spec.md`](docs/spec.md) — Authoritative design specification (architecture, schemas, security model, query compiler, AI layer, MCP, budgets)
- [`docs/decisions.md`](docs/decisions.md) — Architectural decision log (decisions 1–25)
- [`docs/security/m4-security-audit.md`](docs/security/m4-security-audit.md) — Whole-repository M4 security audit report
- [`docs/field-guide.md`](docs/field-guide.md) — Recurring CI/test issues and proven remedies
- [`edge/caddy/README.md`](edge/caddy/README.md) — Caddy edge module behavior, CSP/consent rules, and directive reference
- [`deploy/helm/turmeric/README.md`](deploy/helm/turmeric/README.md) — Helm chart values and production deployment contract
- [`e2e/README.md`](e2e/README.md) — Running Playwright E2E and budget benchmarks
- [`spec/`](spec/) — Cross-language JSON schemas, examples, and test vectors
