# Turmeric — plan baseline used for the gap sweep (superseded snapshot)

> Frozen copy of the plan as it stood before the gap sweep. The gap reports' "plan line Lnn" citations refer to this file's original line numbers, offset by the 2 lines of this note. The current design is [`../../spec.md`](../../spec.md); decisions since then are in [`../../decisions.md`](../../decisions.md).

Self-hosted, multi-tenant product analytics + session intelligence. Rust core, TS SDK, thin Go Caddy module + Go OpenTofu provider, ClickHouse + Ceph RGW (S3) + Postgres control plane. Optional Daimyo backend for AI agents.

## Capture (browser SDK, TypeScript)
- Autocapture of click/change/submit/copy/cut/paste on ANY element (not an interactive allowlist), full element chain (nth-child, attrs, direct text only), fail-closed sensitive filter.
- Element auto-naming (data attr > label > aria-label > inner text), Datadog-style.
- SPA pageviews/route changes, pageleave.
- Frustration signals: rage, dead, slow (3s), error click, mouse thrash, excessive scroll; computed in a web worker; per-session frustration score.
- Session replay via rrweb: full+incremental snapshots, shadow DOM, same-origin + cross-origin iframes (postMessage, SDK in child), canvas at fixed fps, inlined stylesheets, lazy-loaded recorder, worker compression.
- Network capture: fetch/XHR, headers + bodies ON by default for same-origin (capped ~150KB, denylist for auth/cookies/hosts), resource timing.
- Console capture (wrap once, arg caps), JS errors (onerror/unhandledrejection), client stack parse, server-side symbolication (fetch public sourcemaps or build plugin).
- Web vitals attribution build (LCP/INP/CLS/TTFB/FCP with sub-parts), Long Animation Frames + RAF jank fallback.
- W3C traceparent injected on same-origin requests -> join to backend OTel traces in same ClickHouse.
- Sessions: 30 min idle / 24h max, 365d identity cookie, cross-subdomain cookie, bfcache rule.
- Delivery: HTTP batching (~3s), gzip, sendBeacon/keepalive on pagehide within 64KiB budget, IndexedDB outbox (bounded), retry/backoff. No websockets (only optional future live view).
- Privacy: mask inputs by default; text masking + network-body default are OPEN decisions; block/ignore selectors.
- Web only planned. No mobile SDKs planned yet. No server-side SDKs planned yet (except ingest API).

## Edge (Caddy module, Go)
- Reverse-proxy SDK injection into HTML (no app code change), works for third-party apps.
- Identity from auth proxy headers (X-Auth-Request-User/Email) -> zero-touch identify.
- Short-lived HMAC ingest token (project, origin, session, user, exp, kid), renewal endpoint.
- <meta name="traceparent"> for document request.
- Same-origin /_turmeric/* ingest path; plus public t.shdr.ch endpoint (Cloudflare proxied) for external apps (Cloudflare Workers helper mints tokens).

## Ingest + storage
- Rust ingest: token/origin checks, size/decompression/depth caps, per-project quotas (429), PVC spool before ack, async drain to ClickHouse, replay chunks to RGW.
- ClickHouse tables: events (raw + derived), person_distinct_id (+dictionary; read-time identity resolution, mega-merge guards), sessions (MV rollup), network, errors, vitals, replay_index, virtual_events. Per-row TTL via expire_at (per-project retention).
- Virtual/retroactive events = saved predicates over raw events (Heap model).

## Analysis / query
- v1: Grafana over ClickHouse (funnels via windowFunnel, retention, paths), per-tenant ClickHouse users with row policies for safe tenant SQL.
- Later: own exploration UI (not designed yet), replay player.
- AI scanners (PostHog Replay Vision model): monitor/classifier/scorer/summarizer over session "dossier" (text timeline) + optional rendered keyframes; results as $scanner_result events; ratings -> few-shot calibration; budgets; via LiteLLM or Daimyo agents.
- Daimyo integration: investigator chat agents over a Turmeric MCP server; anomaly -> webhook -> workflow -> agent investigates -> optional GitLab issue/MR with approvals.
- Anomaly detection on derived metrics (scheduled), alerts via Grafana.

## Platform
- Multi-tenant: org -> project (app x env); members/roles via OIDC; scoped API tokens; audit log; quotas; usage metering (usage_daily); per-project LLM model allowlist + budgets.
- Full IaC: declarative API (idempotent PUT, ETags, import, write-only secrets, managed_by read-only in UI), OpenAPI generated, OpenTofu provider (projects, members, tokens, signing keys, origins, retention, quotas, virtual events, scanners, alerts, LLM policy, edge creds, SQL creds).
- Own telemetry via OTel (daimyo-telemetry pattern).

## Explicitly NOT in plan (known gaps, confirm/expand)
- Feature flags, experiments/A-B testing, surveys, in-app guides/tours.
- Data warehouse import (Stripe/HubSpot/etc.), reverse ETL, CDP destinations/webhooks.
- Mobile SDKs + mobile replay.
- Server-side SDKs.
- Email/messaging, workflows to users.
- Heatmaps UI (data captured, UI not designed), dashboards UI beyond Grafana.
- Web analytics dashboard (traffic/referrer/UTM/campaign attribution) not explicitly designed.
- Bot filtering/enrichment (UA parse, geo from CF-IPCountry planned; bot lists not).
- LLM analytics/observability, logs product, revenue analytics.
