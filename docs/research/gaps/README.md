# Gap sweep: what the plan missed

Swept 2026-10-19: the full current catalog of every product in the feature matrix, compared against the plan baseline in [plan-baseline.md](plan-baseline.md) (the "plan line Lnn" citations in the reports refer to its lines). Primary sources only. Every item below traces to a sourced row in one of these reports:

| Report | Products |
|---|---|
| [posthog.md](posthog.md) | PostHog, full catalog, plus the "PostHog surface vs Turmeric" table |
| [suites.md](suites.md) | Amplitude, Mixpanel, Heap, Pendo (124 rows) |
| [replay.md](replay.md) | FullStory, LogRocket, Clarity, Contentsquare/Hotjar, Quantum Metric |
| [rum.md](rum.md) | Datadog, Sentry, Grafana Faro, CloudWatch RUM, New Relic, plus corrections to the earlier matrix |
| [oss-cdp.md](oss-cdp.md) | OpenReplay, Highlight/LaunchDarkly, Matomo, OpenPanel, Countly, Umami, Snowplow, RudderStack, Segment, Jitsu |

## Verdict: more capable than PostHog?

**Not as a platform. Yes at what the plan optimizes for**: zero-touch web capture on apps you don't control, self-hosted, with tenant isolation and full IaC. From [posthog.md § PostHog surface vs Turmeric](posthog.md):

| Coverage | PostHog areas |
|---|---|
| **Ahead** (5) | Web autocapture (any element), web replay (bodies on by default), web vitals/RUM (attribution, LoAF), edge injection plus auth-header identity, real multi-tenant self-host. PostHog's MIT build is single-machine and drops groups, pipelines, RBAC, audit logs and lifecycle. |
| **Parity** (4) | Platform IaC, identity resolution, Replay Vision-style scanners, trace join |
| **Behind** (8) | Product analytics UI, web analytics, heatmaps UI, error tracking (issues), alerts and anomaly detection, cohorts/groups/persons, agent loop (scouts, signals, inbox), MCP breadth |
| **Absent** (8) | Feature flags, experiments, surveys, data warehouse/CDP, revenue/marketing analytics, logs/metrics/LLM observability, workflows/messaging, mobile and server SDKs, notebooks/collaboration |

To be more capable than PostHog for *session intelligence on self-hosted web*, Turmeric needs tiers 1–4 below. The absent areas are separate products and stay out of scope unless you decide otherwise.

## Tier 1: decide before capture ships

These can't be reconstructed after the fact. Shipping capture without them means rewriting history or losing it.

| # | Decision | Why it can't wait | Source |
|---|---|---|---|
| 1 | **Clock-skew correction.** The client sends `sent_at`; ingest shifts `ts` by the difference from server receipt | Without it, the IndexedDB outbox dumps an entire offline batch onto the flush minute | PostHog [posthog.md] |
| 2 | **Group membership on the event** (`$groups`, one group per type) and **profile properties snapshotted onto the event at ingest** | Lets you answer "which account, on which plan, at that moment." A read-time join silently rewrites history when CRM data changes. | PostHog, Pendo [posthog.md, suites.md] |
| 3 | **Release/version stamp on every event.** The edge can inject it. | Needed for version-aware error regression, release health and suspect commits | Datadog, Sentry [rum.md] |
| 4 | **"Count everything, keep the interesting" storage model**: an unsampled thin session row (health, vitals, counts) for every pageload; full replay only via ordered retention rules, a client ring buffer (conditional recording / upload-on-error), and session-hash sampling | Replaces the plan's "record every session," which dominates tenant storage and biases metrics once you sample | Datadog RUM without Limits, LogRocket conditional recording (10 MB lookback), Sentry buffer mode, PostHog triggers [rum.md, replay.md, posthog.md] |
| 5 | **Consent and identity cookie strategy**: consent categories that gate specific features (analytics / replay / network) **enforced in the edge module**; cookieless mode (hash of day + UA + IP + host) for pre-consent traffic; an ITP cookie-extension endpoint so Safari doesn't cap the "365-day" cookie at 7 days | HTML injection puts Turmeric on pages whose owners never wired a consent manager. Clarity has enforced consent for EEA/UK/CH since 2025-10-31. | Pendo, PostHog, Clarity, Snowplow [suites.md, posthog.md, replay.md, oss-cdp.md] |
| 6 | **PII redaction before egress, per channel** (URL / DOM / error message / API URL / body): stable tokens for emails, JWTs, OAuth params, Luhn-valid cards and long digit runs; a **header denylist as a floor that can't be overridden**; keyword body redaction; a per-request redact callback | Turns the plan's open masking decision into a defined mechanism. Bodies on by default isn't safe without it. | Contentsquare, Pendo, PostHog [replay.md, suites.md, posthog.md] |
| 7 | **Per-session replay encryption keys** (crypto-shredding), plus optional **client-side encryption to a tenant public key** for marked elements | A Ceph DELETE isn't an instant GDPR erasure. Tenant-held keys separate "collected" from "readable." | PostHog, Contentsquare [posthog.md, suites.md] |
| 8 | **Anonymous-event mode**: no person processing until identify/group | Cost and privacy for marketing pages that share a project with the app | PostHog [posthog.md] |
| 9 | **One trace-ID encoding** across every writer | `unhex` of a dashed or base64 ID fails silently, and the trace join breaks without anyone noticing | PostHog [posthog.md] |

## Tier 2: zero-touch depth the plan lacks

These make the core thesis stronger.

| Capability | Mechanism | Source |
|---|---|---|
| **Remote SDK config** | A signed document per project (sampling, privacy level, capture switches, tracing allowlist), fetched without blocking init, published as an OpenTofu resource | PostHog, Datadog [posthog.md, rum.md] |
| **JS self-profiling via the edge** | Caddy adds `Document-Policy: js-profiling`; profiles explain the LoAF/INP data already captured. Chromium-only. | Datadog, Sentry [rum.md] |
| **Server-side page views from the edge + agent intelligence** | Caddy access logs become events, so clients that never run JS (AI crawlers, scrapers) still show up. Classify each agent by operator and purpose, using UA, published crawler IP ranges and behavior, instead of only dropping bots. | Snowplow Agent Intelligence, PostHog `$http_log` + bot taxonomy, Quantum Metric [oss-cdp.md, posthog.md, replay.md] |
| **Query-time bot taxonomy** | `isLikelyBot` / traffic type / category / name as virtual properties, with custom rules on UA, CIDR, path and screen | PostHog [posthog.md] |
| **More frustration signals + noise control** | Hover thrash, field thrash, zero-click page, >10 s inactivity, back-and-forth loops, API error within 2 s of a click. Rage-click suppression for steppers, nav and text selection. "Expected behavior" marks that silence known-noisy elements. Learned score per pageview / page group / session. | Contentsquare, PostHog, Pendo [replay.md, posthog.md, suites.md] |
| **Retroactive properties** | Selector-based enrichers stamp properties onto past and future events; derived properties; CSV lookup tables; `data-*-capture-attribute` bags | Contentsquare, Amplitude, Mixpanel, PostHog [suites.md, posthog.md] |
| **Network endpoint patterns** | `/users/*` grouping with specificity rules; regroups data still inside retention | LogRocket [replay.md] |
| **Hydration-mismatch diffs** | SSR mismatch error → DOM/HTML diff from the replay tape, with no extra capture | Sentry [rum.md] |
| **Client guards** | `before_send` predicate plus a client rate cap (e.g. 10/s, burst 100) | PostHog [posthog.md] |
| **Unsampled release health** | Crash-free sessions and release adoption from the thin session row (Tier 1 #4) | Sentry [rum.md] |

## Tier 3: product surfaces to reach and pass PostHog

| Surface | Must include | Source |
|---|---|---|
| Exploration UI | Trends with formulas, breakdowns and period comparison. Funnels with exclusion events and **holding a property constant**. Stickiness, lifecycle (new / returning / resurrecting / dormant, exactly one state per user per interval), correlation, **behavioral cohorts**, group/account analysis. | PostHog, Amplitude, Mixpanel [posthog.md, suites.md] |
| Web analytics | Channels / UTM / referrer, entry/exit, bounce, path cleaning, vitals | PostHog, Umami, Matomo [posthog.md, oss-cdp.md] |
| Heatmaps | Rendered over the **stored rrweb DOM** (counts attached to elements, so layout shifts don't smear them; no headless browser), plus scrollmaps. This needs an explicit scroll-depth property on pageleave, which isn't captured yet. | PostHog [posthog.md] |
| Error tracking | Fingerprints with client override and rules; issue lifecycle; **reopen only on a newer release**; spike detection with a cold-start baseline; suspect commit | PostHog, Datadog, Sentry [posthog.md, rum.md] |
| Replay player | Tab-aware; backend errors and traces inline; comments; share to GitLab; HAR / debug-package export | PostHog, Sentry, LogRocket [posthog.md, rum.md, replay.md] |
| Governance | Tracking plans that are **inferred** (what went missing), with block / omit / quarantine-to-a-side-stream; event and property definitions; live event debugger; visual labeler | Snowplow, Segment, Mixpanel, Amplitude [oss-cdp.md, suites.md] |
| Query cost controls | Sampling with extrapolation, materialization, per-tenant query limits (ingest quotas don't cap a tenant's scans) | Amplitude, Mixpanel, PostHog [suites.md, posthog.md] |
| Access within a tenant | Property-level access (hidden columns return NULL in SQL and MCP), data views, SCIM | PostHog, Mixpanel, Pendo [posthog.md, suites.md] |
| Operator visibility | Per-project ingestion warnings; health checks (no live events, SDK drift, missing pageleave/vitals, injection coverage); ingestion filters with dry-run and test cases | PostHog [posthog.md] |

## Tier 4: AI and agent loop

| Upgrade | Mechanism | Source |
|---|---|---|
| Scanner safety | **PII gate on answers** (one rewrite, then refuse); eligibility (skip <15 s, <10 s active, >1 h, no events); **wait until 35 min of quiet**; observe each scanner × session pair once | PostHog [posthog.md] |
| Scanner economics | **Budget reservation** for pending scans; frozen-config backfill with a cost ceiling | PostHog [posthog.md] |
| Calibration | Ratings distilled into weighted encourage/avoid rules (no identifiers), rather than static few-shot examples | PostHog [posthog.md] |
| Triage | A **notability** score plus a "what to watch" feed that ranks outliers across scanners | PostHog [posthog.md] |
| Built-in taxonomy | A funnel-step usability classifier (system failure / slow / confused) with reach and an example replay, as a default scanner | Datadog [rum.md] |
| Agent fleet | **Scouts**: scheduled agents with memory, dry-run, and write grants off by default. **Signals → reports → inbox → MR**, so one root cause doesn't file five MRs. A versioned skills store. Maps onto daimyo schedules, workflows and approvals. | PostHog [posthog.md] |
| Agent inputs | Computed attributes, updated as events arrive, for agents to read instead of re-deriving dossiers; Drain3 log-pattern mining over console/network | Snowplow Signals, PostHog logs [oss-cdp.md, posthog.md] |
| Handoff | A debug package (failed request, component tree, sample session) plus "open in a local coding agent." Unattended MRs stay behind approval. | LogRocket [replay.md] |
| Repeatability | A semantic layer where agents propose metrics and joins and a person confirms; editing a definition demotes it | PostHog [posthog.md] |

## Platform additions

| Item | Source |
|---|---|
| OCSF audit feed with before/after diffs and MCP-originated actions flagged | PostHog [posthog.md] |
| Usage spike detection plus hard ingest caps per tenant | PostHog [posthog.md] |
| IaC ownership rule: the provider manages only resources tagged as its own and never deletes UI-created ones without an explicit prune | PostHog definitions [posthog.md] |
| Environments: keep org → project (app × env) flat, or nest environments the way PostHog does for per-environment flags. Decide deliberately. | PostHog [posthog.md] |
| Erasure API: per-person delete of events plus replays, with status tracking (events off-peak, replays via crypto-shredding) | PostHog [posthog.md] |

## Out of scope (confirmed as shipping products elsewhere)

Feature flags, experiments, surveys, in-app guides, warehouse import and reverse ETL, CDP destinations, revenue and marketing analytics, logs/metrics/LLM observability, messaging, and mobile/server SDKs. They remain non-goals. PostHog is removing product tours (changelog 2026-08-27). If revenue ever comes into scope, Umami's whole feature is total, AOV, ARPU, orders and unique customers [oss-cdp.md].

## Corrections to the earlier matrix

From [rum.md § Corrections](rum.md):
- CloudWatch RUM now has iOS/Android app monitors.
- New Relic does capture console logs (Browser logs).
- Datadog Product Analytics action labels apply retroactively to captured clicks.
