# Product analytics / session intelligence landscape

> The design built on this research is [`../spec.md`](../spec.md); decisions and their rationale are in [`../decisions.md`](../decisions.md).

Researched 2026-10-19 from primary sources only (vendor docs, pricing pages, official repos and source). This file is the synthesis. Every cell below traces to a cited source in the per-category reports:

| Report | Covers |
|---|---|
| [landscape/suites.md](landscape/suites.md) | PostHog, Amplitude, Mixpanel, Heap, Pendo |
| [landscape/replay.md](landscape/replay.md) | FullStory, LogRocket, Microsoft Clarity, Hotjar, Contentsquare, Quantum Metric |
| [landscape/rum.md](landscape/rum.md) | Datadog RUM, Sentry, Grafana Faro, CloudWatch RUM, New Relic Browser |
| [landscape/oss.md](landscape/oss.md) | OpenReplay, Highlight.io, Matomo, OpenPanel, Countly, Umami |
| [landscape/collection.md](landscape/collection.md) | Snowplow, RudderStack, Segment, Jitsu |
| [sdk-internals.md](sdk-internals.md) | How posthog-js, rrweb, OpenReplay, Highlight, Faro, Sentry, and web-vitals implement capture, from source |
| [gaps/README.md](gaps/README.md) | Follow-up gap sweep of every product's full catalog vs the Turmeric plan: tiered gap list, PostHog comparison, corrections to this matrix |

Each category report has the full 44-row matrix with footnotes. Cells there marked `?` were not verifiable from a primary source and are `?` here too.

## Market status changes (2025–2026)

- **Hotjar** no longer takes new accounts. "Hotjar is now Contentsquare"; its free tier is Contentsquare Free (replay.md).
- **Heap** is part of Contentsquare Product Analytics (suites.md).
- **Highlight.io** was acquired by LaunchDarkly on 2025-04-23. Its hobby self-host is explicitly not production-scale (oss.md).
- **CloudWatch RUM** session replay went GA in `aws-rum-web` 3.0 (2026-05-01) (rum.md).
- **Grafana Faro** session replay is public preview, with a Cloud-only player (rum.md).
- **PostHog** self-host is MIT "hobby", single machine, and drops paid features (suites.md).

## Condensed matrix

Legend: `Y` = on by default or with a plain snippet. `P` = partial, opt-in config, or narrower than the name implies. `$` = paid tier or add-on only. `β` = beta or preview. `N` = no. `?` = unverified.

| Tool | Autocapture | Retroactive events | Frustration signals | DOM replay | Canvas | Network bodies | Console | Errors + maps | Web vitals | Long tasks / LoAF | App state | Backend trace join | Identity merge | Funnels / retention / paths | SQL | AI session analysis | Self-host | Snippet-only full value |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| PostHog | Y | Y (allowlisted elements) | P | Y | P | P | P | P | Y | P | ? | P | Y | Y | Y | Y | P | N |
| Amplitude | Y | Y | Y | Y | ? | P | Y | P | ? | ? | ? | ? | Y | Y | $ | Y | N | N |
| Mixpanel | Y | P | Y | Y | ? | P | Y | ? | ? | ? | ? | ? | Y | Y | P | β | N | N |
| Heap | Y | Y (reference model) | $ | $ | ? | ? | ? | P | ? | ? | ? | ? | P | Y | $ | $ | N | P |
| FullStory | Y | Y | Y (widest set) | Y | P | P | Y | P | Y | ? | ? | ? | Y | Y | $ | $ | N | P |
| LogRocket | Y | P | Y | Y | ? | Y (default) | Y | P | Y | Y | P (middleware) | P | P | Y | P | $ | $ | P |
| Clarity | Y | P | P | Y | N | N | P | P | Y | ? | N | N | P | P | N | Y (free) | N | Y |
| Contentsquare | Y | $ | Y (trained score) | Y | N | $ | $ | P | Y | $ | N | P | $ | Y | P | $ | N | P |
| Datadog RUM | P | P (retroactive click labels) | Y | Y | β | P | P | Y | Y | Y | N | Y | P | $ | P | Y | N | N |
| Sentry | P | N | P | Y | P | P | Y | Y | Y | P | N | Y | P | N | N | Y | Y (FSL) | N |
| Grafana Faro | P | N | Y | β | N | N | Y | P | Y | P | N | Y (OTel) | P | N | N¹ | N | P | N |
| OpenReplay | Y | P | Y | Y | P | P | Y | Y | P | P | P (plugin) | P | P | P | ? | N | Y (AGPL) | P |
| Highlight.io | P | N | P | Y | Y | P | Y | Y | Y | ? | N | Y (OTLP) | P | N | P | N | P | P |
| Snowplow | P (plugins) | N | N | N | N | N | N | P | Y | N | N | N | P (dbt backdate) | N | P (your warehouse) | N | P | N |

¹ Faro itself has no SQL. In a Faro → OTel collector → ClickHouse pipeline, everything is SQL.

What the matrix shows:

- **No product scores `Y` on every capture column.** Each one is deep in one area and needs configuration in the rest.
- **Snippet-only full value:** only Clarity, and Clarity is shallow (no network bodies, no canvas, no retention, no paths, 30-day playback).
- **Retroactive definition over raw interactions:** only Heap and FullStory do it fully. PostHog Actions do the same thing, but only over its interactive-element allowlist.
- **Application state capture** is never zero-touch. LogRocket and OpenReplay require middleware. Nobody documents automatic capture.
- **Real W3C `traceparent` injection** in the browser: Datadog, Sentry (`sentry-trace` + `baggage`), Faro, New Relic, and Highlight (OTLP). No product-analytics suite emits a backend-joinable trace by default.
- **Network bodies on by default:** only LogRocket. Everyone else requires an allowlist or a flag.

## Best-of-the-best composite

The leader per capability today, and the mechanism worth copying. "Turmeric target" is the design proposal implied by that leader.

| Capability | Best today | Mechanism | Turmeric target |
|---|---|---|---|
| Capture scope | Heap, FullStory | Record every interaction from install; definitions are labels applied later (suites.md, replay.md) | Capture every click, change, submit, and clipboard event on any element, not only an interactive allowlist. Store the full element chain. |
| Retroactive events | Heap | "Every event is completely retroactive since Heap has been recording everything from day one" (suites.md) | Virtual events are saved predicates over the raw `events` table. They're cheap in ClickHouse and need no backfill job. |
| Autocapture mechanics | posthog-js | One capture-phase document listener; element chain with `nth-child` and `attr__*`; direct text only (no `textContent`); fail-closed card/SSN/password filter (sdk-internals.md §1) | Copy the pattern. The browser package is Apache-2.0 AND MIT. |
| Element naming | Datadog | Name from `data-dd-action-name`, else label / placeholder / aria-label / inner text, plus a build plugin that deobfuscates minified names (rum.md) | Same precedence chain, so events and heatmaps read "Click on Checkout", not a selector dump. |
| Frustration set | FullStory, OpenReplay, Sentry, Contentsquare | Rage, dead, error, and thrashed cursor (FullStory); mouse thrash and excessive scroll (OpenReplay); slow click at 3 s (Sentry); trained decision-tree score (Contentsquare) (replay.md, oss.md, sdk-internals.md §2) | Emit all of them as derived events, plus a per-session score. |
| Dead-click heuristic | posthog-js, OpenReplay worker | No mutation in 2500 ms, no scroll or selection in 100 ms, visibility/focus as suppress-only signals, backstop at 1.1×. The OpenReplay port runs off the main thread (sdk-internals.md §2) | Detect in a worker over the replay stream. |
| Error click | Datadog, Faro, FullStory | Click immediately followed by a JS error (rum.md; Faro `frustration/instrumentation.ts`) | Join click → exception inside a window. Can run client- or server-side. |
| DOM replay | rrweb (MIT) | Checkouts plus incremental mutations, `attachShadow` patch, cross-origin iframe postMessage, canvas at fixed fps, inlined stylesheets (sdk-internals.md §3) | Use rrweb as a dependency. |
| Replay loading | posthog-js | Lazy-load the recorder after remote config, and flag the session when the script is ad-blocked (sdk-internals.md §3, §10) | Same. |
| Replay encoding | OpenReplay | Worker-side encode + `CompressionStream` gzip, one batch in flight at a time so order holds (sdk-internals.md §3, §8) | Same. |
| Network capture | LogRocket (depth), Sentry (limits) | Headers and bodies by default (LogRocket); 150 KB body slice, allowlist (Sentry); SDK's own traffic excluded via `WeakMap` (posthog-js) (replay.md, sdk-internals.md §4) | Bodies on by default for same-origin APIs, with a size cap and a denylist for auth headers, cookies, and sensitive hosts. |
| Trace join | Datadog, Faro | W3C `traceparent` only to allowlisted origins; paused when the session is unsampled (rum.md, sdk-internals.md §4) | Inject `traceparent` on same-origin requests by default. Backend spans land in the same ClickHouse, so a replay links to backend traces with one join. |
| Performance | web-vitals attribution build, consumed by Faro | INP split into input delay / processing / presentation plus the longest LoAF script; LCP sub-parts; CLS shift target (sdk-internals.md §6) | Use the web-vitals attribution build and Faro's field mapping. |
| Long frames | OpenReplay | `long-animation-frame` observer with script invokers; Highlight's RAF-delta jank fallback (sdk-internals.md §6) | Same, with the fallback. |
| Console + errors | Faro, Sentry | Patch the console once and fan out; call the original; cap args at 2–5 KB; parse client-side, symbolicate server-side (sdk-internals.md §5) | Same. |
| Identity | PostHog, Segment Unify, Snowplow | `identify` keeps the anonymous id as `$device_id` (PostHog); real-time cross-device graph (Unify, paid); warehouse backdating of pre-login sessions (Snowplow dbt) (suites.md, collection.md) | Read-time mapping table, plus guards against mega-merges. |
| Delivery | posthog-js, Faro | fflate gzip, blob-wrapped beacon, stays under 80% of the 64 KiB keepalive quota, halves and retries above 16 KiB; bounded retry queue counting in-flight retries (sdk-internals.md §8) | Same. |
| AI session analysis | PostHog Replay Vision | Prompt "scanners" (monitor, classifier, scorer, summarizer) over recordings that emit queryable events (suites.md) | Same pattern, on a self-hosted LLM. |
| Automatic quantification | Quantum Metric Felix, LogRocket Galileo | Watch KPIs and explain why they moved, with affected users and revenue; rank issues by user impact (replay.md) | Run scheduled anomaly detection over derived events and link to sample replays. |
| Default privacy | Sentry replay | `maskAllText` and `maskAllInputs` default true; title/placeholder dropped (sdk-internals.md §9) | An open decision; see below. |

## Least developer involvement: what still requires the developer, and how to remove it

These are the steps the leaders still require after the snippet is installed (from each report's "Developer effort" section), and how Turmeric could remove each one.

| Remaining dev step | Who still requires it | Turmeric approach | Status |
|---|---|---|---|
| Widen the autocapture allowlist | PostHog (only `a`, `button`, `form`, `input`, `select`, `textarea`, `label`) | Capture all elements by default | Design choice; proven by Heap and FullStory |
| Define events in code | Everyone except Heap and FullStory | Retroactive virtual events | Proven by Heap and FullStory |
| Turn on network bodies | Everyone except LogRocket | On by default with caps and a denylist | Proven by LogRocket |
| Upload source maps | Everyone | Server fetches public `sourceMappingURL` maps (LogRocket documents this option), or a one-line build plugin | Proven by LogRocket |
| Configure trace propagation | Datadog, Sentry, Faro, New Relic, CloudWatch | `traceparent` on by default for same-origin requests. Cross-origin APIs still need CORS `Access-Control-Allow-Headers: traceparent`. | CORS step is irreducible |
| Call `identify()` | Everyone | Derive identity from backend spans that carry a user attribute (e.g. OTel `enduser.id`), joined via the session's `traceparent`. Fall back to `identify()`. | `[INFERENCE]` Not implemented by any surveyed product. Feasible only where backends tag spans with a user. |
| Install state middleware | LogRocket, OpenReplay | No surveyed product does this zero-touch. A candidate is hooking framework devtools globals. | `[INFERENCE]` Unverified; needs a spike |
| Name controls | Datadog (`data-dd-action-name` fallback), Faro (attribute required) | Datadog's label / aria-label / inner-text precedence | Proven by Datadog |
| Write AI prompts | PostHog Replay Vision | Ship default scanners: breakage, frustration, summary | Proven by PostHog (wizard seeds these) |

## Reusable code (license-checked in sdk-internals.md)

| Component | License | Use as |
|---|---|---|
| rrweb | MIT | Dependency (replay engine) |
| web-vitals (attribution build) | Apache-2.0 | Dependency |
| Grafana Faro web SDK + web-tracing | Apache-2.0 | Dependency or reference (OTel tracing, transport, retry queue) |
| OpenReplay tracker | MIT (rest of monorepo AGPL) | Reference (worker detectors, LoAF, compression) |
| Sentry replay-internal | MIT | Reference (masking defaults, slow click, body caps) |
| posthog-js browser | Apache-2.0 AND MIT | Spec / reference (autocapture, identity, beacon delivery) |
| Highlight client | Apache-2.0 | Reference (jank fallback, worker upload) |

## Open decisions for Turmeric

1. **Default text masking.** Sentry masks all text; PostHog and Amplitude mask inputs but keep text. Self-hosting removes the vendor-liability reason to mask, but it doesn't remove the end user's privacy interest.
2. **Default network bodies.** LogRocket captures them by default; everyone else is opt-in. The same tradeoff as item 1.
3. **Capture scope vs. volume.** "Every interaction on every element" is Heap's model. It costs storage, which is the tradeoff that retroactive definition buys.
