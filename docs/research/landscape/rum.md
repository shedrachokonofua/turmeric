# RUM / frontend observability landscape

Verified against vendor docs, official pricing, and official SDK source as of 2026-10-19. Cells are `Yes` / `No` / `Partial` / `Paid` / `Beta` / `?` plus a footnote. `?` means the claim was not found in a primary source that was actually read — not a guess.

Columns: **Datadog** (RUM + Session Replay + Product Analytics), **Sentry** (errors, tracing, Session Replay, User Feedback), **Grafana Faro** (Frontend Observability), **CloudWatch RUM**, **New Relic Browser**.

## Products

- **Datadog RUM + Session Replay + Product Analytics** — Datadog, Inc.; commercial SaaS, active 2026 (sites include US1/US3/US5/EU1/AP1/AP2/UK1 and US Gov; Product Analytics and replay AI are not on Gov sites). Proprietary SaaS (browser SDK is open source, Apache-2.0, on GitHub). Deployment: SaaS only (`dep.self_host` = No). Pricing: usage, per RUM session and per Session Replay session, plus a separate Product Analytics product; public unit rates did not render from the pricing page in this environment (`?` exact dollars). https://www.datadoghq.com/product/real-user-monitoring/ and https://docs.datadoghq.com/real_user_monitoring/
- **Sentry** — Functional Software, Inc. dba Sentry; commercial SaaS plus self-hosted. Server repo license is FSL-1.1-Apache-2.0 (competing-use restricted; each release becomes Apache-2.0 two years after publication). SDKs are separate (BSD-3-Clause browser SDK). Deployment: SaaS and self-hosted. Pricing: free Developer plan plus Team / Business / Enterprise; errors, spans, and replays are metered (Team vs Business rates). https://sentry.io/ and https://docs.sentry.io/pricing/
- **Grafana Faro / Frontend Observability** — Grafana Labs; Faro Web SDK is open source (Apache-2.0) and can ship to Grafana Alloy; the productized Frontend Observability app and Session Replay player are Grafana Cloud. Session Replay is public preview in 2026. Deployment: SaaS for the product; SDK + Alloy is self-hostable for telemetry, not for the Cloud replay UI. Pricing: Grafana Cloud Free / Pro ($19/mo + usage) / Enterprise; Frontend Observability is billed per 1,000 sessions (Pro listed at $0.75 / 1k after 50k included) plus logs and traces. https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/ and https://github.com/grafana/faro-web-sdk
- **Amazon CloudWatch RUM** — Amazon Web Services; commercial, active 2026. Session Replay went GA in the `aws-rum-web` 3.0 client (AWS announced web Session Replay on 2026-05-01). Proprietary service; web client is open source (Apache-2.0). Deployment: AWS regional SaaS only. Pricing: $1 per 100,000 RUM events; first-time free trial includes 1 million web RUM events per account. X-Ray traces billed separately. https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM.html
- **New Relic Browser** — New Relic, Inc.; commercial SaaS, active 2026 (docs-website `develop` branch, freshness dates through 2024-12 on replay pages; no shutdown found). Proprietary agent. Deployment: SaaS only. Pricing: part of the New Relic usage model (data ingest + users); Browser Pro / Pro+SPA are agent tiers inside the account, not a separate self-host SKU. Public per-GB rates were not re-read from a resolvable pricing page (`?` exact dollars). https://docs.newrelic.com/docs/browser/browser-monitoring/getting-started/introduction-browser-monitoring/

## Matrix

| Capability | Datadog | Sentry | Grafana Faro | CloudWatch RUM | New Relic Browser |
|---|---|---|---|---|---|
| cap.autocapture_clicks_inputs_forms | Partial: clicks only, opt-in [1] | Partial: click breadcrumbs only [2] | Partial: pointerdown + Enter, opt-in name [3] | Partial: opt-in DOM events [4] | Partial: clicks, keys, scrollend; Pro [5] |
| cap.spa_pageviews | Yes [6] | Yes [7] | Yes [8] | Yes [9] | Yes [10] |
| cap.retroactive_virtual_events | No [11] | No [12] | No [13] | No [14] | No [15] |
| cap.rage_dead_error_clicks | Yes [16] | Partial: rage+dead, replay-only [17] | Yes [18] | No [19] | No [20] |
| cap.scroll_depth | Partial: replay scrollmaps [21] | Partial: scroll in replay only [22] | Partial: scroll as click response [18] | Partial: if scroll event configured [4] | Partial: scrollend action only [5] |
| cap.heatmaps | Yes [21] | No [23] | No [24] | No [25] | No [26] |
| cap.session_replay_dom | Yes [27] | Yes [28] | Beta [29] | Yes [30] | Yes [31] |
| cap.replay_canvas_webgl | Beta [32] | Partial: canvas integration, no PII scrub [33] | No [34] | ? [35] | ? [36] |
| cap.replay_iframes_crossorigin | Partial: separate session, not embedded [37] | ? [38] | Partial: opt-in, child must load rrweb [39] | Partial: off by default [40] | ? [41] |
| cap.network_capture_headers_bodies | Partial: headers + GraphQL payload only [42] | Partial: bodies/headers opt-in allowlist [43] | No [44] | Partial: method, URL, status; no body [45] | Partial: AJAX timing, no bodies [46] |
| cap.console_logs | Partial: separate Logs SDK [47] | Yes [48] | Yes [49] | No [50] | ? [51] |
| cap.js_errors_sourcemaps | Yes [52] | Yes [53] | Partial: errors yes, sourcemaps ? [54] | Yes [55] | Yes [56] |
| cap.web_vitals_perf | Yes [57] | Yes [58] | Yes [59] | Yes [60] | Yes [61] |
| cap.long_tasks_resources | Yes [62] | Partial: INP + resources, not long tasks [63] | Partial: performance instrumentation [64] | Partial: resource timing, cap 10 [65] | Yes [66] |
| cap.state_capture_redux | No [67] | No [68] | No [69] | No [70] | No [71] |
| cap.mobile_sdks | Yes [72] | Yes [73] | No [74] | No [75] | No [76] |
| cap.mobile_replay | Yes [77] | Yes [78] | No [74] | No [30] | No [31] |
| cap.server_sdks | Partial: APM tracers + PA ingest API [79] | Yes [80] | No [81] | No [82] | Partial: APM agents, not browser [83] |
| cap.backend_trace_correlation | Yes [84] | Yes [85] | Yes [86] | Partial: X-Ray header, off by default [87] | Yes [88] |
| id.anon_to_identified_merge | Partial: needs setUser; device-only [89] | Partial: setUser on events, no auto-merge [90] | Partial: setUser meta, no merge [91] | Partial: cookie user id, not login merge [92] | Partial: setUserId attribute only [93] |
| id.cross_device | No [89] | No [90] | No [91] | No [92] | No [93] |
| id.groups_accounts | Yes [94] | No [95] | No [96] | No [97] | No [98] |
| an.trends | Partial: RUM analytics + PA explorer [99] | Partial: dashboards, not product trends [100] | Partial: Grafana dashboards [101] | Partial: RUM dashboard only [102] | Partial: NRQL + summary [103] |
| an.funnels | Paid [104] | No [105] | No [106] | No [107] | Partial: user journeys, not funnels [108] |
| an.retention | Paid [109] | No [110] | No [106] | No [107] | No [111] |
| an.paths_journeys | Paid [112] | No [105] | No [106] | No [107] | Partial: session traces, 10 min [113] |
| an.cohorts | Paid [114] | No [110] | No [106] | No [107] | No [111] |
| an.correlation_drivers | Partial: funnel conversion drivers [115] | Partial: error profiles, not behavior [116] | No [106] | No [107] | Partial: browser error profiles [117] |
| an.sql_access | Partial: DDSQL via Bits, not PA SQL [118] | No [119] | Partial: LogQL/TraceQL, not SQL [120] | Partial: Logs Insights if stored [121] | Yes [122] |
| an.ai_session_summaries | Yes [123] | Yes [124] | No [125] | No [126] | ? [127] |
| an.ai_nl_query | Partial: Bits Chat across Datadog [118] | Partial: Seer + feedback summaries [128] | Partial: Grafana Assistant, not Faro-specific [129] | No [130] | ? [127] |
| an.frustration_scoring | Partial: counts, not a score [16] | Partial: rage-click issues, no score [17] | Partial: per-signal events, no score [18] | No [19] | No [20] |
| an.anomaly_auto_insights | Partial: RUM monitors, not auto-insights [131] | Partial: spike protection + alerts [132] | Partial: Grafana alerting [133] | Partial: CloudWatch alarms [134] | Partial: NR alerts, not auto product insights [135] |
| ops.feature_flags | Yes [136] | Partial: evaluation breadcrumbs only [137] | No [138] | No [139] | No [140] |
| ops.experiments | Yes [141] | No [142] | No [138] | No [139] | No [140] |
| ops.surveys | No [143] | Partial: feedback widget, not surveys [144] | No [145] | No [146] | No [147] |
| ops.warehouse_import_export | Partial: experiments warehouse + CSV segments [148] | No [149] | No [150] | Partial: events land in CW Logs [121] | Partial: NRDB is the warehouse [151] |
| ops.cdp_destinations | No [152] | Partial: alert issue-tracker actions [153] | No [154] | Partial: RUM metric definitions to CW [155] | No [156] |
| priv.default_masking | Yes [157] | Yes [158] | Yes [159] | Yes [160] | Yes [161] |
| priv.consent_modes | Partial: mobile consent + sampling [162] | Partial: manual replay start/stop [163] | Partial: pause API, no consent banner [164] | Partial: sample rate + cookies, no consent API [165] | Partial: autoStart false + recordReplay [166] |
| priv.data_residency | Yes [167] | Yes [168] | Yes [169] | Yes [170] | Yes [171] |
| dep.self_host | No [172] | Yes [173] | Partial: SDK+Alloy only, UI is Cloud [174] | No [175] | No [176] |
| dep.storage_backend | Proprietary SaaS [177] | SaaS or self-hosted Postgres/ClickHouse/Kafka [178] | Loki + Tempo via Alloy or Cloud [179] | CloudWatch RUM + optional Logs [180] | NRDB [181] |
| eff.snippet_only_full_value | No [182] | No [183] | No [184] | No [185] | No [186] |

## Sources

[1]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/tracking_user_actions/ — `trackUserInteractions: true` autocaptures clicks only. Name from `data-dd-action-name`, else label / placeholder / aria-label / inner text. Inputs and form submits are not separate autocapture types. Custom actions via `addAction`.

[2]: https://docs.sentry.io/platforms/javascript/configuration/integrations/breadcrumbs/ (raw: `getsentry/sentry-docs` `docs/platforms/javascript/common/configuration/integrations/breadcrumbs.mdx`) — default breadcrumbs wrap `dom` (click and keypress), `fetch`, `history`, `xhr`. Not a named action stream. `interactionsIntegration` (SDK 11+) is experimental click spans, not product autocapture.

[3]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/src/instrumentations/userActions/instrumentation.ts and `getWebInstrumentations.ts` — `UserActionInstrumentation` is on by default; listens to `pointerdown` and keydown of Space/Enter. Element name only if the developer sets the user-action data attribute (frustration reporter says ids/classes are not used because they can hold user data).

[4]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — `interaction` telemetry "will not record data" until `events` lists DOM event + CSS selector pairs. AWS data schema: event type, element, element id, CSS locator. https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-datacollected.html

[5]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/user-actions/ (raw: `newrelic/docs-website` `.../user-actions.mdx`, validated 2024-04-23) — Pro / Pro+SPA agent ≥ 1.268.0 harvests auxclick, blur, click, copy, focus, keydown, paste, scrollend into `UserAction`. Lite agent: unavailable. Same-target bursts are aggregated.

[6]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/data_collected/ — a view event per page visit; `view.url_path_group` groups `/dashboard/123`. History API route changes are the SPA view model used by Product Analytics funnels.

[7]: https://docs.sentry.io/platforms/javascript/tracing/distributed-tracing/ — browser SDK starts a `pageload` span on load and a `navigation` span on SPA navigations (`browserTracingIntegration`).

[8]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — `view` instrumentation "sends view changed event"; included by `getWebInstrumentations()`.

[9]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — `disableAutoPageView` defaults false; records initial load and route changes. `pageIdFormat` is `PATH`, `HASH`, or `PATH_AND_HASH`. `routeChangeComplete` 100ms / `routeChangeTimeout` 10s.

[10]: https://docs.newrelic.com/docs/browser/single-page-app-monitoring/use-spa-data/spa-data-collection/ — Pro+SPA agent treats initial `window.onload` and route changes (`popstate`, `pushState`, `replaceState`) as `BrowserInteraction` when URL and DOM both change.

[11]: https://docs.datadoghq.com/product_analytics/ and https://docs.datadoghq.com/product_analytics/charts/funnel_analysis/ — funnels, pathways, and retention are defined on actions/views/server events that were collected. No doc describes defining an event later and backfilling past sessions (PostHog-style actions).

[12]: https://docs.sentry.io/product/session-replay/web/ — replay and tracing record what the SDK captured. No virtual-event / retroactive-definition feature in product or pricing docs.

[13]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — events are pushed live (`pushLog`, `pushError`, instrumentations). No retroactive event definition.

[14]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-datacollected.html — fixed event schemas (page view, JS error, DOM, navigation, resource, web vitals, HTTP, X-Ray). Custom events are explicit `recordEvent` calls, not retroactive.

[15]: https://docs.newrelic.com/docs/data-apis/understand-data/event-data/events-reported-browser-monitoring/ — fixed event types (`PageView`, `PageAction`, `BrowserInteraction`, `AjaxRequest`, `JavaScriptError`, `UserAction`, `Span`). `PageAction` is an explicit API, not a retroactive definition.

[16]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/frustration_signals/ — rage click = more than 3 clicks in a 1-second sliding window; dead click = click on a static element with no page action; error click = click immediately before a JS error. SDK ≥ 4.14.0. From v5, `trackUserInteractions: true` is enough (`trackFrustrations` was required before v5). Mouse only, not keyboard. Mobile support is "partial" per the platform matrix.

[17]: https://docs.sentry.io/product/issues/issue-details/replay-issues/rage-clicks/ — dead click = click on `button`/`input`/`a` with no DOM update or scroll within 7 seconds; 3+ such clicks in that window become a rage click. Requires Session Replay and JS SDK ≥ 7.60.1. Rage-click issues can be toggled off per project. No separate "error click" type.

[18]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/src/instrumentations/frustration/instrumentation.ts — `FrustrationInstrumentation` is in the default web set. Reports only `faro.frustration.rage_click`, `dead_click`, and `error_click` (ordinary clicks are not reported). A click "got a response" if a DOM mutation, HTTP request, or performance entry lands within `RESPONSE_WINDOW_MS` = 100ms, or input/scroll happens. Error click marks the latest burst click on `error` / `unhandledrejection`. README: "sends an event for each rage click, dead click and error click."

[19]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md and https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-datacollected.html — interaction telemetry records configured DOM events only. No rage, dead, or error click.

[20]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/user-actions/ and https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — feature list has no rage/dead/error click or frustration score. Replay marketing text mentions "buttons that don't function" as a use case, not a detector.

[21]: https://docs.datadoghq.com/session_replay/heatmaps/ — three heatmaps on Browser Session Replay: click maps (SDK ≥ 4.40.0), top elements, scroll maps (SDK ≥ 4.50.0). Scroll map shows average fold and depth distribution. Requires Session Replay + `trackUserInteractions`. RUM click overlay retained 30 days; Product Analytics click data 15 months. Not a numeric scroll-depth event independent of replay.

[22]: https://docs.sentry.io/product/session-replay/web/ — replay captures "clicks, navigations, scrolls, and input." Scroll is a recording signal, not an aggregate scroll-depth metric. Dead-click detection treats a page scroll within 7s as "not dead" ([17]).

[23]: https://docs.sentry.io/product/session-replay/web/ and https://docs.sentry.io/product/session-replay/replay-details/ — replay player, DOM inspect, timeline, console, network, errors, trace, memory. No click/scroll heatmap.

[24]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/how-it-works/ — captures DOM snapshot, mutations, pointer, clicks, scrolls. No heatmap product.

[25]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-session-replay.html — replay list and player only. No heatmap.

[26]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — listed features include session replay, page views, AJAX, JS errors, session traces, geography. No heatmaps.

[27]: https://docs.datadoghq.com/session_replay/ — browser recorder snapshots DOM + CSS via rrweb (open-source browser SDK). Expected bandwidth < 100 kB/min. Default retention 30 days; extended retention to 15 months on individual replays. Also mobile wireframe replay.

[28]: https://docs.sentry.io/product/session-replay/web/ — rrweb DOM snapshots, not video. Max replay duration 60 minutes; ends after 15 minutes without click or navigation. Paid retention 90 days, free 30 days. Sampling via `replaysSessionSampleRate` and `replaysOnErrorSampleRate`.

[29]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/quickstart/ — public preview, Faro Web SDK ≥ 2.8.2, extra package `@grafana/faro-instrumentation-replay`. DOM snapshot + mutations. Recording can take up to 5 minutes to appear. Not real-time.

[30]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-session-replay.html and https://github.com/aws-observability/aws-rum-web/blob/main/docs/plugins/RRWebPlugin.md — `RRWebPlugin` is GA in `aws-rum-web` 3.0 and on by default via the `replay` telemetry. rrweb DOM events `com.amazon.rum.rrweb_event`. Web only. AWS what's-new 2026-05-01: https://aws.amazon.com/about-aws/whats-new/2026/05/amazon-cloudwatch-rum-session/

[31]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/session-replay/get-started/ — DOM snapshot plus inlined CSS; up to 4 hours of session and 30 minutes of inactivity. Default retention 8 days in Browser events; longer via Data Plus or retention edit. Web only.

[32]: https://docs.datadoghq.com/session_replay/setup_and_configuration/ — canvas recording is Preview. Off by default. SDK ≥ 7.15.0, `enableExperimentalFeatures: ['session_replay_record_canvas']` and `sessionReplayCanvasRecording.enable`. Supports 2D, WebGL, and WebGL2. Quality `low`/`medium`/`high`. OffscreenCanvas and mobile webviews are not recorded (troubleshooting doc).

[33]: https://docs.sentry.io/platforms/javascript/configuration/integrations/replaycanvas/ — `Sentry.replayCanvasIntegration()` captures HTML canvas elements. "There is currently no PII scrubbing in canvas recordings." SDK ≥ 7.98.0 per troubleshooting docs. WebGL specifically not stated.

[34]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/quickstart/ — "Session Replay doesn't support Canvas or WebGL." Same in `experimental/instrumentation-replay/README.md`: canvas elements can appear in the DOM but drawing content is not replayed.

[35]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/plugins/RRWebPlugin.md — documents rrweb `recordOptions` (`slimDOMOptions`, `inlineStylesheet`, `inlineImages`, `collectFonts`, `recordCrossOriginIframes`) but does not mention canvas or WebGL. Not asserted.

[36]: New Relic replay docs read (`get-started`, privacy, advanced features) describe DOM + CSS capture and do not mention canvas or WebGL. Not asserted.

[37]: https://docs.datadoghq.com/session_replay/troubleshooting/ — `iframe`, `video`, and `audio` are not rendered inside the parent replay. Instrument the iframe separately; `trackSessionAcrossSubdomains: true` keeps subdomain iframes in the same session as separate pages. "Embedding iframe replays directly into their parent windows is not supported."

[38]: Sentry replay configuration and privacy pages read do not state cross-origin iframe capture behavior. Not asserted.

[39]: https://github.com/grafana/faro-web-sdk/blob/main/experimental/instrumentation-replay/README.md — `recordCrossOriginIframes` defaults `false`. "rrweb must be injected in each child iframe for this to work."

[40]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/plugins/RRWebPlugin.md — production default `recordCrossOriginIframes: false`. The plugin does not document a supported on-switch beyond forwarding `recordOptions`, and privacy fields cannot be overridden. Treat as off-by-default partial, not a productized cross-origin story.

[41]: New Relic replay privacy doc covers cross-origin CSS fetching, not cross-origin iframe DOM recording. Not asserted.

[42]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/monitoring_resource_performance/ and data-collected — every XHR/fetch plus static resources get timings, URL, method, status. `trackResourceHeaders` adds request headers (fetch only) and response headers (fetch and XHR). No general request/response body. GraphQL: `allowedGraphQlUrls` can set `trackPayload: true` (query capped at 32 KB) and `trackResponseErrors`.

[43]: https://docs.sentry.io/platforms/javascript/session-replay/configuration/ (`session-replay/configuration.mdx`) — default capture is URL, body size, method, status for all fetch/XHR. Bodies and extra headers require SDK ≥ 7.50.0 and `networkDetailAllowUrls`. `networkCaptureBodies` defaults `true` but only applies to the allowlist. `networkRequestHeaders` / `networkResponseHeaders` default `[]`.

[44]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/how-it-works/ — "network requests, console logs, and errors are captured by the rest of the Faro Web SDK" and correlated by session id, but the SDK README instruments console, errors, web-vitals, session, view, frustration — not HTTP header or body capture. Tracing package records fetch/XHR spans (timings), not bodies.

[45]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-datacollected.html — HTTP events have method, URL, status, status text, or error. Resource events have URL, initiator, duration, transfer size. No header or body fields. HTTP telemetry defaults to failed requests only (`recordAllRequests: false`).

[46]: https://docs.newrelic.com/docs/data-apis/understand-data/event-data/events-reported-browser-monitoring/ — `AjaxRequest` events for each Ajax call, with geographic/browser attributes and, during a SPA interaction, interaction attributes. Distributed tracing adds headers, not bodies. No body-capture option in the pages read.

[47]: https://docs.datadoghq.com/logs/log_collection/javascript/ and https://docs.datadoghq.com/session_replay/dev_tools/ — console forwarding is the separate Browser Logs SDK (`@datadog/browser-logs` / `datadog-logs.js`), which "can be used without the RUM SDK." Replay Dev Tools Console tab shows logs collected from the browser plus RUM errors. Not on by default with the RUM snippet alone.

[48]: https://docs.sentry.io/platforms/javascript/configuration/integrations/captureconsole/ — `captureConsoleIntegration` captures console API calls (default levels `log`, `info`, `warn`, `error`, `debug`, `assert`). `consoleIntegration` breadcrumbs are on by default. Replay details page has a Console tab of `console.log` and browser messages.

[49]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — console instrumentation captures `warn`, `info`, `error` by default. `getWebInstrumentations({ captureConsole })` includes `ConsoleInstrumentation` unless `captureConsole: false`.

[50]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — telemetries are errors, http, interaction, performance, replay. `debug: true` prints client logs locally; it does not ship console logs. No console event in the data-collected schema.

[51]: New Relic browser feature and event pages read (`browser-features`, `events-reported-browser-monitoring`, session replay get-started) do not list console-log capture. Session traces mention load and interaction events. Not asserted. (A browser-logs product exists in the New Relic platform but was not verified against these browser-agent docs.)

[52]: https://docs.datadoghq.com/real_user_monitoring/guide/upload-javascript-source-maps/ and https://docs.datadoghq.com/real_user_monitoring/ — "Error tracking and source mapping" is yes for browser. RUM collects every frontend error (`error.source`, `type`, `message`, `stack`). Source maps up to 500 MB per file. Upload is a build-plugin / CI step, not snippet-only.

[53]: https://docs.sentry.io/product/sentry-basics/getting-started-tutorial/enable-readable-stack-traces/ — upload source maps (Sentry Vite plugin or wizard for webpack/Rollup/esbuild/Next.js). Debug IDs match minified files to original source. Upload needs an auth token.

[54]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — `errors` instrumentation captures unhandled exceptions and the stack is sent as a log/error signal. No Faro doc or README section read describes source-map upload or symbolication. Marked partial for that reason.

[55]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-JavaScriptStackTraceSourceMaps.html — upload source maps to S3 (same region, ≤ 50 MB each, Source Map V3). Set `releaseId` (client ≥ 1.21.0) and enable the app monitor's SourceMap status. Unminified stack lands in `event_details.unminifiedStack`. JS error telemetry otherwise stores type, message, and stack truncated to 150 characters (configurable `stackTraceLength`, default 1000 in the client).

[56]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/upload-source-maps-un-minify-js-errors/ — official page exists for uploading source maps to un-minify JS errors (also an API variant). JS errors are a `JavaScriptError` event. Page body was not fully retrieved (docs.newrelic.com DNS failed after discovery); the title and docs-website path are first-party. Detail of the upload mechanism beyond "upload source maps" was not re-read.

[57]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/data_collected/ — view events include LCP (+ target selector and load/render sub-parts), FID, INP (+ input/processing/presentation sub-parts), CLS (+ target selector), FCP, TTFB, DOM interactive/content loaded/complete, load event.

[58]: https://docs.sentry.io/platforms/javascript/configuration/integrations/webvitals/ — `webVitalsIntegration` captures LCP, CLS, and INP (SDK ≥ 10.57.0). `browserTracingIntegration` adds it automatically. `softNavigations` (default true) collects vitals per soft navigation when the browser supports the API. Replay Activity tab shows web vitals and a performance score.

[59]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — "web-vitals — captures performance metrics reported by web vitals API." `WebVitalsInstrumentation` is in `getWebInstrumentations()`.

[60]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-datacollected.html — performance telemetry emits LCP, FID, and CLS events ("for more information, see Web Vitals") plus navigation timing and resource timing. Client config also has `reportAllINP` / `reportAllLCP` / `reportAllCLS`. FID is the legacy metric; INP is present as a client option.

[61]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — "Web vitals" is a listed Pro feature, plus page views and page resources. `PageViewTiming` reports points as they become available (agent ≥ 1149).

[62]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/data_collected/ — Long Task events for main-thread tasks > 50 ms (15-day retention) with `long_task.duration`. Resource events for image, XHR, fetch, CSS, JS, font with DNS/connect/TLS/TTFB/download timings. Both gated by `trackLongTasks` and `trackResources` init flags (shown on in the standard init examples).

[63]: https://docs.sentry.io/platforms/javascript/configuration/integrations/webvitals/ and replay-details — INP is collected; replay Activity lists web vitals. No Sentry doc read describes a long-task (>50 ms) event stream. Resource timing is not a dedicated product surface in the pages read. Interactions integration records click spans and child requests, and is marked experimental.

[64]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/src/config/getWebInstrumentations.ts — `PerformanceInstrumentation` is included unless `enablePerformanceInstrumentation: false`. The frustration instrumentation subscribes to `monitorPerformanceEntries()` as a page-response signal. A distinct long-task event type was not confirmed in the files read, so this stays partial.

[65]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — performance telemetry records "page load timing, web vitals, and resource load timing." `eventLimit` defaults to 10 resources. `recordAllTypes` defaults to document, script, stylesheet, font; images and "other" are sampled only under the cap. No long-task event in the schema.

[66]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — "Page resources: Automatically observe page resource timings" and SPA interactions extend while long-running callbacks continue, up to a 5-second check (SPA data collection). Session traces include a timeline of load and interaction events.

[67]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/data_collected/ — event types are session, view, resource, long task, error, action. No Redux/Vuex/state snapshot. Global context is an explicit `setGlobalContext` API, not store capture.

[68]: Sentry replay captures DOM, console, network, and breadcrumbs. No Redux or state-store integration in the replay, privacy, or configuration pages read.

[69]: Faro metas are browser, OS, page, view, session, user. No state-store instrumentation in the web SDK README or `getWebInstrumentations`.

[70]: CloudWatch RUM event schemas (page, error, DOM, navigation, resource, vitals, HTTP, X-Ray, rrweb) include no application state.

[71]: New Relic browser events are PageView, PageViewTiming, PageAction, BrowserInteraction, AjaxRequest, JavaScriptError, Span, UserAction. No store snapshot.

[72]: https://docs.datadoghq.com/real_user_monitoring/ — platform matrix: Browser, Android, iOS, Flutter, React Native, Roku, Kotlin Multiplatform, Unity. Mobile SDKs track views/actions, errors, crashes, network. Flutter desktop (macOS/Windows/Linux) is not supported.

[73]: https://docs.sentry.io/product/session-replay/ — Sentry has first-party mobile SDKs (the docs tree includes Android, Apple, React Native, Flutter, .NET, Kotlin Multiplatform) and a mobile replay section. Error/crash SDKs are the core product, not only replay.

[74]: https://github.com/grafana/faro-web-sdk — Faro is a browser SDK ("instrument frontend JavaScript applications"). No iOS/Android SDK in the repo layout read. Mobile session replay is not offered.

[75]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM.html — CloudWatch RUM's collected schema and `aws-rum-web` client are browser-only. The Chinese-region overview mentions "web and mobile" in one sentence; the English data-collected page and the web client do not document a mobile SDK. Treated as no mobile SDK.

[76]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — Browser monitoring is the JS agent. New Relic Mobile is a separate product and was not part of this column.

[77]: https://docs.datadoghq.com/session_replay/ — mobile replay for Android, iOS, Kotlin Multiplatform, React Native, Flutter (Preview), .NET MAUI. Wireframe model (text/image/shape rectangles), incremental snapshots. Not available for smart TVs or wearables. Not pixel-perfect.

[78]: https://docs.sentry.io/product/session-replay/mobile/ — docs tree has mobile replay, privacy, and performance-overhead pages (Android replay privacy page also present). Replay details distinguish web vs mobile activity (backgrounding, connectivity, battery).

[79]: https://docs.datadoghq.com/product_analytics/ — server-side product events via the Product Analytics API (billed separately). APM has its own tracing libraries (Python, Go, Java, Ruby, Node, PHP, .NET) used for RUM↔trace linking. Those are APM SDKs, not a product-analytics server SDK.

[80]: https://docs.sentry.io/platforms/ — Sentry documents server SDKs for Python, Node, Ruby, PHP, Java, Go, .NET, and others. Distributed tracing continues `sentry-trace` + `baggage` on the server.

[81]: Faro sends browser telemetry to a collector. It is not a server SDK. Server traces come from OpenTelemetry or Grafana agent instrumentation, outside Faro.

[82]: CloudWatch RUM is a browser web client. Server traces are X-Ray/ADOT, not a RUM server SDK.

[83]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-data-distributed-tracing/ — backend correlation requires a New Relic APM agent (Java ≥ 5.9.0, PHP ≥ 9.4.0, others listed). APM is a separate agent family.

[84]: https://docs.datadoghq.com/real_user_monitoring/correlate_with_other_telemetry/apm/ — browser SDK injects headers only for URLs matching `allowedTracingUrls` (string prefix, RegExp, or function). Default propagators: W3C `tracecontext` (`traceparent`/`tracestate`) and Datadog (`x-datadog-trace-id`, `x-datadog-parent-id`, `x-datadog-origin: rum`, `x-datadog-sampling-priority`). Also `b3` and `b3multi`. `traceSampleRate` and `traceContextInjection` (`all` vs `sampled`) control whether the browser forces the sampling decision. Initial HTML document is not traced. Backend must use a supported Datadog tracer and allow the headers in CORS.

[85]: https://docs.sentry.io/platforms/javascript/tracing/distributed-tracing/ — browser tracing adds `sentry-trace` and `baggage` to outgoing HTTP requests when `browserTracingIntegration` is on. `tracePropagationTargets` (example: `["https://myproject.org", /^\/api\//]`) is the allowlist; those headers must be in the CORS allowlist. Head-based sampling decision propagates downstream. Continues a trace started by server-rendered `<meta>` tags instead of starting a new one.

[86]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/instrument/opentelemetry-js/ — `@grafana/faro-web-tracing` `TracingInstrumentation` sets up OpenTelemetry document-load, fetch, XHR, and user-interaction instrumentations and exports spans through Faro. `propagateTraceHeaderCorsUrls` (string or RegExp) is the allowlist for attaching trace headers on cross-origin requests. Existing OTel setups can use `FaroTraceExporter` + `FaroSessionSpanProcessor`.

[87]: https://docs.aws.amazon.com/xray/latest/devguide/xray-services-RUM.html and client configuration — `enableXRay` defaults false. When true with the `http` telemetry, the client records an X-Ray segment. `addXRayTraceIdHeader` defaults false; set true (or a RegExp list) to attach `X-Amzn-Trace-Id` so server-side X-Ray traces connect. `enableW3CTraceId` adds a W3C trace id only when X-Ray is also on. CORS must allow `X-Amzn-Trace-Id`. CloudWatch RUM does not use X-Ray sampling rules; it uses its own session sample rate.

[88]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-data-distributed-tracing/ — agent ≥ 1173 adds `newrelic`, `traceparent`, and `tracestate` to same-origin AJAX by default. Toggle is in Browser application settings. Cross-origin is off until the origin is listed and the target returns `Access-Control-Allow-Headers: newrelic, traceparent, tracestate`. Only AJAX that occurs during a browser interaction is traced.

[89]: https://docs.datadoghq.com/product_analytics/profiles/identity_resolution/ — anonymous SDK id is linked to the first `setUser({ id })` on that device. Pre-login activity then counts in funnels, unique users, retention, and pathways. "A user who browses anonymously on one device and logs in on another does not have their sessions linked." Multiple logins on one device: anonymous id sticks to the first user. Requires Product Analytics enabled. Not probabilistic.

[90]: https://docs.sentry.io/product/session-replay/replay-details/ — replays carry user details and tags set on the SDK scope (`setUser`). No document describes merging a pre-login anonymous session into the identified user, or stitching two devices.

[91]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md and Faro meta docs — `faro.api.setUser` is the documented user meta API (referenced from Grafana frontend-observability tutorials; the symbol search on GitHub code search did not return the definition file in this environment, so the call signature is `?` beyond "set user meta"). Session id is sampled and persisted; no anonymous-to-identified merge and no cross-device stitching is described.

[92]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — with `allowCookies: true` the client sets `cwr_u` (user) and `cwr_s` (session). `userIdRetentionDays` defaults to 30. `userId` can be injected by the host. Cookie user id is an anonymous browser id, not a login merge. No cross-device.

[93]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/user-actions/ and SPA docs — events carry session IDs. `newrelic.setUserId` / custom attributes are the documented way to attach an application user (attribute dictionary lists `userId` on browser events; the dictionary page itself did not load). No merge of anonymous history and no cross-device identity in the pages read.

[94]: https://docs.datadoghq.com/product_analytics/segmentation/ — segments can be Users or Accounts. Account segments filter on account attributes (ARR, start date, imported attributes) or "at least one user performed the event." Funnels convert by `@account.id`. Retention can use unique accounts. `setAccount` / account id is the SDK-side requirement (profiles doc).

[95]: Sentry has user and organization in the product sense (Sentry orgs), not end-user account/group analytics (`group_id` style). No groups analytics doc in the product tree searched.

[96]: Faro user meta is a single user object. No group/account API in the README or instrumentations list.

[97]: CloudWatch RUM metadata is page, user agent, geo, domain, cookie user id. No account/group.

[98]: New Relic browser has no account/group entity in the event types read. (New Relic has a separate "workloads"/entity model, not product-analytics groups.)

[99]: https://docs.datadoghq.com/real_user_monitoring/ — RUM Explorer analytics (timeseries, top lists, funnels inside RUM) on sessions/views/actions for 30 days. Product Analytics adds a 15-month analytics explorer. This is trend analysis, not a dedicated "insights" feed.

[100]: https://docs.sentry.io/product/session-replay/web/ and pricing — Sentry dashboards and performance charts trend errors, transactions, and web vitals. There is no product-analytics trends module (adoption, stickiness) in the docs read.

[101]: Faro signals land in Grafana (Loki logs, Tempo traces, frontend app dashboards). That is a metrics/logs dashboard, not a product trend suite.

[102]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-view-data.html — prebuilt RUM dashboard (page loads, errors, sessions). Not product trend analysis.

[103]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — summary page, geography, browsers, and NRQL charts. Trends of performance, not product adoption.

[104]: https://docs.datadoghq.com/product_analytics/charts/funnel_analysis/ — funnels over views and actions, conversion by session, user, or account, step filters, OR-combined events, compare by segment. Requires the Product Analytics product, which is enabled per application and billed separately from RUM (pricing page; server-side events billed separately).

[105]: Sentry performance has transactions and spans, and replay shows a single user's path. No funnel or path-analysis product in the docs tree read (insights/explore pages were not present as product-analytics modules).

[106]: Faro + Grafana Cloud Frontend Observability docs read (instrumentation, architecture, session replay) describe signals, sessions, and replays. No funnel, retention, path, or cohort product.

[107]: CloudWatch RUM docs (data collected, dashboard, session replay, custom events) have no funnel, retention, path, or cohort analysis.

[108]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/user-journeys/ — "User Journeys" is a listed Browser feature (page exists; body was not retrieved because docs.newrelic.com did not resolve). It is a journey view, not a configured conversion funnel. Marked partial, not Yes.

[109]: https://docs.datadoghq.com/product_analytics/charts/retention_analysis/ — retention grids by day/week/month on views and actions. Requires `usr.id`. Cohort = users who did the start event; retained = they did the return event. Weighted-average cohorts. Product Analytics only.

[110]: No retention or cohort product in Sentry pricing or product docs read. Replays are not cohorted.

[111]: New Relic browser event model and feature list have no retention or cohort builder.

[112]: https://docs.datadoghq.com/product_analytics/ — Pathways "visualize all user journeys across your application to analyze the critical path." Product Analytics only.

[113]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/session-traces-explore-webpages-life-cycle/ — session traces are a timeline of one page's load and interaction events, up to ten minutes. Not a cross-session path analysis.

[114]: https://docs.datadoghq.com/product_analytics/segmentation/ — segments of users or accounts by event behavior or attributes, reusable as filters on pathways, funnels, retention, and analytics explorer. CSV import of user ids/emails or account ids. Product Analytics only.

[115]: https://docs.datadoghq.com/product_analytics/charts/funnel_analysis/ — clicking a funnel step opens conversion analysis with "conversion drivers," drop-off journeys, and replays. This is the closest thing to automatic correlation. It is not a global "what drives conversion" model across all events.

[116]: Sentry docs describe error grouping and suspect commits, not a behavioral correlation analysis. No correlation module in the pages read.

[117]: https://docs.newrelic.com/docs/browser/new-relic-browser/browser-pro-features/browser-features/ — "Error profiles: Find error causes." That is JS error cohorting, not product-behavior correlation.

[118]: https://docs.datadoghq.com/bits_ai/bits_chat/ — Bits Chat answers natural language and can "write a DDSQL query." DDSQL is Datadog's SQL over observability data, not a product-analytics SQL editor. Product Analytics charts are UI-built, not SQL-authored, in the docs read.

[119]: Sentry search is its own query language (docs linked from user-feedback search). Not SQL access to event data. Discover/explore was not re-verified as SQL.

[120]: Faro telemetry is queried with Grafana's LogQL (Loki) and TraceQL (Tempo), not SQL. Grafana Cloud has a SQL-ish experience in some datasources; not documented for Faro frontend sessions.

[121]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM-JavaScriptStackTraceSourceMaps.html — "Enable RUM event storage in CloudWatch Logs by turning on Data storage." Then CloudWatch Logs Insights can query the events. Not a product SQL warehouse. Metrics can also be emitted via `BatchCreateRumMetricDefinitions`.

[122]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/user-actions/ — user actions and every other browser event are queried with NRQL (`FROM UserAction SELECT *`). NRQL is New Relic's SQL-like language over NRDB.

[123]: https://docs.datadoghq.com/session_replay/ — AI summaries (intent, key actions, friction, outcome, hyperlinked moments) and smart chapters. Generated for sessions with ≥ 4 user actions and duration ≥ 45 seconds. Not available on Gov sites.

[124]: https://docs.sentry.io/product/session-replay/web/ and replay-details — "AI-powered replay summaries" and chapters. Requires the org setting "Show Generative AI Features." Chapters group breadcrumbs, network, and console; red chapters are errors.

[125]: Grafana session-replay docs (quickstart, how-it-works, instrument) do not describe an AI session summary.

[126]: CloudWatch RUM session-replay docs describe a player and timeline only. No AI summary.

[127]: A search snippet for New Relic "advanced session replay" said "You can now leverage New Relic AI to automatically summari…" The page itself did not load (`docs.newrelic.com` DNS failure), so the summary feature is not marked Yes. NL query similarly unverified.

[128]: https://docs.sentry.io/product/user-feedback/ — AI summaries and categories of feedback, plus Seer (AI debugging agent) as a paid add-on (https://docs.sentry.io/pricing/). Neither is a natural-language query over product analytics. Seer is issue-debugging.

[129]: https://grafana.com/pricing/ — Grafana Cloud lists "Adaptive Telemetry, AI Assistant" on Free and Pro. The assistant is platform-wide. No Faro-specific natural-language session query was documented in the frontend-observability pages read.

[130]: CloudWatch RUM docs read include no natural-language query. Amazon Q exists elsewhere in AWS and was not documented against RUM.

[131]: https://docs.datadoghq.com/real_user_monitoring/application_monitoring/browser/frustration_signals/ — RUM monitors alert on counts (including frustration). Error Tracking groups errors. Neither is an automatic "anomaly insight" feed that proposes product issues. Not claimed as auto-insights.

[132]: https://docs.sentry.io/pricing/ — spike protection and quota alerts. Issue alerts fire on new issues, including rage clicks. Not an automatic product-insight generator.

[133]: Grafana alerting can be built on Faro metrics. No automatic frontend insight product in the pages read.

[134]: CloudWatch alarms can target RUM metrics. The RUM dashboard is fixed, not an anomaly-insight feed.

[135]: New Relic alerting applies to NRQL. No automatic product-insight product in the browser feature list.

[136]: https://docs.datadoghq.com/feature_flags/ and https://docs.datadoghq.com/real_user_monitoring/feature_flag_tracking/setup/ — Datadog Feature Flags is a first-party flag product (SDK, targeting key, deterministic assignment). RUM also records evaluations from Amplitude, ConfigCat, DevCycle, Eppo, Flagsmith, GrowthBook, Kameleoon, LaunchDarkly, Split, Statsig, or a custom `addFeatureFlagEvaluation` call (browser SDK ≥ 4.25.0).

[137]: https://docs.sentry.io/platforms/javascript/configuration/integrations/featureflags/ — Sentry records flag evaluations (LaunchDarkly, OpenFeature, Statsig, Unleash integrations exist in the docs tree). It does not host or serve flags.

[138]: Faro SDK has no feature-flag or experimentation instrumentation in `getWebInstrumentations` or the README.

[139]: CloudWatch RUM has no flag or experiment product. Evidently (AWS) is a separate service and is not wired in the RUM docs read.

[140]: New Relic browser feature list has no feature flags or experiments. (New Relic has had experimentation partners historically; not in the current browser feature page.)

[141]: https://docs.datadoghq.com/experiments/ — plan, randomize (Datadog Feature Flags or warehouse exposure SQL), and analyze. Metrics from Product Analytics / RUM, warehouse (Snowflake, BigQuery, Redshift, Databricks), or Agent Observability (preview). Stats: sequential frequentist, fixed-sample, sequential hybrid, Bayesian. Not on Gov sites.

[142]: No experimentation product in Sentry pricing or the product docs searched.

[143]: Datadog product-analytics and RUM docs read have no in-app survey product. Session replay comments are an internal collaboration tool, not an end-user survey.

[144]: https://docs.sentry.io/product/user-feedback/ — User Feedback widget, crash-report modal, and a programmatic API. Collects a description, optional screenshot and email, and (with replay) up to 60 seconds of preceding replay. Not a multi-question survey.

[145]: Faro docs read have no survey or feedback widget.

[146]: CloudWatch RUM docs read have no survey product.

[147]: New Relic browser feature list has no survey product.

[148]: https://docs.datadoghq.com/experiments/ — connect Snowflake, BigQuery, Redshift, or Databricks for warehouse-native experiment metrics and exposure SQL. https://docs.datadoghq.com/product_analytics/segmentation/ — CSV import of user or account ids into segments. This is not a general reverse-ETL / warehouse sync of all product events.

[149]: Sentry pricing and product docs read describe no warehouse import or export of analytics events. (Sentry data forwarding to third parties was not re-verified and is not claimed.)

[150]: Faro ships to Loki/Tempo or Grafana Cloud. No warehouse import/export product in the frontend-observability docs.

[151]: New Relic browser data lives in NRDB and is queried with NRQL. There is no separate "import a Snowflake table into browser analytics" feature in the pages read. Export is "query NRDB," which is partial at best.

[152]: No CDP or event-destination product in the Datadog RUM / Product Analytics docs read. Integrations exist for flag vendors and for APM, not a destination bus.

[153]: https://docs.sentry.io/product/user-feedback/ — alerts can create GitHub or Jira issues. That is issue-tracker notification, not a CDP.

[154]: No CDP destinations in Faro docs.

[155]: https://docs.aws.amazon.com/cloudwatchrum/latest/APIReference/API_AppMonitorConfiguration.html and `BatchCreateRumMetricDefinitions` — RUM can emit CloudWatch metrics. Extended metrics and Logs storage are the "destinations." Not a CDP.

[156]: No CDP destination product in the New Relic browser docs read.

[157]: https://docs.datadoghq.com/session_replay/privacy_options/ — browser default privacy level is `mask` when unset: all HTML text, user input, images, canvas contents, links, and `data-*` attributes are masked (text replaced with `X`). `mask-user-input` and `allow` are opt-in looser modes. Password, email, and tel inputs, and autocomplete credit-card fields, are always masked. Action names can be masked with `enablePrivacyForActionName`.

[158]: https://docs.sentry.io/platforms/javascript/session-replay/privacy/ — default: mask all text with `*` and block media (`img`, `svg`, `video`, `object`, `picture`, `embed`, `map`, `audio`) before send. `maskAllText: true` by default. Classes `sentry-mask`, `sentry-block`, `sentry-ignore`.

[159]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/quickstart/ and how-it-works — "all input values and text content are masked client-side before anything leaves the browser." SDK README: `maskAllInputs: true`, `maskTextSelector: '*'`.

[160]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/plugins/RRWebPlugin.md — masking is "enforced, non-negotiable": `maskAllInputs: true`, `maskTextSelector: '*'`. Customers cannot disable it through configuration. AWS docs repeat: all text input and text content are masked by default.

[161]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/session-replay/configuration/customize-privacy-settings/ — default mode "masks all page content by replacing all text and inputs with asterisks" in the agent before transmission. Custom mode uses mask/block selectors and per-input-type checkboxes. `nr-mask` / `data-nr-mask` and `nr-unmask` (agent ≥ 1.256.0).

[162]: https://docs.datadoghq.com/session_replay/troubleshooting/ — mobile SDKs require a tracking-consent value: not granted (nothing written), pending (not uploaded), granted (uploaded). Browser replay has no consent-mode API in the privacy doc; control is sample rate plus `startSessionReplayRecording` / `stopSessionReplayRecording` (manual start was required before SDK v5).

[163]: https://docs.sentry.io/product/session-replay/web/ — `replay.start()`, `replay.stop()`, and sampling rates. Replay can be limited to user-initiated flows. No GDPR consent-mode enum in the pages read. Privacy masking is the default control.

[164]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/session-replay/quickstart/ — "Grafana Labs doesn't display a consent banner on your behalf." `ReplayInstrumentation` exposes `pauseRecording()` / `resumeRecording()`. Consent is the customer's job.

[165]: https://github.com/aws-observability/aws-rum-web/blob/main/docs/configuration.md — `sessionSampleRate` and `allowCookies` (default false; cookies required for user/session ids and page parent linkage). No consent-state API.

[166]: https://docs.newrelic.com/docs/browser/browser-monitoring/browser-pro-features/session-replay/advanced-features/ — `autoStart: false` defers replay until `newrelic.start()`. `newrelic.recordReplay()` / `pauseReplay()` for opt-in. Documented for HIPAA-style pages. Not a formal consent-mode flag.

[167]: https://docs.datadoghq.com/real_user_monitoring/ — intake hosts per site: US1, US3, US5, EU1 (`browser-intake-datadoghq.eu`), US1-FED, US2-FED, AP1, AP2, UK1. Product Analytics retention 15 months; RUM sessions 30 days; resources/long tasks 15 days.

[168]: https://docs.sentry.io/pricing/ and https://docs.sentry.io/security-legal-pii/security/data-retention-periods/ — SaaS regions are selected per organization (US and EU orgs are first-party; the region list page was in the docs tree but not fully read). Replay retention 90 days paid / 30 days free. Self-hosted keeps data wherever you run it.

[169]: https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/instrument/faro/ — collector URL is stack-specific (`faro-collector-<region>.grafana.net`). Grafana Cloud stacks are regional. Self-hosted Alloy stays in your network.

[170]: https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-RUM.html — app monitor is created in an AWS Region; dataplane endpoint is `dataplane.rum.<region>.amazonaws.com`. Source maps must be in the same region.

[171]: New Relic accounts are region-scoped (US and EU data centers are a long-standing account property). The current region doc page was not fetched in this pass; residency is marked Yes based on the account model referenced from the distributed-tracing and pricing docs, and the exact region list was not re-read. If a citation stricter than that is required, treat the region list as `?`.

[172]: Datadog RUM, Session Replay, and Product Analytics are documented only as Datadog SaaS. The browser SDK is open source; the backend is not. No self-host install doc.

[173]: https://develop.sentry.dev/self-hosted/ — self-hosted docs exist (configuration, releases, production architectures, backup, data flow). License of the server repo is FSL-1.1-Apache-2.0, which prohibits offering Sentry as a competing hosted service (https://github.com/getsentry/sentry/blob/master/LICENSE.md).

[174]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — Faro can post to Grafana Alloy with the app-agent receiver, which forwards to Loki and Tempo. That path is self-hosted. Session Replay's player and the Frontend Observability app are Grafana Cloud (quickstart requires a Cloud account). So self-host is partial: telemetry yes, replay product no.

[175]: CloudWatch RUM is an AWS regional service. No self-host option.

[176]: New Relic Browser is SaaS. No self-host agent backend.

[177]: https://docs.datadoghq.com/real_user_monitoring/ — events are stored in Datadog. Retention: RUM sessions/views/actions/errors 30 days, resources and long tasks 15 days, Session Replay 30 days (15 months if extended), Product Analytics 15 months. Not ClickHouse- or customer-accessible storage.

[178]: https://develop.sentry.dev/self-hosted/ — self-hosted install uses the standard Sentry stack (Postgres, Kafka, ClickHouse, Redis, Snuba) as documented in the self-hosted reference architecture and data-flow pages. SaaS storage is Sentry-operated. The data-flow page was listed but not fully read; ClickHouse is the known event store and is named in the self-hosted docs index.

[179]: https://github.com/grafana/faro-web-sdk/blob/main/packages/web-sdk/README.md — "Grafana Alloy can then send this data to either Loki or Tempo." Cloud path is Grafana Cloud Logs and Traces (https://grafana.com/docs/grafana-cloud/monitor-applications/frontend-observability/instrument/faro/).

[180]: RUM events are stored by the CloudWatch RUM service. Optional copy to CloudWatch Logs ("Data storage") and optional CloudWatch metrics. Source maps in S3.

[181]: https://docs.newrelic.com/docs/data-apis/understand-data/event-data/events-reported-browser-monitoring/ — browser events are NRDB events, queried with NRQL. Retention default cited for replay is 8 days in the Browser events namespace.

[182]: A pasted RUM snippet with the documented init (`trackUserInteractions`, `trackResources`, `trackLongTasks`, `sessionReplaySampleRate`) gets clicks, vitals, resources, long tasks, frustration, and replay. It does **not** get: backend traces (`allowedTracingUrls` + CORS), resource headers (`trackResourceHeaders`), GraphQL payloads, console logs (separate Logs SDK), readable stacks (source-map upload), identified users (`setUser` / `setAccount`), Product Analytics funnels/retention/paths (product toggle + `usr.id`), canvas (preview flag), or heatmaps of SPA screens that need a saved screenshot. Full value is not snippet-only.

[183]: SDK init with `browserTracingIntegration` and `replayIntegration` gets errors, tracing, web vitals, console breadcrumbs, and replay (masked). Still required for "full" value: `tracePropagationTargets` plus backend SDK and CORS, source-map upload, `networkDetailAllowUrls` for bodies, `setUser`, replay sample rates, and the feedback widget if you want that. Not snippet-only.

[184]: `initializeFaro({ url, app })` plus default `getWebInstrumentations()` gets errors, web vitals, views, sessions, frustration signals, and console. Tracing is a second package and `propagateTraceHeaderCorsUrls`. Replay is a third package, public preview, Cloud-only player. Source maps are not automatic. Not snippet-only.

[185]: The CloudWatch snippet (or npm `aws-rum-web`) with default telemetries records performance, errors, failed HTTP, and (v3) replay. Still required: `allowCookies` for session/user continuity, `enableXRay` + `addXRayTraceIdHeader` + CORS for traces, S3 source maps + `releaseId`, and an `interaction` event list for clicks. Not snippet-only.

[186]: Browser agent (copy-paste or APM injection) on Pro+SPA gets page views, SPA route changes, AJAX, web vitals, resources, and JS errors. Session replay, distributed tracing (toggle + CORS), source maps, and `setUserId` are extra. Lite agent has no user actions. Not snippet-only.

## Standouts

- **Datadog frustration signals are the most precise of the five.** Rage = >3 clicks in a 1-second sliding window; dead = click on a static element that produces no page activity; error = click immediately followed by a JS error. From Browser SDK v5 they ride along with `trackUserInteractions: true` (no second flag). They are queryable (`action.frustration.type:rage_click`), alertable, and scrubbable inside the replay. Keyboard rage is explicitly not detected. Source: frustration signals doc.
- **Datadog action names are automatic and stable.** The SDK names a click from `data-dd-action-name` (or a custom attribute), else `label` / `placeholder` / `aria-label` / inner text, producing strings like `Click on #checkout`. A build plugin deobfuscates names in minified bundles. That is the difference between a heatmap you can read and a CSS-selector dump. Faro, by contrast, refuses to name elements from id or class and only reports a name the developer set. Source: tracking user actions doc; Faro `frustration/instrumentation.ts`.
- **Datadog is the only one of the five with a real product-analytics layer on the same stream.** Funnels (by session, user, or account), retention grids, pathways, and reusable segments, retained 15 months. Identity resolution attaches pre-login activity to the first `setUser` id on that device — but not across devices, and a second login on the same device does not steal the anonymous id. Heatmaps (click, top elements, scroll/fold) sit on the replay. Conversion drivers on a funnel step are the nearest thing to automatic "why did they drop." Source: product analytics, identity resolution, heatmaps, funnel docs.
- **Datadog replay has the broadest capture, with the most caveats.** rrweb DOM replay, open shadow DOM since SDK 4.31.0, preview canvas/WebGL/WebGL2 recording (SDK ≥ 7.15.0, quality setting, no OffscreenCanvas), AI summaries and smart chapters for sessions with ≥4 actions and ≥45s. Iframes are **not** embedded: you instrument the frame separately and it shows as another page in the session. Mobile replay is a wireframe (rectangles), not pixels, and Flutter is still Preview. Source: session replay, shadow DOM guide, canvas section, troubleshooting.
- **Datadog's trace join is the most explicit.** `allowedTracingUrls` takes a string prefix, a RegExp, or a function, and each entry picks propagators: W3C `traceparent`, Datadog `x-datadog-*` (including `x-datadog-origin: rum`), B3 single, or B3 multi. `traceContextInjection: sampled` lets the backend keep its own sampling decision when the browser drops the trace. The initial document load is not part of the trace. Source: connect RUM and traces.
- **Sentry's replay is the best debugger, not the best product tool.** DOM replay (rrweb, 60-minute cap) with a DevTools-style inspect of the DOM at any instant, console, network, frontend and backend errors, traces, and a JS heap chart on Chromium. Rage/dead clicks are detected only on `button`/`input`/`a` that neither mutate the DOM nor scroll within 7 seconds; three of those is a rage click, and it becomes an Issue. Network bodies and extra headers are opt-in per allowlisted URL (SDK ≥ 7.50.0) — the only one of the five that will store response bodies, and only after you list the URLs. AI replay summaries and chapters ship, gated by an org AI setting. Default masking is aggressive (`*` text, blocked media) and there is no canvas PII scrub if you enable canvas. Source: replay web, replay details, rage clicks, replay configuration, privacy.
- **Sentry is the only one you can run yourself.** Self-hosted docs are current (configuration, releases, reference architectures). The server license is FSL-1.1-Apache-2.0: internal use is fine, reselling Sentry as a service is not, and each release converts to Apache-2.0 after two years. Source: `getsentry/sentry` LICENSE.md, develop.sentry.dev self-hosted.
- **Faro is the only OTel-native browser SDK, and its frustration detector is quietly good.** `@grafana/faro-web-tracing` is a thin layer on OpenTelemetry JS (document load, fetch, XHR, user interaction) and will export an existing OTel setup through Faro. Trace headers go only to URLs in `propagateTraceHeaderCorsUrls`. The default web bundle now includes rage, dead, and error clicks: a click is "answered" only if a DOM mutation, HTTP request, or performance entry arrives within 100 ms. That window is much tighter than Datadog's page-activity definition or Sentry's 7-second rule, so Faro will call more clicks dead. It does not name the element unless you set a data attribute. Session Replay is public preview, Cloud-player only, no canvas/WebGL, cross-origin iframes only if the child also loads rrweb. Source: Faro README, `getWebInstrumentations.ts`, frustration instrumentation, Grafana replay quickstart.
- **CloudWatch RUM is the cheapest event pipe and the strictest replay.** $1 per 100,000 events, replay GA in client 3.0 and on by default, but masking cannot be turned off (`maskAllInputs` and `maskTextSelector: '*'` are hardcoded). Trace join is X-Ray's `X-Amzn-Trace-Id`, off unless `enableXRay` and `addXRayTraceIdHeader` are set, and it ignores X-Ray sampling rules. Clicks are not automatic: the interaction telemetry records nothing until you list event+selector pairs. Source maps go to S3 with a `releaseId`. No mobile SDK, no product analytics. Source: AWS pricing examples, RRWebPlugin.md, configuration.md, X-Ray RUM page, source map page.
- **New Relic Browser is the SQL one.** Every interaction is an NRQL event (`UserAction`, `BrowserInteraction`, `AjaxRequest`, `JavaScriptError`, `Span`), so ad-hoc analysis does not need a separate product. SPA route changes are detected by a heuristic (click/keydown/submit/`popstate`, then URL change, then DOM change), and the agent keeps the interaction open while long tasks continue. Distributed tracing injects `newrelic` + W3C `traceparent`/`tracestate` on same-origin AJAX from agent 1173, with an explicit CORS opt-in for other origins. Replay defaults to full-text masking. No rage/dead click detector and no heatmap were found. Source: user actions, SPA data collection, distributed tracing, privacy docs.
- **None of them do PostHog-style retroactive events or Redux state capture.** Funnels and retention only see what the SDK classified at collect time. Nobody snapshots application state.

## Developer effort

What a developer still has to do after the snippet is on the page, if they want the full column rather than the default.

- **Datadog.** Turn on `trackUserInteractions`, `trackResources`, `trackLongTasks`, and `sessionReplaySampleRate` (the docs' sample init does this; a minimal init does not). Set `allowedTracingUrls` and pick propagators; allow `traceparent`, `tracestate`, and `x-datadog-*` in CORS. Call `setUser({ id })` and set an account id or identity resolution, funnels-by-user, and retention stay empty or split. Upload source maps in CI (build plugin). Add the Browser Logs SDK and `forwardConsoleLogs` (or equivalent) for console. Opt into `trackResourceHeaders` and `allowedGraphQlUrls` for headers / GraphQL payload — there is no general body capture. Add `data-dd-action-name` where inner text is a bad name. Enable Product Analytics in the UI for funnels, retention, pathways, segments, and the 15-month window. Canvas recording is a preview flag plus a privacy level of `allow` or `mask-user-input` on the canvas. Mobile replay is a separate SDK dependency and a consent state.
- **Sentry.** Enable `browserTracingIntegration` and `replayIntegration` with both sample rates (`replaysSessionSampleRate`, `replaysOnErrorSampleRate`); replay is not fully on in every wizard default. Set `tracePropagationTargets` and CORS for `sentry-trace` and `baggage`, and run a Sentry SDK on the server. Upload source maps (wizard or bundler plugin, auth token). Set `networkDetailAllowUrls` (and header lists) or network capture stays URL/status/size. Call `Sentry.setUser`. Add `replayCanvasIntegration` only if you accept unsanitized canvas. Install the feedback integration separately if you want the widget. Rage-click issues need SDK ≥ 7.60.1 and the project toggle.
- **Grafana Faro.** `initializeFaro` with the collector URL and app name gets errors, vitals, views, sessions, console, and frustration signals. Install `@grafana/faro-web-tracing` and set `propagateTraceHeaderCorsUrls` for trace join; install `@grafana/faro-instrumentation-replay` and accept public-preview / Cloud-only playback for replay. Set the user-action data attribute if frustration events should name the control. Call `setUser` for an application user id. No source-map pipeline is provided. Disclose recording yourself; Faro ships no consent banner. Self-host means running Alloy with the app-agent receiver and pointing it at Loki and Tempo — and you still do not get the replay player.
- **CloudWatch RUM.** Create an app monitor (Cognito identity pool or the newer unauthenticated auth) and paste the snippet. Then: set `allowCookies: true` or there is no stable user/session and no parent page; turn on `enableXRay` and `addXRayTraceIdHeader` and allow `X-Amzn-Trace-Id` in CORS; configure `interaction.events` as event+selector pairs or no clicks are recorded; upload source maps to S3, set `releaseId`, and enable unminify on the monitor. Replay is already on in client 3.0 and cannot be unmasked. Omit `replay` from `telemetries` to disable it. Budget for rrweb events against `sessionEventLimit` (default 200).
- **New Relic Browser.** Use the Pro+SPA agent, not Lite or Pro, or you lose SPA route changes and (on Lite) user actions. Confirm agent ≥ 1.268.0 for `UserAction` and ≥ 1173 for W3C trace headers. Turn on the distributed-tracing toggle and re-deploy the agent; for cross-origin APIs, list the origins and return `Access-Control-Allow-Headers: newrelic, traceparent, tracestate`. Upload source maps to un-minify. Call `newrelic.setUserId` (or `setCustomAttribute`) for an application user. Enable session replay in application settings and redeploy; use `autoStart: false` plus `recordReplay()` where consent is required. Everything else is NRQL you write yourself — there is no funnel or retention builder to configure, and no autocapture naming layer.
