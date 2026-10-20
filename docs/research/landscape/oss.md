# OSS / self-host landscape (verified 2026-10-19)

Primary sources only (vendor docs, LICENSE files, official repos). Unverified cells are `?`. Highlight.io was acquired by LaunchDarkly on 2025-04-23; the GitHub repo and hobby deploy still exist, and LaunchDarkly now documents the client observability SDK.

## Products

- **OpenReplay** — Asayer, Inc. dba OpenReplay; independent, actively maintained. License: AGPLv3 for the default tree, MIT on some directories, commercial license for `ee/` [1][2]. Deployment: self-host (Docker/K8s/VM) and Cloud (Serverless, Dedicated, BYOC) [3]. Pricing: self-host free under AGPL; Cloud usage-based / dedicated / BYOC; Enterprise Edition is a separate commercial license [2][3]. https://openreplay.com
- **Highlight.io** — Highlight Inc., acquired by LaunchDarkly (Catamorphic Co.) 2025-04-23; product is being migrated into LaunchDarkly Observability [4][5]. License: Apache-2.0 outside `enterprise/`; Enterprise License requires a paid subscription for production [6][7]. Deployment: hosted highlight.io plus hobby Docker (not for >10k sessions/mo) and paid enterprise self-host from $3k/mo [8][9]. Pricing: hosted free-to-start; hobby self-host free but unscaled; enterprise self-host paid [8][9]. https://highlight.io
- **Matomo** — Matomo / InnoCraft; active (features page updated 2026-06-30; Heatmap plugin 5.7.6 on 2026-09-28). Core license: GPL-3.0-or-later [10][11]. Heatmap & Session Recording plugin: InnoCraft EULA, paid, not GPL [12][13]. Deployment: On-Premise (self-host) and Matomo Cloud. Pricing: core free; premium plugins (heatmaps, replay, funnels, cohorts, A/B, crash analytics, web vitals) are paid marketplace add-ons [10][13]. https://matomo.org
- **OpenPanel** — Openpanel-dev (Carl Lindesvard); active OSS product-analytics suite. License: AGPL-3.0 (`LICENSE.md`) [14]. Deployment: SaaS (`dashboard.openpanel.dev`) and self-host (Docker Compose) [15][16]. Pricing: README claims transparent pricing and no usage caps; public price numbers not verified here [15]. Storage: ClickHouse events + Postgres metadata + Redis + Redpanda [15][16]. https://openpanel.dev
- **Countly** — Countly; active. Community repo is **Countly Lite**: AGPL-3.0 with a Section 7 branding restriction (cannot remove Countly name/logo) [17][18]. Deployment: Lite self-host; Enterprise self-host or managed; Flex is managed SaaS with region choice [18]. Pricing: Lite free for non-commercial use per README; Enterprise/Flex paid [18]. Storage: MongoDB + Node.js (Lite README) [18]. https://countly.com
- **Umami** — Umami Software, Inc.; active (v3.x, heatmaps/replays in tree). License: MIT [19][20]. Deployment: self-host (Node + Docker) and Umami Cloud [20]. Pricing: self-host free; Cloud is paid (price tiers not fetched — `docs.umami.is` / `umami.is` did not resolve here) [20]. Storage: PostgreSQL required; ClickHouse schema also in repo (`db/clickhouse`) [20][21][22]. https://umami.is

Self-host quality: OpenReplay and OpenPanel ship the product in the public repo (OpenReplay keeps some features in `ee/`). Highlight hobby is explicitly not production-scale; HA, SSO, and retention policies are enterprise-only [9]. Matomo core is full web analytics; replay/heatmaps/funnels/cohorts/experiments are paid plugins [10]. Countly Lite is a real server but README calls it “core analytics,” with Enterprise holding the full suite [18]. Umami self-host is the same app as the repo (MIT, no enterprise gate in LICENSE) [19][20].

## Matrix

Columns: OpenReplay | Highlight.io | Matomo | OpenPanel | Countly Lite | Umami

| Capability | OpenReplay | Highlight.io | Matomo | OpenPanel | Countly Lite | Umami |
|---|---|---|---|---|---|---|
| cap.autocapture_clicks_inputs_forms | Yes [23][24] | Partial: replay clicks, not product events [25] | Partial: downloads/outlinks, not all clicks [10] | No [26][27] | No [28] | No [29] |
| cap.spa_pageviews | Yes [30] | Yes [31] | Yes [10] | Partial: opt-in screen views [26] | Yes [28] | Yes [29] |
| cap.retroactive_virtual_events | Partial: tag replay element later [24] | No [25] | No [10] | Partial: funnels from past events [32] | ? | Partial: reports from tracked events [33] |
| cap.rage_dead_error_clicks | Yes [23] | Partial: rage clicks only [34] | No [13] | No [35] | No [36] | No [37] |
| cap.scroll_depth | Partial: excessive-scroll issue [23] | ? | Paid [13] | No [35] | No [36] | Partial: heatmap scroll_pct [22] |
| cap.heatmaps | Partial: clicks and rage [38] | No [39] | Paid [10][13] | No [40] | No [36] | Yes [22][41] |
| cap.session_replay_dom | Yes [3][42] | Yes [8][39] | Paid [13] | Yes [35][43] | No [36] | Yes [41][44] |
| cap.replay_canvas_webgl | Partial: Dedicated Cloud only [45] | Yes [46] | ? | ? | No [36] | ? |
| cap.replay_iframes_crossorigin | Yes [47] | Yes [48] | ? | ? | No [36] | ? |
| cap.network_capture_headers_bodies | Partial: opt-in bodies [49] | Partial: opt-in headers+bodies [50] | No [13] | No [35] | No [36] | No [29] |
| cap.console_logs | Yes [30] | Yes [51] | No [13] | No [35] | No [36] | No [29] |
| cap.js_errors_sourcemaps | Yes [52][53] | Yes [54] | Paid [10] | No [15] | Partial: crash plugin, no sourcemaps [18][36] | No [29] |
| cap.web_vitals_perf | Partial: timings on, long tasks off [30] | Yes [55] | Partial: page speed free; SEO Web Vitals paid [10] | No [26] | No [36] | Partial: opt-in LCP/INP/CLS/FCP/TTFB [29][21] |
| cap.long_tasks_resources | Partial: resources default, long tasks opt-in [30] | ? | Partial: page speed only [10] | No [26] | No [36] | No [29] |
| cap.state_capture_redux | Partial: extra plugin [56] | No [8] | No [10] | No [15] | No [36] | No [20] |
| cap.mobile_sdks | Yes [3] | Partial: React Native beta [57] | Yes [10] | Yes [15][58] | Yes [18][36] | No [20] |
| cap.mobile_replay | Partial: RN beta [3] | ? | No [13] | No [35] | No [36] | No [41] |
| cap.server_sdks | No [3] | Yes [8] | Partial: PHP/Java tracking clients [10] | Yes [58] | Yes [18] | No [20] |
| cap.backend_trace_correlation | Partial: token header to APM [49] | Yes [8][59] | No [10] | No [15] | No [18] | No [20] |
| id.anon_to_identified_merge | Partial: last user id only [60][61] | Partial: H.identify optional [25] | Yes [10] | Yes [62][63] | ? | Yes [29] |
| id.cross_device | Partial: manual identify [61] | ? | Yes [10] | Yes [63] | ? | Partial: same identify() id [29] |
| id.groups_accounts | No [61] | ? | No [10] | Yes [64] | ? | No [29] |
| an.trends | Yes [65] | No [8] | Yes [10] | Yes [15] | Yes [18] | Yes [20] |
| an.funnels | Yes [66] | No [8] | Paid [10] | Yes [32] | No [36] | Yes [33] |
| an.retention | No [67] | No [8] | No [10] | Yes [68] | Partial: slipping-away plugin [36] | Yes [33] |
| an.paths_journeys | Yes [69] | No [8] | Partial: transitions free; User Flow paid [10] | Partial: session timeline, not a path report [35] | No [36] | Yes [33] |
| an.cohorts | No [24] | No [8] | Paid [10] | Yes [15][68] | Partial: hooks mention cohorts [70] | Yes [33] |
| an.correlation_drivers | No [67] | No [8] | No [10] | No [15] | No [18] | No [20] |
| an.sql_access | ? | Partial: ClickHouse logs queries [71] | Yes [10] | Partial: internal SQL, no user SQL editor [16] | Partial: dbviewer plugin [36] | Partial: app queries Postgres/CH [21] |
| an.ai_session_summaries | No [42] | No [39] | No [10] | No [35] | No [18] | No [41] |
| an.ai_nl_query | No [3] | No [8] | Partial: MCP to assistants [10] | Partial: MCP server, 38 tools [15] | No [18] | Partial: MCP off by default [20] |
| an.frustration_scoring | Partial: issue filters, no score [23] | Partial: rage-click alerts [34] | No [13] | No [35] | No [36] | No [37] |
| an.anomaly_auto_insights | Partial: custom monitors [67] | Partial: error/log alerts [8] | Partial: custom alerts [10] | Partial: event/funnel alerts [15] | Partial: alerts plugin [36] | No [20] |
| ops.feature_flags | ? | No [72] | No [10] | No [40] | Partial: remote config, not flags [36] | No [37] |
| ops.experiments | No [67] | No [39] | Paid [10] | Partial: A/B variant breakdowns [15] | No [36] | No [37] |
| ops.surveys | No [73] | No [39] | No [10] | No [15] | Partial: in-app ratings [18] | No [20] |
| ops.warehouse_import_export | Partial: S3 recordings + APM [74] | ? | Partial: GA import; warehouse connector is Cloud [10] | Partial: event/chart export API [75] | Partial: hooks HTTP export [70] | ? |
| ops.cdp_destinations | Partial: Sentry/Datadog/Slack/Jira [3] | Partial: Slack/Teams/email on enterprise [9] | Partial: reports to email/Slack/Teams [10] | Partial: GSC + alerts [15] | Partial: hooks + webhooks [18][70] | No [20] |
| priv.default_masking | Partial: emails/inputs masked, text not [30] | Partial: PII regex + inputs [76] | Paid [13] | Yes [35][43] | ? | Partial: no cookies, no replay mask docs [20] |
| priv.consent_modes | Partial: Do Not Track option [30] | ? | Yes [10] | Yes [77] | Yes [78] | Partial: do-not-track + beforeSend [29] |
| priv.data_residency | Yes [3] | Partial: enterprise VPC [9] | Yes [10] | Yes [15] | Partial: Flex region select [18] | Yes [20] |
| dep.self_host | Yes [3] | Partial: hobby unscaled; enterprise paid [8][9] | Yes [10] | Yes [15][16] | Partial: Lite non-commercial [18] | Yes [20] |
| dep.storage_backend | Partial: ClickHouse+Postgres+S3 [79][74] | Partial: ClickHouse+Postgres+Kafka [71][80] | Partial: MySQL/MariaDB [81] | Partial: ClickHouse+Postgres [15][16] | Partial: MongoDB [18] | Partial: Postgres; ClickHouse optional [20][21] |
| eff.snippet_only_full_value | Partial: replay yes, analytics opt-in [30][82] | Partial: replay+errors; bodies opt-in [50] | Partial: web stats only [10] | No [26][27] | No [28] | Partial: traffic only; perf/events opt-in [29] |

## Sources

[1]: https://github.com/openreplay/openreplay/blob/main/LICENSE
[2]: https://github.com/openreplay/openreplay/blob/main/ee/LICENSE.md
[3]: https://github.com/openreplay/openreplay/blob/main/README.md
[4]: https://www.globenewswire.com/news-release/2025/04/23/3066295/0/en/launchdarkly-acquires-highlight-to-advance-the-future-of-guarded-software-releases.html
[5]: https://highlight.io/blog/joining-launchdarkly
[6]: https://github.com/highlight/highlight/blob/main/LICENSE
[7]: https://github.com/highlight/highlight/blob/main/enterprise/LICENSE
[8]: https://github.com/highlight/highlight/blob/main/README.md
[9]: https://github.com/highlight/highlight/blob/main/docs-content/general/4_company/open-source/hosting/3_self-host-enterprise.md
[10]: https://matomo.org/features/
[11]: https://github.com/matomo-org/matomo/blob/5.x-dev/LICENSE
[12]: https://matomo.org/faq/heatmap-session-recording/faq_24276/
[13]: https://plugins.matomo.org/HeatmapSessionRecording
[14]: https://github.com/Openpanel-dev/openpanel/blob/main/LICENSE.md
[15]: https://github.com/Openpanel-dev/openpanel/blob/main/README.md
[16]: https://github.com/Openpanel-dev/openpanel/blob/main/docker-compose.yml
[17]: https://github.com/Countly/countly-server/blob/master/LICENSE.md
[18]: https://github.com/Countly/countly-server/blob/master/README.md
[19]: https://github.com/umami-software/umami/blob/master/LICENSE
[20]: https://github.com/umami-software/umami/blob/master/README.md
[21]: https://github.com/umami-software/umami/blob/master/db/clickhouse/migrations/09_add_performance.sql
[22]: https://github.com/umami-software/umami/blob/master/db/clickhouse/migrations/12_add_heatmap.sql
[23]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay/omnisearch.mdx
[24]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics/data-management.mdx
[25]: https://github.com/highlight/highlight/blob/main/docs-content/general/6_product-features/1_session-replay/events-and-users.md
[26]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/src/components/web-sdk-config.mdx
[27]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/(tracking)/sdks/script.mdx
[28]: https://support.countly.com/hc/en-us/articles/360037441932-Web-analytics-JavaScript
[29]: https://github.com/umami-software/umami/blob/master/src/tracker/index.ts
[30]: https://github.com/openreplay/documentation/blob/main/src/pages/en/v1.26.0/sdk/constructor.mdx
[31]: https://github.com/highlight/highlight/blob/main/docs-content/general/6_product-features/1_session-replay/1_overview.md
[32]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/features/funnels.json
[33]: https://github.com/umami-software/umami (funnels/journeys/retention/cohorts routes under `src/app/(main)/websites/[websiteId]/`)
[34]: https://github.com/highlight/highlight/blob/main/docs-content/general/6_product-features/1_session-replay/rage-clicks.md
[35]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/(tracking)/session-replay.mdx
[36]: https://github.com/Countly/countly-server/blob/master/plugins/plugins.default.json
[37]: https://github.com/umami-software/umami (no rage/flags/experiments/surveys paths in `master` tree)
[38]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics/heatmaps.mdx
[39]: https://github.com/highlight/highlight/blob/main/docs-content/general/6_product-features/1_session-replay/1_overview.md
[40]: https://github.com/Openpanel-dev/openpanel (no click-heatmap, feature-flag, or survey modules in `main` tree; chart “heatmap” is a cohort grid)
[41]: https://github.com/umami-software/umami/blob/master/src/app/(main)/websites/%5BwebsiteId%5D/replays/%5BreplayId%5D/ReplayPlayer.tsx
[42]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay.mdx
[43]: https://github.com/Openpanel-dev/openpanel/blob/main/packages/sdks/web/src/replay/recorder.ts
[44]: https://github.com/umami-software/umami/blob/master/db/clickhouse/migrations/10_add_session_replay.sql
[45]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay/canvas.mdx
[46]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/7_replay-configuration/canvas.md
[47]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay/crossdomain-iframe.mdx
[48]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/7_replay-configuration/iframes.md
[49]: https://github.com/openreplay/documentation/blob/main/src/pages/en/sdk/network-options.mdx
[50]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/7_replay-configuration/recording-network-requests-and-responses.md
[51]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/7_replay-configuration/console-messages.md
[52]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay/error-reporting.mdx
[53]: https://github.com/openreplay/documentation/blob/main/src/pages/en/deployment/upload-sourcemaps.mdx
[54]: https://github.com/highlight/highlight/blob/main/docs-content/general/6_product-features/2_error-monitoring/sourcemaps.md
[55]: https://github.com/highlight/highlight/blob/main/frontend/src/pages/Player/StreamElement/Renderers/WebVitals/WebVitalRender.tsx
[56]: https://github.com/openreplay/documentation/blob/main/src/pages/en/plugins/redux.mdx
[57]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/9_react-native.md
[58]: https://github.com/Openpanel-dev/openpanel/tree/main/apps/public/content/docs/(tracking)/sdks
[59]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/6_native-opentelemetry/4_tracing.md
[60]: https://github.com/openreplay/documentation/blob/main/src/pages/en/session-replay/identify-user.mdx
[61]: https://github.com/openreplay/documentation/blob/main/src/pages/en/sdk/analytics/people.mdx
[62]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/get-started/identify-users.mdx
[63]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/(tracking)/how-it-works.mdx
[64]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/get-started/groups.mdx
[65]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics/trends.mdx
[66]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics/funnels.mdx
[67]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics.mdx
[68]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/features/retention.json
[69]: https://github.com/openreplay/documentation/blob/main/src/pages/en/product-analytics/journeys.mdx
[70]: https://github.com/Countly/countly-server/blob/master/plugins/hooks/README.md
[71]: https://github.com/highlight/highlight/blob/main/backend/clickhouse/README.md
[72]: https://github.com/highlight/highlight (only LaunchDarkly client `useFeatureFlag` for its own UI; no flag product)
[73]: https://github.com/openreplay/openreplay/blob/main/frontend/app/components/Survey/Survey.tsx
[74]: https://github.com/openreplay/documentation/blob/main/src/pages/en/configuration/external-storage.mdx
[75]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/api/export.mdx
[76]: https://github.com/highlight/highlight/blob/main/docs-content/getting-started/3_browser/7_replay-configuration/privacy.md
[77]: https://github.com/Openpanel-dev/openpanel/blob/main/apps/public/content/docs/(tracking)/consent-management.mdx
[78]: https://github.com/Countly/countly-server/blob/master/plugins/compliance-hub/README.md
[79]: https://github.com/openreplay/openreplay/tree/main/backend/pkg/db/clickhouse
[80]: https://github.com/highlight/highlight/blob/main/docker/start-infra.sh
[81]: https://github.com/matomo-org/matomo/blob/5.x-dev/core/Db/Adapter/Pdo/Mysql.php

Countly web SDK page [28] was returned by search as the official JS analytics article (pageviews, custom events, User ID). Its full HTML did not render in this environment; cells that depend only on that page and not on the Lite plugin list are marked accordingly. `docs.openreplay.com`, `highlight.io`, `docs.umami.is`, `openpanel.dev`, and `countly.com` did not resolve via direct fetch; GitHub raw copies of those docs were used.

## Standouts

- **OpenReplay frustration issues are captured, not configured.** Omnisearch issue filters are Rage Click, Dead Click, Excessive Scrolling, and Mouse Thrashing, plus Bad Request, Missing Resource, CPU, Slow Resource, Slow Page Load, Crash, and Errors [23]. Heatmaps draw click and click-rage overlays and can filter on dead click [38]. A later “Feature” can be tagged on an existing replay (CSS selector filled automatically) and reused as a card/session filter — the closest thing here to retroactive event definition, but it is a selector tag, not a DOM-attribute virtual event over historical autocapture [24].
- **OpenReplay DevTools depth is the best of this set, but bodies and state are not snippet-default.** Constructor defaults: `captureExceptions`, resource/page-load/render timings, and `capturePerformance` true; `longTasks` false; console methods captured; input mode ignored; emails obscured [30]. Network headers are captured with Cookie/Authorization dropped; `capturePayload` defaults false and must be sanitized [49]. Redux/Vuex/Pinia/MobX/NgRx/Zustand and Assist (live view, remote control, WebRTC) are separate plugins [3][56]. Canvas/WebGL exists but the doc says it is **Dedicated Cloud only**, needs backend `RECORD_CANVAS`, and canvas pixels cannot be sanitized [45]. Cross-origin iframes need the tracker inside the child frame (`crossdomain.enabled`) [47].
- **Highlight.io is the deepest zero-touch session+backend bundle, with a shrinking OSS future.** DOM replay (rrweb), console, network durations, and embedded errors ship with the snippet; headers/bodies require `networkRecording.recordHeadersAndBody: true` (Authorization/Cookie redacted by default) [8][50][51]. Rage clicks default to 5 clicks within 8px over ≥2s, with alerts [34]. Canvas/WebGL is `enableCanvasRecording` plus fps/resolution sampling; privacy controls do not apply to canvas; WebGL may need `H.snapshot()` after paint [46]. Cross-origin iframes work if both frames call `H.init({ recordCrossOriginIframe: true })` [48]. Errors, logs, and traces share one project and link back to the session; traces ingest OTLP [8][59]. Sourcemaps upload via `@highlight-run/sourcemap-uploader` [54]. Hobby compose is single-node and documented as unsuitable above 10k sessions or 50k errors/month; SSO, HA, and custom retention are enterprise [8][9]. LaunchDarkly acquired the company 2025-04-23 and tells customers to migrate [4][5].
- **OpenPanel replay is rrweb but privacy-max, not DevTools.** Recorder is off unless `sessionReplay.enabled`; `maskAllInputs` and `maskAllText` default true (text replaced with asterisks before upload) [35][43]. No network/console/error capture in the replay module [43]. Analytics value is event-model: funnels are rearranged from events already sent (no extra tracking) [32]; retention is any initial event × return event, cohort grid, no sampling [68]; `identify` + stable `profileId` spans devices [63]; `upsertGroup`/`setGroup` is first-class B2B accounts [64]. Device IDs hash UA+IP+origin+daily-rotating salt, so anonymous identity resets each UTC midnight [63].
- **Umami grew replay and product analytics without leaving MIT.** Tracker autocapture is pageviews (including `pushState`) plus clicks only on `[data-umami-event]` elements — not inputs/forms [29]. Performance (LCP, INP, CLS, FCP, TTFB) runs only with `data-performance="true"` [29][21]. Heatmap table stores x/y, viewport, and `scroll_pct` [22]. Replay chunks are stored and played with `rrweb-player` [41][44]. Funnels, journeys, retention, cohorts, and goals exist as app routes [33]. No console, network bodies, sourcemaps, rage clicks, or feature flags in the tree [37].
- **Matomo’s behavioral suite is real and paid.** Core snippet gets downloads, outlinks, content impressions, goals, segmentation, User ID across devices, and consent/GDPR tools [10]. Click/move/scroll heatmaps and DOM-style session replay (clicks, moves, scrolls, resizes, form interactions, page changes) are the InnoCraft-EULA plugin, with keystroke masking [12][13]. Funnels, User Flow, cohorts, A/B tests, and Crash Analytics are separate premium features [10]. No documented network-body or console capture in the plugin feature list [13].
- **Countly Lite is mobile product analytics, not session intelligence.** Default plugins are sessions/views/events, crashes, push, remote config, compliance hub, hooks, and dashboards — no replay, heatmap, funnel, or flag plugin [36]. Consent hub can require opt-in per feature and record consent history [78]. Hooks can POST to external HTTP endpoints [70].

## Developer effort

- **OpenReplay:** Paste snippet or `tracker.start()` for DOM replay, clicks, inputs, SPA navigations, console, JS exceptions, and performance timings [30]. To approach “full” value the developer must opt into analytics (`analytics.active`), call `identify`/`setUserID` (sessions keep only the last id), upload sourcemaps, set `network.capturePayload` and a sanitizer, install state plugins, install Assist for cobrowsing, and put the tracker inside cross-origin iframes [47][49][53][56][60][82]. Canvas is not available on self-host per current docs [45].
- **Highlight.io:** Snippet yields replay, console, network timings, rage clicks, and frontend errors [8][34][51]. Headers/bodies, canvas, and cross-origin iframes are extra `H.init` options [46][48][50]. `H.identify` is required for named users [25]. Sourcemap upload is a separate CLI keyed by service version [54]. Backend traces/logs need an SDK or OTLP exporter [59]. Production self-host means an enterprise contract, not the hobby script [9].
- **Matomo:** One JS tracker (or GTM/tag manager) covers standard web analytics, SPA pageviews, goals, and consent [10]. Heatmaps and session recordings require buying the plugin, creating a heatmap/recording, and setting URL patterns plus sample rate; keystroke capture is a setting [13]. Funnels, cohorts, A/B, crash analytics, and SEO Web Vitals are more paid plugins [10]. User ID and cross-domain linking are extra tracker calls [10].
- **OpenPanel:** Script plus `trackScreenViews` / `trackOutgoingLinks` / `trackAttributes` still does not capture arbitrary clicks or form values; custom events are `op.track` or `data-track` [26][27]. Replay is a second opt-in and masks all text by default, so useful replays need `unmaskTextSelector` [35]. Identity, traits, and account analytics need `identify` and `setGroup`/`upsertGroup` [62][64]. Consent mode is `disabled: true` until `ready()` [77]. No sourcemaps or network-body config exist.
- **Countly Lite:** SDK init plus explicit events; JS web analytics tracks sessions, views, and custom events, not autocapture of every click [28]. Crashes, push, and remote config are plugins to enable [36]. Consent must be wired if opt-in is required [78]. Heatmaps, replay, and funnels are not in the Lite plugin set [36]. Enterprise-only surface (full engagement suite) was not fully readable because countly.com did not resolve.
- **Umami:** One script tag with `data-website-id` yields pageviews, SPA navigations, referrer, and screen size [20][29]. Custom events require `data-umami-event` or `umami.track()` [29]. Web vitals require `data-performance="true"` [29]. `umami.identify(id)` for cross-device [29]. Replay and heatmap UIs are in the app, but the public tracker file read here does not start an rrweb recorder — treat replay wiring as not confirmed from the snippet alone [29][41]. No sourcemap or network-body step.
