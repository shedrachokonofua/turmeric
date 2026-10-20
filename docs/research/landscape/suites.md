# Product analytics suites

Verified 2026-10-19 from vendor docs only. Cells are `Yes` / `No` / `Partial` / `Paid` / `Beta` / `?`, each with a footnote in Sources. `?` means the official page set I read did not state it.

## Products

- **PostHog** — PostHog, Inc.; independent, shipping (docs dated 2026, Replay Vision current). License: MIT for the open-source single-machine build; Cloud is the supported product [1]. Deployment: SaaS (US and EU Cloud) and self-host [1][2]. Pricing: usage-based product analytics with a free event tier, no card required; group analytics is a paid add-on [3][4]. https://posthog.com
- **Amplitude** — Amplitude, Inc.; independent SaaS. License: proprietary. Deployment: SaaS only (US default, EU residency on Enterprise) [5][6]. Pricing: Starter free; Plus / Growth / Enterprise on MTU or event volume; Session Replay, Experiment, and Guides & Surveys are plan-gated or add-ons [5]. https://amplitude.com
- **Mixpanel** — Mixpanel, Inc.; independent SaaS. License: proprietary. Deployment: SaaS (US default, EU project option, India residency via account team) [7][8]. Pricing: Free / Growth / Enterprise, billed on events; Group Analytics and Data Pipelines are add-ons; Experiments included with MEU caps [9][10][11]. https://mixpanel.com
- **Heap (Product Analytics inside Contentsquare)** — Contentsquare; Heap "has officially become part of Contentsquare" and its capabilities are integrated into Product Analytics [12]. License: proprietary. Deployment: SaaS, including an EU datacenter [13]. Pricing: session-metered plans shown under Account > Plan Usage; Experience Analytics (replay, heatmaps, error analysis) is a paid add-on with a 14-day / 10,000-session trial [14][15]. No public self-serve price page verified. https://www.heap.io and https://contentsquare.com/heap/
- **Pendo** — Pendo.io, Inc.; independent SaaS. License: proprietary. Deployment: SaaS on GCP in US, EU, Japan, or Australia; the web SDK can be self-hosted, the platform cannot [16][17]. Pricing: subscription, not published; Session Replay is a paid add-on [18]. https://www.pendo.io

## Matrix

| Capability | PostHog | Amplitude | Mixpanel | Heap | Pendo |
| --- | --- | --- | --- | --- | --- |
| cap.autocapture_clicks_inputs_forms | Yes [19] | Yes [20] | Yes [21] | Yes [22] | Partial: clicks on tagged features [23] |
| cap.spa_pageviews | Yes [19] | Yes [24] | Yes [21] | Yes [25] | Partial: URL rules, not history API [26] |
| cap.retroactive_virtual_events | Yes [27] | Yes [28] | Partial: virtual events, not raw DOM [29] | Yes [30] | Partial: retag Pages/Features only [23] |
| cap.rage_dead_error_clicks | Yes [19] | Yes [31] | Yes [21] | Partial: rage clicks, paid [22] | Partial: rage, error click, U-turn [32] |
| cap.scroll_depth | Partial: scrollmap, not a depth event [33] | ? | Yes [21] | Partial: scrolls inside replay [34] | ? |
| cap.heatmaps | Yes [33] | Paid [5] | Yes [35] | Paid [15] | Partial: tagged-feature heatmap [36] |
| cap.session_replay_dom | Yes [37] | Yes [38] | Yes [39] | Yes [34] | Yes [40] |
| cap.replay_canvas_webgl | Partial: opt-in, 2D and WebGL [41] | ? | ? | ? | No [40] |
| cap.replay_iframes_crossorigin | Partial: both sides must run SDK [42] | Partial: both frames, SDK config [43] | Partial: both frames, SDK config [44] | ? | Partial: setting plus SDK in iframe [40] |
| cap.network_capture_headers_bodies | Partial: headers/bodies off by default [45] | Partial: opt-in, bodies masked [46] | Partial: off until SDK config [39] | ? | Partial: headers; body if configured [47] |
| cap.console_logs | Partial: web opt-in, truncated 2000 [48] | Yes [49] | Yes [39] | ? | Partial: web, enable per app [47] |
| cap.js_errors_sourcemaps | Partial: capture yes, maps uploaded [50] | Partial: JS/API errors, no map upload [49] | ? | Partial: JS and API errors, no maps [51] | ? |
| cap.web_vitals_perf | Yes [52] | ? | ? | ? | ? |
| cap.long_tasks_resources | Partial: resource timing on captured requests [45] | ? | ? | ? | ? |
| cap.state_capture_redux | ? | ? | ? | ? | ? |
| cap.mobile_sdks | Yes [19] | Yes [53] | Yes [21] | Yes [54] | Yes [55] |
| cap.mobile_replay | Yes [56] | Yes [38] | Yes [39] | Yes [57] | Yes [40] |
| cap.server_sdks | Yes [58] | Yes [53] | Yes [10] | Partial: HTTP APIs, no SDK [13] | Partial: Track Events API [23] |
| cap.backend_trace_correlation | Partial: OTel traces, person and session [59] | ? | ? | ? | ? |
| id.anon_to_identified_merge | Yes [60] | Yes [61] | Yes [62] | Partial: identify only, no self-serve merge [63] | Partial: anon IDs, mapping not always on [64] |
| id.cross_device | Yes [60] | Yes [61] | Yes [62] | Partial: one identity across SDKs [63] | Partial: one Visitor ID if you pass it [64] |
| id.groups_accounts | Paid [4] | Paid [65] | Paid [66] | Partial: accounts via property APIs [67] | Yes [26] |
| an.trends | Yes [3] | Yes [5] | Yes [9] | Yes [30] | Yes [68] |
| an.funnels | Yes [69] | Yes [5] | Yes [9] | Yes [70] | Yes [71] |
| an.retention | Yes [69] | Yes [5] | Yes [9] | Yes [72] | Partial: identified visitors only [64] |
| an.paths_journeys | Partial: advanced paths Cloud-only [1] | Yes [5] | Yes [9] | Yes [73] | Yes [74] |
| an.cohorts | Yes [69] | Yes [5] | Yes [9] | Yes [75] | Yes [68] |
| an.correlation_drivers | Partial: funnel correlations, Cloud-only [1][76] | Yes [77] | Partial: AI root-cause, not a chart [78] | Yes [79] | ? |
| an.sql_access | Yes [80] | Paid [81] | Partial: JQL in maintenance mode [82] | Paid [83] | No [84] |
| an.ai_session_summaries | Yes [85] | Yes [86] | Beta [39] | Paid [15] | Partial: on when an admin enables it [87] |
| an.ai_nl_query | Yes [88] | Yes [89] | Yes [90] | ? | Beta [91] |
| an.frustration_scoring | Partial: scorers you define [85] | Yes [31] | Partial: signals, no score [21] | Partial: rage-click event only [22] | Partial: signals, no score [32] |
| an.anomaly_auto_insights | Yes [92] | ? | Paid [93] | ? | Beta [91] |
| ops.feature_flags | Yes [94] | Yes [5] | Yes [10] | No [95] | No [96] |
| ops.experiments | Yes [94] | Yes [5] | Yes [10] | No [95] | Partial: legacy guide experiments [97] |
| ops.surveys | Partial: multi-question Cloud-only [1] | Yes [5] | ? | Partial: NPS template, no survey tool [98] | Yes [18] |
| ops.warehouse_import_export | Yes [99] | Paid [81] | Paid [100] | Paid [83] | Partial: export only [84] |
| ops.cdp_destinations | Partial: pipelines Cloud-only [1][101] | Yes [5] | Paid [11] | Paid [83] | Partial: Data Sync export [84] |
| priv.default_masking | Partial: inputs masked, text not [102] | Partial: inputs excluded, text kept [20] | Partial: replay text masked [103] | Partial: inputs excluded, text kept [22][104] | Partial: you pick a level before activation [105] |
| priv.consent_modes | Yes [106] | Yes [107] | Partial: opt-out flag, no CMP mode [108] | ? | Partial: do-not-process flag [109] |
| priv.data_residency | Yes [2] | Paid [6] | Yes [7][8] | Yes [13] | Yes [16] |
| dep.self_host | Partial: hobby, feature-cut [1] | No [110] | No [9] | No [12] | No [17] |
| dep.storage_backend | Partial: ClickHouse SQL, OSS on one machine [80][1] | ? | ? | ? | Partial: GCP, engine unnamed [16] |
| eff.snippet_only_full_value | No [111] | No [112] | No [113] | Partial: web analysis, not replay [114] | No [115] |

## Sources

[1]: https://posthog.com/docs/self-host/open-source/disclaimer
[2]: https://posthog.com/docs/product-analytics/autocapture
[3]: https://posthog.com/docs/product-analytics/pricing
[4]: https://posthog.com/docs/product-analytics/group-analytics
[5]: https://amplitude.com/docs/pricing
[6]: https://amplitude.com/docs/admin/account-management/manage-orgs-projects
[7]: https://docs.mixpanel.com/docs/privacy/eu-residency
[8]: https://docs.mixpanel.com/docs/privacy/in-residency
[9]: https://docs.mixpanel.com/docs/pricing
[10]: https://docs.mixpanel.com/docs/featureflags
[11]: https://docs.mixpanel.com/docs/experiments
[12]: https://contentsquare.com/heap/
[13]: https://developers.heap.io/reference/server-side-apis-overview
[14]: https://help.heap.io/hc/en-us/articles/37272001023249-How-can-I-see-my-plan-type-and-how-many-Heap-sessions-I-ve-used
[15]: https://help.heap.io/hc/en-us/articles/44400722394897-Session-Replay-Summaries
[16]: https://support.pendo.io/hc/en-us/articles/22832528657179-Global-data-hosting
[17]: https://support.pendo.io/hc/en-us/articles/360038969692-Self-hosting-the-Pendo-Web-SDK
[18]: https://support.pendo.io/hc/en-us/articles/19433028909595-Activate-Session-Replay
[19]: https://posthog.com/docs/product-analytics/autocapture
[20]: https://amplitude.com/docs/data/autocapture
[21]: https://docs.mixpanel.com/docs/tracking-methods/autocapture
[22]: https://help.heap.io/hc/en-us/articles/37271985221137-Autocaptured-Data
[23]: https://support.pendo.io/hc/en-us/articles/23335876011803-Events-overview
[24]: https://amplitude.com/docs/sdks/analytics/browser/browser-sdk-2
[25]: https://help.heap.io/hc/en-us/articles/37271986464401-Using-Heap-With-Single-Page-Application-SPA-Websites
[26]: https://support.pendo.io/hc/en-us/articles/360031862272-Install-Pendo-on-a-single-page-web-application
[27]: https://posthog.com/docs/data/actions
[28]: https://amplitude.com/docs/data/visual-labeling
[29]: https://docs.mixpanel.com/docs/features/custom-events
[30]: https://help.heap.io/hc/en-us/articles/37271983537937-Events-overview
[31]: https://amplitude.com/docs/session-replay/analyze-frustration
[32]: https://support.pendo.io/hc/en-us/articles/49661810672923-Power-Intercom-Fin-to-act-proactively-based-on-frustration-signals-beta
[33]: https://posthog.com/docs/toolbar/heatmaps
[34]: https://help.heap.io/hc/en-us/articles/37271924217617-What-does-session-replay-capture
[35]: https://docs.mixpanel.com/docs/session-replay/heatmaps
[36]: https://support.pendo.io/hc/en-us/articles/360031950372-Feature-heatmap
[37]: https://posthog.com/docs/session-replay
[38]: https://amplitude.com/docs/session-replay
[39]: https://docs.mixpanel.com/docs/session-replay
[40]: https://support.pendo.io/hc/en-us/articles/20415707164059-Overview-of-Session-Replay
[41]: https://posthog.com/docs/session-replay/canvas-recording
[42]: https://posthog.com/docs/session-replay/iframes
[43]: https://amplitude.com/docs/sdks/session-replay/cross-origin-iframes
[44]: https://docs.mixpanel.com/docs/tracking-methods/sdks/javascript/javascript-replay
[45]: https://posthog.com/docs/session-replay/network-recording
[46]: https://amplitude.com/docs/session-replay/instrument-session-replay
[47]: https://support.pendo.io/hc/en-us/articles/39924347759131-Use-developer-tools-in-Session-Replay
[48]: https://posthog.com/docs/session-replay/console-log-recording
[49]: https://amplitude.com/docs/session-replay/inspect-replay-errors
[50]: https://posthog.com/docs/error-tracking/upload-source-maps
[51]: https://help.heap.io/hc/en-us/articles/37271927987729-Error-events-in-session-replay
[52]: https://posthog.com/docs/web-analytics/web-vitals
[53]: https://amplitude.com/docs/home
[54]: https://developers.heap.io/docs/overview
[55]: https://support.pendo.io/hc/en-us/articles/54417946834075-Configure-privacy-settings-for-mobile-replays
[56]: https://posthog.com/docs/session-replay/mobile
[57]: https://help.heap.io/hc/en-us/articles/37271885924369-Experience-Analytics-Extension-setup-guide
[58]: https://posthog.com/docs/distributed-tracing/start-here
[59]: https://posthog.com/docs/distributed-tracing/start-here
[60]: https://posthog.com/docs/product-analytics/identify
[61]: https://amplitude.com/docs/data/sources/instrument-track-unique-users
[62]: https://docs.mixpanel.com/docs/tracking-methods/id-management/identifying-users-simplified
[63]: https://help.heap.io/hc/en-us/articles/37271905356689-Can-I-merge-two-users-into-one-Identity
[64]: https://support.pendo.io/hc/en-us/articles/360032202751-Anonymous-visitors
[65]: https://amplitude.com/docs/analytics/account-level-reporting
[66]: https://docs.mixpanel.com/docs/data-structure/group-analytics
[67]: https://developers.heap.io/reference/add-account-properties
[68]: https://support.pendo.io/hc/en-us/articles/22172817933595-Understand-user-behavior-with-reports
[69]: https://posthog.com/docs/product-analytics/funnels
[70]: https://help.heap.io/hc/en-us/articles/37271972717073-Funnel-analysis-overview
[71]: https://support.pendo.io/hc/en-us/articles/360031863292-Funnels
[72]: https://help.heap.io/hc/en-us/articles/37271980341009-Retention-analysis-overview
[73]: https://help.heap.io/hc/en-us/articles/37271995564433-Journeys-overview
[74]: https://support.pendo.io/hc/en-us/articles/360049997812-Paths
[75]: https://help.heap.io/hc/en-us/articles/37271987605393-Segments-overview
[76]: https://posthog.com/docs/product-analytics/correlation
[77]: https://amplitude.com/docs/analytics/charts/funnel-analysis/funnel-analysis-identify-conversion-drivers
[78]: https://docs.mixpanel.com/docs/root-cause-analysis
[79]: https://help.heap.io/hc/en-us/articles/37271981644945-Influence-analysis-overview
[80]: https://posthog.com/docs/sql
[81]: https://amplitude.com/docs/data/warehouse-metric-calculations
[82]: https://docs.mixpanel.com/docs/reports/apps/jql
[83]: https://help.heap.io/hc/en-us/articles/37271926900241-Heap-Connect-Overview-Setup
[84]: https://support.pendo.io/hc/en-us/articles/18214274061595-Overview-of-Pendo-Data-Sync
[85]: https://posthog.com/docs/replay-vision/scanner-types
[86]: https://amplitude.com/docs/amplitude-ai/session-replay-agent
[87]: https://support.pendo.io/hc/en-us/articles/55262119277211-Summarize-replays-with-AI
[88]: https://posthog.com/docs/posthog-ai
[89]: https://amplitude.com/docs/amplitude-ai/session-replay-agent
[90]: https://docs.mixpanel.com/docs/mixpanel-agent
[91]: https://support.pendo.io/hc/en-us/articles/40921734730651-Signals-in-Pendo-and-Slack-beta
[92]: https://posthog.com/docs/alerts
[93]: https://docs.mixpanel.com/docs/features/alerts
[94]: https://posthog.com/docs/feature-flags
[95]: https://help.heap.io/hc/en-us/articles/42619571644433-LaunchDarkly-integration
[96]: https://support.pendo.io/hc/en-us/articles/360043325411-Optimizely-Full-Stack-Use-Pendo-Segments-in-Feature-Flags-and-Experimentation
[97]: https://support.pendo.io/hc/en-us/articles/360058895352-Run-guide-experiments-Legacy
[98]: https://help.heap.io/hc/en-us/articles/37271963895313-NPS-Overview
[99]: https://posthog.com/docs/data-warehouse
[100]: https://docs.mixpanel.com/docs/tracking-methods/warehouse-connectors
[101]: https://posthog.com/docs/cdp
[102]: https://posthog.com/docs/session-replay/privacy
[103]: https://docs.mixpanel.com/docs/session-replay/session-replay-privacy-controls
[104]: https://help.heap.io/hc/en-us/articles/37271961269393-How-do-I-prevent-session-replay-from-capturing-certain-data-such-as-passwords-and-credit-card-numbers
[105]: https://support.pendo.io/hc/en-us/articles/18049064847515-Session-Replay-privacy
[106]: https://posthog.com/docs/privacy/data-collection
[107]: https://amplitude.com/docs/data/privacy-and-consent-implementation
[108]: https://docs.mixpanel.com/docs/privacy/protecting-user-data
[109]: https://support.pendo.io/hc/en-us/articles/360031869612-General-Data-Protection-Regulation-GDPR
[110]: https://amplitude.com/docs/session-replay/session-replay-self-hosting
[111]: https://posthog.com/docs/web-analytics/installation/html-snippet
[112]: https://amplitude.com/docs/get-started/autocapture
[113]: https://docs.mixpanel.com/docs/quickstart/install-mixpanel
[114]: https://developers.heap.io/docs/web
[115]: https://support.pendo.io/hc/en-us/articles/21362607464987-Components-of-the-install-script

## Standouts

- **Heap defined events are the retroactive reference.** Autocapture stores every interaction from install, and a defined event is a label applied later: "every event is completely retroactive since Heap has been recording everything from day one" [30]. Changing the definition does not lose data [30]. Raw events stay queryable until labeled [116]: https://help.heap.io/hc/en-us/articles/37271996410001-What-is-a-raw-event. Snapshots add metadata Heap did not autocapture (search text, price, checkbox state) and are off until support enables them [117]: https://help.heap.io/hc/en-us/articles/37271984209297-Snapshots-overview. The limit is real: it is retroactive only back to install, and it is a virtual event over stored interactions, not a stored DOM.
- **PostHog Actions are the same idea on a narrower capture set.** An action matches autocapture, pageviews, or screen views and "also appl[ies] to past events" [27]. Web autocapture only fires for `a`, `button`, `form`, `input`, `select`, `textarea`, `label`, plus form submit/change and contenteditable [19], so a click on a plain `div` is absent unless you widen the allowlist. `$rageclick` fires at 3 clicks within 30px and 1s and ignores steppers and text selection by default [19]. Dead clicks are a project setting and billed as events; the heatmap still plots their coordinates for free [19].
- **PostHog Replay Vision is the deepest automatic session analysis.** A scanner is a prompt run over recordings. Types: monitor (yes/no), classifier, scorer (0–10 frustration from rage clicks, retries, dead-ends), summarizer, and experiment [85]. Results become queryable events; the wizard seeds breakage, frustration, and summary scanners with `npx @posthog/wizard replay-vision` [118]: https://posthog.com/docs/replay-vision/start-here. Canvas/WebGL recording is opt-in at a chosen FPS because canvas is outside DOM masking [41].
- **Amplitude frustration is a scored, cross-surface signal.** Rage clicks, dead clicks, error clicks, and thrash are detected in replay and usable as analysis events, not just replay filters [31]. The Session Replay agent summarizes a session and cites the events it used [86].
- **Mixpanel's zero-config replay extras.** Console logs are on by default; network capture, including headers and bodies, is off until SDK config [39]. Cross-origin iframes record only when both frames run the SDK with `record_allowed_iframe_origins` (web, SDK ≥ 2.77.0) [44]. AI playlist summaries are in public beta [39].
- **Pendo is the odd one out.** It stores raw events and lets you tag Pages and Features after the fact, and those tags apply retroactively [23], but untagged clicks never become analytics. Track Events are developer-sent and not retroactive [23]. Frustration (rage click, error click, U-turn) is real and exported to Intercom Fin in a beta integration [32]. Heatmaps only color tagged and suggested features over 30 days, web only [36].

## Developer effort

- **PostHog.** The snippet with `defaults` captures pageviews (including SPA `history_change`), pageleaves, clicks on interactive elements, submits, changes, rage clicks, exceptions, and web vitals [19][52][111]. Dead clicks, heatmap capture, console logs, network capture, and canvas recording are separate switches; header and body capture ship off [19][33][45][48][41]. Cross-origin iframes need the SDK and CSP on both sides [42]. `identify()` is required to merge anonymous and logged-in people and to follow a person across devices [60]. Source maps are an upload step, not automatic [50]. Groups need a paid add-on plus `group()` calls [4]. Replay Vision needs a scanner prompt [85].
- **Amplitude.** Default autocapture records sessions, page views, element clicks and changes, form interactions, and marketing attribution; remote config can change this without a release [20][112]. Visual labeling then names events from clicks already stored, and those labels are retroactive [28]. `identify` / user ID is required for cross-device merge [61]. Session replay is a separate SDK and init; network bodies and headers are off until configured and are masked [46]. Frustration signals come with replay [31]. Account-level reporting is a paid add-on [65]. EU residency is Enterprise [6].
- **Mixpanel.** The JS snippet's default autocapture collects pageviews, page scrolls, form interactions, element clicks/changes, dead clicks, and rage clicks [21][113]. Mobile autocapture adds screen views, clicks, dead clicks, and rage clicks, but screen views need a one-time navigation hook [21]. Replay turns on with `record_sessions_percent`; console is on, network recording and header/body capture are not [39][44]. Simplified ID Merge needs `identify()` plus one event after it, and `reset()` on logout [62]. Group Analytics is an add-on and needs a group key [66]. Warehouse import and pipeline export are paid [100][11].
- **Heap.** One web snippet captures pageviews, clicks, changes, and submits, and SPA `pushState` / `hashchange` pageviews, from that moment forward [22][25][114]. Defined events are UI work, not code [30]. `identify` is required to stitch users; merging two already-identified users is paid services, not self-serve [63]. Session replay, heatmaps, and error capture are a paid Experience Analytics extension you activate per site or app [15][57]. Input values are not captured; `disableTextCapture` also drops element text [104][114]. Server data is HTTP API calls, and only for identified users; EU data must go to `c.eu.heap-api.com` [13].
- **Pendo.** The install script must pass a Visitor ID and, for account analytics, an Account ID; anonymous tracking is a subscription switch some customers lack identity mapping for [26][64][115]. Page and Feature tags are created in the UI and apply retroactively; anything that is not a Page, Feature, or developer Track Event is invisible to analytics [23]. Replay is a paid add-on, activated per app, and you must choose a privacy level before it starts [18][105]. Console and network logs are web-only and off until enabled per app; bodies need extra configuration [47]. Mobile replay needs SDK ≥ 3.9.0 and a privacy mode [18][55]. Data Sync is export only [84].
