# Collection / CDP landscape — Snowplow, RudderStack, Segment, Jitsu

Checked 2026-10-19 against vendor docs and official source. These four products collect, validate, and route events. None of them is a product-analytics suite: trends, funnels, retention, paths, cohorts, replay, and heatmaps are absent unless noted. `No` means the official docs or current source expose no such capability. `?` means it could not be verified from a primary source read here.

RudderStack caveat: the public docs repository `rudderlabs/rudderstack-docs` was last committed 2026-01-22, while `rudder-server` and `rudder-sdk-js` were pushed 2026-10-19. Feature claims below are taken from that docs tree plus the current JS SDK source. The server README now points at a "RudderAI" product; no official page describing it was reachable from here, so AI cells stay `?`.

## Products

- **Snowplow** — Snowplow Analytics; active 2026. Pipeline components (collector, enrich, Iglu Server) are under the [Snowplow Limited Use License 1.1](https://docs.snowplow.io/limited-use-license-1.1/); Community Edition is explicitly non-production. Commercial: 14-day trial, a paid self-hosted pipeline "for previous open source users," and quote-based Snowplow Platform (BDP). Deployment: SaaS (Snowplow-hosted pipeline) or self-host on your AWS/GCP/Azure. Homepage: https://snowplow.io
- **RudderStack** — RudderStack, Inc.; active 2026 (`rudder-server` pushed 2026-10-19). Data plane is Elastic License 2.0 (no offering the software as a hosted service); JS SDK is MIT. Deployment: RudderStack Cloud (hosted control + data plane) or self-hosted data plane with a hosted control plane or Control Plane Lite. Pricing documented in-repo: Cloud Free (5 million events/month, 3 transformations), Pro, Enterprise. Homepage: https://www.rudderstack.com
- **Segment** — Twilio Segment; active 2026 (docs `dateModified` through 2026-07). Analytics.js (`@segment/analytics-next`) is open source; the pipeline is proprietary SaaS with no self-host. Connections Free ($0, 1,000 visitors/mo, 2 sources, 1 warehouse), Team (from $120/mo), Business (Unify, Protocols, consent, regional residency). Homepage: https://www.segment.com
- **Jitsu** — Jitsu Labs, Inc.; active 2026 (`jitsucom/jitsu` `newjitsu`, MIT, pushed 2026-10-19). Open-source Segment alternative: ingest, bulker (warehouse loader), rotor (functions), console, profile builder. Deployment: self-host (Helm chart) or Jitsu Cloud (`use.jitsu.com`, linked from the README; cloud pricing page was not readable). Homepage: https://jitsu.com

## Matrix

| Capability | Snowplow | RudderStack | Segment | Jitsu |
|---|---|---|---|---|
| cap.autocapture_clicks_inputs_forms | Partial: plugins, not default [1] | No [2] | Partial: helpers, not auto [3] | No [4] |
| cap.spa_pageviews | Partial: manual `trackPageView` [5] | Partial: manual `page()` [6] | Partial: manual `page()` [3] | Partial: snippet fires one `page()` [4] |
| cap.retroactive_virtual_events | No [7] | No [8] | No [9] | No [10] |
| cap.rage_dead_error_clicks | No [1] | No [2] | No [3] | No [4] |
| cap.scroll_depth | Partial: max offsets on pings [11] | No [2] | No [3] | No [4] |
| cap.heatmaps | No [7] | No [8] | No [9] | No [10] |
| cap.session_replay_dom | No [7] | No [8] | No [9] | No [10] |
| cap.replay_canvas_webgl | No [7] | No [8] | No [9] | No [10] |
| cap.replay_iframes_crossorigin | No [7] | No [8] | No [9] | No [10] |
| cap.network_capture_headers_bodies | No [12] | No [2] | No [3] | No [4] |
| cap.console_logs | No [12] | No [2] | No [3] | No [4] |
| cap.js_errors_sourcemaps | Partial: errors, no sourcemaps [13] | No [2] | No [3] | No [4] |
| cap.web_vitals_perf | Yes [14] | No [2] | No [3] | No [4] |
| cap.long_tasks_resources | No [14] | No [2] | No [3] | No [4] |
| cap.state_capture_redux | No [1] | No [2] | No [3] | No [4] |
| cap.mobile_sdks | Yes [15] | Yes [16] | Yes [17] | ? |
| cap.mobile_replay | No [15] | No [16] | No [17] | No [10] |
| cap.server_sdks | Yes [18] | Yes [16] | Yes [17] | Yes [19] |
| cap.backend_trace_correlation | No [18] | No [16] | No [17] | No [19] |
| id.anon_to_identified_merge | Partial: dbt session stitch [20] | Paid [21] | Paid [22] | Partial: cookie only, no graph [23] |
| id.cross_device | Partial: same login id [20] | Paid [21] | Paid [22] | No [23] |
| id.groups_accounts | No [20] | Yes [24] | Yes [25] | Yes [23] |
| an.trends | No [7] | No [8] | No [9] | No [10] |
| an.funnels | No [7] | No [8] | No [9] | No [10] |
| an.retention | No [7] | No [8] | No [9] | No [10] |
| an.paths_journeys | No [7] | No [8] | No [9] | No [10] |
| an.cohorts | No [7] | No [8] | Partial: Engage audiences [26] | No [10] |
| an.correlation_drivers | No [7] | No [8] | No [9] | No [10] |
| an.sql_access | Partial: SQL on your warehouse [27] | Partial: SQL on your warehouse [28] | Partial: warehouse sync, not a query UI [29] | Partial: SQL on your warehouse [30] |
| an.ai_session_summaries | No [7] | ? | No [9] | No [10] |
| an.ai_nl_query | No [7] | ? | No [9] | No [10] |
| an.frustration_scoring | No [7] | No [8] | No [9] | No [10] |
| an.anomaly_auto_insights | No [7] | No [8] | No [9] | No [10] |
| ops.feature_flags | No [7] | No [8] | No [9] | No [10] |
| ops.experiments | No [7] | No [8] | No [9] | No [10] |
| ops.surveys | No [7] | No [8] | No [9] | No [10] |
| ops.warehouse_import_export | Partial: load-out only [27] | Yes [31] | Yes [32] | Partial: load-out only [30] |
| ops.cdp_destinations | Partial: event forwarding, BDP only [33] | Yes [34] | Yes [35] | Partial: functions + device tags [36] |
| priv.default_masking | Partial: passwords skipped; else opt-in [37] | No [2] | No [3] | No [4] |
| priv.consent_modes | Partial: manual consent events [38] | Yes [39] | Paid [40] | Partial: category map, no CMP [23] |
| priv.data_residency | Partial: pipeline runs in your cloud [41] | Partial: VPC on Enterprise [42] | Paid [43] | Partial: self-host wherever you run it [44] |
| dep.self_host | Partial: CE non-production [41] | Yes [45] | No [46] | Yes [44] |
| dep.storage_backend | Partial: your warehouse/lake [27] | Partial: your warehouse [28] | Partial: your warehouse [29] | Partial: your warehouse, incl. ClickHouse [30] |
| eff.snippet_only_full_value | No [1] | No [6] | No [3] | No [4] |

## Sources

[1]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/button-click/ — button clicks automatic only after `enableButtonClickTracking`; https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/form-tracking/ — `change_form`/`submit_form`/`focus_form` only after `enableFormTracking`; https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/link-click/ — link clicks only after `enableLinkClickTracking`. No rage/dead clicks, no Redux state.

[2]: https://github.com/rudderlabs/rudder-sdk-js/tree/develop/packages/analytics-js-plugins/src (tree read 2026-10-19) — plugins are queues, storage encryption, Google linker, and OneTrust/Ketch/iubenda/custom consent managers. No autocapture, replay, heatmap, network, console, error, web-vitals, or state plugin. Docs API is identify/page/track/group/alias only: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/sources/event-streams/sdks/rudderstack-javascript-sdk/supported-api.mdx

[3]: https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/website/javascript/quickstart — snippet ends in a single `analytics.page()`; https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/website/javascript — `trackLink`/`trackForm` bind a handler to an element you pass, they do not scan the DOM. No network, console, error, vitals, or state capture.

[4]: https://github.com/jitsucom/jitsu/blob/newjitsu/libs/jitsu-js/src/browser.ts — snippet calls `jitsu.page()` once unless `initOnly`; no click/form/error listeners. SDK surface is page/track/identify/group: https://github.com/jitsucom/jitsu/blob/newjitsu/types/protocols/analytics.d.ts

[5]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/page-views/ — "Page view events must be manually tracked." SPA support is `preservePageViewIdForUrl` (`pathname`/`pathnameAndSearch`) plus `preserveOriginalReferrer` (v4.10); the app must still call `trackPageView()` on navigation.

[6]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/sources/event-streams/sdks/rudderstack-javascript-sdk/supported-api.mdx — `page` is an explicit call. No auto page-view or History API hook in the current plugin list [2].

[7]: https://docs.snowplow.io/docs/get-started/self-hosted/ and https://snowplow.io/pricing — product is a pipeline (trackers, enrichments, warehouse load, Signals on the paid platform). No exploration, replay, heatmaps, flags, experiments, or surveys are documented.

[8]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/get-started/cloud-vs-open-source.mdx — feature set is events, ETL, Reverse ETL, governance, transformations. No analytics, replay, flags, experiments, or surveys in the docs tree or the current JS SDK.

[9]: https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/website/javascript and https://www.twilio.com/docs/segment/unify — Connections collects and routes; Unify builds profiles. No session replay, heatmaps, funnels, trends, or flags.

[10]: https://github.com/jitsucom/jitsu/blob/newjitsu/README.md — "open-source event data platform… stream them to your data warehouse." Repo services are ingest, bulker, rotor, console, profiles, reverse-etl (Helm templates). No replay, heatmap, or analytics query service.

[11]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/activity-page-pings/ — page pings record max scroll offsets per interval after `enableActivityTracking`; v4.8 adds click/key/mouse-distance metrics. Not percentage scroll-depth milestones. Mobile scroll depth is a manual `ScrollChanged` event: https://docs.snowplow.io/docs/sources/mobile-trackers/tracking-events/screen-tracking/

[12]: https://docs.snowplow.io/docs/pipeline/enrichments/available-enrichments/ — HTTP header extractor pulls headers you name; it does not capture request/response bodies, and there is no console-log capture.

[13]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/errors/ — `enableErrorTracking` records unhandled exceptions as `application_error` (message, filename, line, column). No source-map upload or symbolication.

[14]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/web-vitals/ — WebVitalsPlugin (tracker ≥3.13) auto-sends LCP, FID, CLS via the web-vitals library once added. No long-task or resource-timing plugin on the plugin page.

[15]: https://docs.snowplow.io/docs/sources/mobile-trackers/ — native Android and iOS (also macOS, tvOS, watchOS). Screen views auto-tracked via swizzling / Activity callbacks; SwiftUI needs `.snowplowScreen()`. No mobile session replay.

[16]: https://github.com/rudderlabs/rudderstack-docs — SDK docs exist for Android, iOS (plus macOS/tvOS/watchOS), Flutter, React Native, and server SDKs Go, Java, Node, Python (paths under `docs/sources/event-streams/sdks/`). No replay docs.

[17]: https://www.twilio.com/docs/segment/privacy/consent-management/configure-consent-management — consent wrappers for Kotlin, Swift, and React Native; legacy iOS/Android must be migrated first. https://www.twilio.com/docs/segment/connections/storage/catalog/bigquery — "web, mobile, and third-party source data." No mobile replay.

[18]: https://docs.snowplow.io/docs/get-started/self-hosted/ — "web, mobile and server side SDKs." No trace-id / distributed-tracing correlation field is documented.

[19]: https://github.com/jitsucom/jitsu/blob/newjitsu/libs/jitsu-js/src/index.ts — same client runs in Node (`s2s` endpoints, custom `fetch`). No trace-correlation API in `analytics.d.ts`.

[20]: https://docs.snowplow.io/docs/modeling-your-data/modeling-your-data-with-dbt/package-features/identity-stitching/ — Unified Digital dbt package maps `domain_userid` to `atomic.user_id` (`stitched_user_id`) and backdates sessions after login. Cross-platform only when the same `user_id` is sent on web and mobile. Not a real-time identity graph; no group entity.

[21]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/features/identity-resolution.mdx — warehouse identity graph (`RUDDER_ID`) auto-merges `anonymousId`↔`userId` and `userId`↔`previousId`; cross-device worked example. Badge: Enterprise. Limited to BigQuery and Snowflake; `merge` API was entering maintenance in H1 2023.

[22]: https://www.twilio.com/docs/segment/unify — Unify (Business tier, included with Engage) merges anonymous and identified events across devices into one profile via external IDs. SDK itself only persists `anonymousId` until `identify`: https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/website/javascript/identity

[23]: https://github.com/jitsucom/jitsu/blob/newjitsu/types/protocols/analytics.d.ts — `anonymousId` cookie (optional httpOnly `idEndpoint` for ITP), `identify`, `group`, `reset`; `alias` is commented out. `privacy.consentCategories`, `ipPolicy` (`keep`/`remove`/`stripLastOctet`), `dontSend`, `disableUserIds`. No identity-graph merge and no cross-device resolution.

[24]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/sources/event-streams/sdks/rudderstack-javascript-sdk/supported-api.mdx — `group(groupId, traits)` is a standard call, warehouse-loaded with the event.

[25]: https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/website/javascript — `analytics.group(groupId, traits)` associates the user with an account; group traits are cached.

[26]: https://www.twilio.com/docs/segment/unify — Engage Audiences (requires Unify + Engage, Business) are activation audiences built from profiles, not product-analytics cohorts.

[27]: https://docs.snowplow.io/docs/destinations/warehouses-lakes/ — Snowflake, Databricks, BigQuery, Redshift, Iceberg, Delta Lake, all in your account. SQL access is whatever your warehouse gives you. No warehouse import / reverse ETL.

[28]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/destinations/warehouse-destinations/index.mdx — BigQuery, Snowflake, Redshift, PostgreSQL, ClickHouse, SQL Server, Databricks Delta, S3/GCS/Azure data lakes. Schema is auto-created. Querying is your warehouse's SQL.

[29]: https://www.twilio.com/docs/segment/connections/storage/catalog/bigquery — Segment loads events into a BigQuery dataset you own (also Postgres, Databricks, per the storage catalog). Segment de-duplicates in views, not base tables. There is no Segment-hosted SQL explorer.

[30]: https://github.com/jitsucom/jitsu/tree/newjitsu/bulker/bulkerlib/implementations/sql — first-party loaders for ClickHouse, BigQuery, Snowflake, Postgres, Redshift, MySQL, DuckDB, plus S3 and GCS file storage. Data lands in your database; Jitsu adds no query UI. No reverse-ETL import of warehouse tables into the event stream was found (a `reverse-etl` Helm service exists; its capability was not verified).

[31]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/get-started/cloud-vs-open-source.mdx — Cloud Extract (ETL) and Reverse ETL are Cloud features (1 source on Free, unlimited on Pro/Enterprise); absent from Open Source.

[32]: https://www.twilio.com/docs/segment/connections/reverse-etl/setup — Reverse ETL (listed on Connections pricing: 500k records/mo on Free). Warehouse export is the storage destinations [29].

[33]: https://snowplow.io/pricing — "Event Forwarding" is checked only on the trial and Snowplow Platform columns, not on the self-hosted pipeline. https://docs.snowplow.io/docs/destinations/forwarding-events/ — pre-built forwarding integrations (Amplitude, Braze, Bloomreach) on the managed platform.

[34]: https://github.com/rudderlabs/rudder-server — "expansive library of destination and warehouse integrations"; streaming destinations catalog in the docs repo (device mode and cloud mode).

[35]: https://www.twilio.com/en-us/products/connections/pricing — "700+ Integrations" on the Free plan; device-mode destinations load from the snippet.

[36]: https://github.com/jitsucom/jitsu/blob/newjitsu/bulker/ingest/destination_types.go — built-in device destinations are tag, GA4 tag, GTM, LogRocket, Microsoft Clarity, Hotjar. Arbitrary destinations go through user-written functions (`services/rotor`, `libs/functions`). Not a 700-connector catalog.

[37]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/form-tracking/ — password fields are never tracked; every other field value is captured unless you pass a denylist or `transform`. No default text/PII masking.

[38]: https://docs.snowplow.io/docs/sources/web-trackers/tracking-events/consent-gdpr/ — Enhanced Consent events (`trackConsentAllow/Selected/Deny/...`) are manual. https://docs.snowplow.io/docs/sources/web-trackers/anonymous-tracking/ — `anonymousTracking` can drop client ids, and `withServerAnonymisation` stops the collector setting `network_userid` and capturing IP. There is no CMP integration that gates events.

[39]: https://github.com/rudderlabs/rudder-sdk-js/tree/develop/packages/analytics-js-plugins/src — OneTrust, Ketch, iubenda, and custom consent manager plugins ship in the SDK and block device-mode destination loading.

[40]: https://www.twilio.com/docs/segment/privacy/consent-management/configure-consent-management — Consent Management is Business tier. OneTrust wrapper auto-populates the consent object; TrustArc and Ketch have web wrappers; other CMPs need a wrapper you build. Unmapped destinations receive all events.

[41]: https://docs.snowplow.io/docs/get-started/self-hosted/ — Terraform deploys the pipeline on your AWS, GCP, or Azure, so data stays in your account. Community Edition "must not be deployed in production"; production self-host is the paid license (https://snowplow.io/pricing).

[42]: https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/get-started/cloud-vs-open-source.mdx — "VPC deployment" is an Enterprise feature. Open-source data plane runs wherever you install it.

[43]: https://www.twilio.com/docs/segment/guides/regional-segment — EU or US residency is Business tier, with separate ingestion endpoints and EU workspaces. https://www.twilio.com/en-us/pricing/customer-data — Regional Segment listed as a paid CDP capability.

[44]: https://github.com/jitsucom/jitsu/blob/newjitsu/README.md — MIT, self-hosting guide linked; Helm chart deploys ingest, bulker, rotor, console, profiles into your cluster. Residency equals where you run it.

[45]: https://github.com/rudderlabs/rudder-server/blob/master/LICENSE.md — Elastic License 2.0; https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/get-started/rudderstack-open-source/index.mdx — self-hosted data plane plus hosted control plane or Control Plane Lite. Control Plane Lite drops Transformations and Live Events.

[46]: https://www.twilio.com/en-us/products/connections/pricing and https://www.twilio.com/docs/segment — SaaS only. No self-host offering is documented; the only regional choice is the Business-tier residency option [43].

## Standouts

- **Snowplow Iglu schema registry.** Every event is self-describing JSON validated against a versioned JSON Schema resolved at enrichment time. Self-host runs Iglu Server (Postgres-backed, vendor-scoped API keys, upload-time validation, superseded versions); BDP customers use Event Studio instead. Failed events are separated rather than loaded. This is the strictest collection-time contract of the four. https://docs.snowplow.io/docs/api-reference/iglu/iglu-repositories/iglu-server
- **Snowplow enrichment pipeline.** One ordered, single-instance chain adds entities the SDK never saw: IAB spider list, YAUAA user-agent, agent classification (AI crawlers by operator and purpose), MaxMind IP lookup, ASN bot lists, a consolidated bot-detection entity, campaign attribution, referrer parsing, cookie and header extraction, event fingerprinting, IP anonymization, PII pseudonymization, plus custom JavaScript, SQL, and HTTP API enrichments. https://docs.snowplow.io/docs/pipeline/enrichments/available-enrichments/
- **Snowplow's plugin-gated automatic capture is the deepest of the four, and still not snippet-only.** Link clicks (href, id, classes, target, optional innerHTML), button clicks, form change/submit/focus (password fields excluded, per-field `transform`), web vitals (LCP/FID/CLS on page hide), unhandled JS exceptions, and page pings with max scroll offsets plus per-interval click/key/mouse metrics. Each is a separate `addPlugin` + `enable*` call. https://docs.snowplow.io/docs/sources/web-trackers/plugins
- **Snowplow mobile screen engagement.** Screen views are automatic on UIKit (method swizzling) and Android Activities; screen-engagement (v6+) records foreground and background time and attaches a `screen_summary` on screen end. List-item and pixel scroll depth still need manual `ListItemView` / `ScrollChanged` events, or the SwiftUI `snowplowListItem` modifier. https://docs.snowplow.io/docs/sources/mobile-trackers/tracking-events/screen-tracking/
- **Snowplow identity stitching is warehouse-side and backdating.** The Unified dbt package keeps a user-mapping table and a post-hook rewrites `stitched_user_id` on prior sessions once `user_id` appears — so pre-login behavior joins the logged-in user. It deliberately takes the latest id when several share a cookie, and tells you to clear cookies on logout. https://docs.snowplow.io/docs/modeling-your-data/modeling-your-data-with-dbt/package-features/identity-stitching/
- **Jitsu is the only one that loads ClickHouse as a first-party destination** (alongside BigQuery, Snowflake, Postgres, Redshift, MySQL, DuckDB, S3, GCS), which matches a ClickHouse-backed product directly. https://github.com/jitsucom/jitsu/blob/newjitsu/bulker/bulkerlib/implementations/sql/clickhouse.go
- **Jitsu profile builder.** User-written functions (`(events, user) => traits`) run in an isolated Deno worker over a user's events and write a traits table — programmable profiles, not a fixed identity graph. https://github.com/jitsucom/jitsu/blob/newjitsu/services/rotor/src/lib/profile-worker.ts
- **Segment Unify is the strongest real-time identity resolution**, merging anonymous and known ids across devices and sources into one profile with configurable identifier priority, value limits, and blocked values — but only on Business tier. https://www.twilio.com/docs/segment/unify/identity-resolution/identity-resolution-onboarding
- **Segment Protocols is the managed equivalent of Iglu**: a Tracking Plan applied to sources, violation reports, blocking with quarantine of non-conforming events, and rename transformations that don't touch code. Business-tier add-on. https://www.twilio.com/docs/segment/protocols
- **RudderStack identity graph lives in your warehouse** (`RUDDER_ID` over BigQuery or Snowflake, auto-merge of anonymous↔user and alias pairs) rather than in the vendor account. Enterprise, and the docs flag the `merge` API as entering maintenance. https://github.com/rudderlabs/rudderstack-docs/blob/main/docs/features/identity-resolution.mdx

## Developer effort

- **Snowplow** — Far more than a snippet. Initialize the tracker, call `trackPageView()` (including on every SPA navigation), and separately `addPlugin` + `enable*` for link clicks, button clicks, form tracking, web vitals, error tracking, and activity pings. Design Iglu schemas for custom events and register them before they will validate. Call `setUserId` for stitching to work. Consent is manual (`trackConsent*` or toggling `anonymousTracking`). Mobile: add the SDK; screen views are the one thing that is on by default. Then run the dbt package for sessions, users, and stitching. No source-map upload exists.
- **RudderStack** — Paste the snippet, then call `page`, `track`, `identify`, and `group` yourself; nothing automatic is captured. Add a consent-manager plugin if you need gating. Identity resolution is an Enterprise toggle on BigQuery/Snowflake, not code. Tracking plans (Enterprise) are a spreadsheet/API you maintain. Open-source deploy means running the data plane yourself and either using their hosted control plane or losing transformations and live events.
- **Segment** — Snippet gives one page view. Everything else is `track`/`identify`/`group` you write; `trackLink`/`trackForm` still need the element passed in. Identify should be server-rendered into every logged-in page. Consent requires a CMP plus wrapper and category mapping (Business). Protocols tracking plans, Unify identity rules, and warehouse sync are workspace configuration, not code — and the valuable parts are paid.
- **Jitsu** — Snippet auto-sends a single page view; clicks, forms, and errors are not captured, so every behavior is a `track` call. Call `identify` for known users and `group` for accounts. Set `privacy.consentCategories` yourself — there is no CMP integration. Point a destination at a warehouse you run (ClickHouse included). Profiles require writing a function. No source maps, no replay config, no network-body config, because none of that exists.
