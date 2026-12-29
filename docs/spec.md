# Turmeric — Design

Status: design, not built. Consolidates decisions made 2026-10-19; rationale and superseded alternatives are in [`decisions.md`](decisions.md). Research backing every capability choice is in [`research/`](research/README.md) and the gap sweep in [`research/gaps/`](research/gaps/README.md). Claims marked `[INFERENCE]` are designs not taken from any surveyed product and not yet prototyped.

## 1. Summary

Turmeric is a self-hosted, multi-tenant product analytics and session intelligence platform for the web. Its thesis is **the deepest instrumentation with the least developer involvement**: a reverse-proxy edge module injects the SDK into any app, including third-party apps whose code you don't control, and identifies users from the auth proxy. It captures every interaction, the full replay, network, console, errors and performance data, unsampled. Everything lands in ClickHouse beside the backend OTel traces, so a frustrated click joins to the backend span that caused it.

## 2. Goals and non-goals

### Goals (v1)

1. Zero-touch capture: no app code change for proxied apps; one snippet for others.
2. Capture depth beyond every surveyed product: any-element autocapture, full frustration signal set, unsampled replay with network bodies, vitals attribution, LoAF, JS profiling.
3. Click-to-root-cause through backend OTel traces in the same ClickHouse.
4. Multi-tenant from day one (org → project), with isolation enforced in ingest, the query compiler, and ClickHouse row policies.
5. Full IaC: every resource is a declarative API object with an OpenTofu provider.
6. A full exploration UI in v1 (§12), with one query compiler behind the UI, API, MCP, alerts and agents.
7. An AI layer: scanners, scouts and signals, with execution delegated to daimyo where available.
8. A small footprint: one Rust binary (three roles), Postgres, its own NATS, plus the existing ClickHouse and object storage.

### Non-goals

Feature flags, experiments (exposure events are accepted and usable as breakdowns), surveys, in-app guides, data warehouse import and reverse ETL, CDP destinations, revenue and marketing analytics, logs/metrics/LLM observability (Turmeric joins to the OTel stack instead of rebuilding it), messaging, mobile and server SDKs, co-browsing, test generation and automated fixes (consumers of the repro bundle, §13), and live view (deferred).

## 3. Architecture

```mermaid
flowchart LR
  subgraph Browser
    SDK["turmeric SDK (TS)<br/>autocapture · rrweb · network/console/errors<br/>vitals+LoAF · frustration worker · IndexedDB outbox"]
  end
  subgraph Edge["Public path"]
    CF["Cloudflare (*.shdr.ch proxied)"]
    LINK["public gateway Caddy<br/>CF-only · CrowdSec"]
  end
  subgraph Home
    HC["home gateway Caddy<br/>+ turmeric module (Go)<br/>inject · consent gate · identity · token · traceparent · remote config"]
    APP["apps (own + third-party)"]
    subgraph K8s["k8s ns turmeric"]
      ING["turmeric ingest (Rust)"]
      NATS[("NATS JetStream<br/>own cluster, R3")]
      WRK["turmeric worker (Rust)"]
      API["turmeric api (Rust)<br/>control plane · query API · MCP · UI"]
      PG[("Postgres (CNPG)")]
    end
    CH[("ClickHouse<br/>turmeric.* + otel.*")]
    S3[("Ceph RGW")]
    OTEL["OTel collector"]
    DM["daimyo (optional)"]
  end
  S7["external apps / CF Workers"] --> CF
  SDK --> CF --> LINK --> HC
  HC --> APP
  HC -- "/_turmeric/*" --> ING
  APP -- spans --> OTEL --> CH
  ING -- replay chunks --> S3
  ING -- "PubAck R3" --> NATS
  NATS --> WRK
  WRK --> CH
  WRK --> S3
  API --> CH
  API --> PG
  API --> S3
  WRK <-- "webhook / MCP / task tokens" --> DM
```

## 4. Components and languages

| Component | Language | Notes |
|---|---|---|
| Browser SDK `@turmeric/browser` | TypeScript | Core plus a lazy-loaded recorder chunk plus a web worker |
| UI | TypeScript, SvelteKit (`adapter-static`), Tailwind, ECharts, `rrweb-player` | Embedded in the binary and served at `/app` |
| `turmeric` binary: roles `token`, `ingest`, `api`, `bootstrap`, `migrate`, `worker` | Rust (axum, sqlx, `clickhouse` crate, `rmcp`) | One image |
| Caddy module `edge/caddy` | Go (required by Caddy) | Thin: no business logic |
| Cloudflare helper `edge/cloudflare` | TypeScript | Token minting and the `/_turmeric/*` proxy for apps hosted on Workers |
| OpenTofu provider `terraform-provider-turmeric` | Go (official plugin framework) | Client generated from `spec/openapi.json` |

## 5. Capture (SDK)

| Area | Design | Reference |
|---|---|---|
| Autocapture | One capture-phase document listener for click, change, submit, copy, cut and paste on **any element**. Element chain with nth-child and attributes, direct text only, fail-closed sensitive filter, `data-*-capture-attribute` bags | posthog-js (pattern); Heap/FullStory (scope) |
| Naming | `data-turmeric-name` > label > aria-label > placeholder > inner text | Datadog |
| Navigation | SPA route changes, pageview, pageleave with **scroll depth** | PostHog |
| Frustration (worker) | Rage (with stepper, nav and text-selection suppression), dead, slow (3 s), error click, mouse thrash, excessive scroll, hover thrash, field thrash, zero-click page, inactivity >10 s, back-and-forth loop, API error within 2 s of a click; per pageview, page-group and session score | PostHog, OpenReplay, Sentry, Contentsquare |
| Replay | rrweb: checkouts plus mutations, shadow DOM, cross-origin iframes (postMessage), canvas off by default with region masks (null means skip the frame), inlined stylesheets, lazy recorder, worker gzip, ad-block flag | rrweb, posthog-js, OpenReplay |
| Network | fetch/XHR patch, SDK's own traffic excluded, bodies on for same-origin (cap ~150 KB), per-request redact callback, resource timing | LogRocket, Sentry, posthog-js |
| Console / errors | Patch console once, call through, cap args; `onerror` / `unhandledrejection`; parse client-side, symbolicate server-side | Faro, Sentry, OpenReplay |
| Performance | web-vitals attribution build (LCP/INP/CLS/TTFB/FCP sub-parts), LoAF with script attribution, RAF jank fallback, JS self-profiling (Chromium, header from the edge) | web-vitals, Faro, OpenReplay, Datadog/Sentry |
| Trace link | W3C `traceparent` on same-origin requests (allowlist for others), paused when the session is unsampled. One trace-ID encoding across all writers. | Faro, Datadog |
| Sessions | 30 min idle, 24 h max, bfcache rule, identity cookie set by the edge (ITP), cookieless mode until consent | posthog-js, OpenReplay, Snowplow |
| Clock | Every batch carries `sent_at`; ingest corrects skew | PostHog |
| Delivery | HTTP batches (~3 s), gzip, beacon / keepalive within 80% of the 64 KiB budget, bounded IndexedDB outbox, backoff, `before_send`, client rate cap. **No websockets.** | posthog-js, Faro |
| Defaults | **Unsampled.** Sampling is a per-project opt-in via remote config (session-hash, ring-buffer conditional recording). | Decision D10 |

### SDK multichannel delivery

Internal capture producers import `enqueueNetwork(NetworkRecord)`,
`enqueueError(ErrorRecord)` or `enqueueVital(VitalRecord)` from
`sdk/browser/src/diagnostics.ts` after `init`. Producers supply the capture-time
session, identity, UUID and timestamp; these entry points apply the client rate
cap, session sampling and channel-specific redaction before queueing. They do
not start capture or override consent: producers must honor their feature gate.
`before_send` remains Event-only. `before_send_network`, `before_send_errors`
and `before_send_vitals` receive their typed, redacted records and return a
replacement or `null` to drop; callbacks must not reintroduce sensitive data.

Delivery cuts at 50 total records or a session change, including diagnostic-only
sessions. All channel arrays survive destination-scoped IndexedDB retries with
the same batch ID.

Ordinary delivery splits a batch into pieces of at most 500,000 UTF-8 JSON
bytes and at most 500 records per channel. A single record is always one piece,
also when it is larger. A batch that stays whole keeps its batch ID. Each piece
of a split batch gets a fresh ID, which it keeps across retries. The outbox
saves all pieces in one transaction before the first send. Pieces are sent in
order, and a piece that must be retried holds back the later ones. An HTTP
status never causes a split.

Replay splits a saved batch only if ingest cannot have stored any of it: a
channel has over 500 records, the JSON is over 4,194,304 bytes, or the body as
sent (gzipped when gzip is on) is over 524,288 bytes. Otherwise replay sends
the batch unchanged under its original ID, so ingest can deduplicate it. The
outbox replaces the old entry with the pieces only while the old entry is still
there, so of two concurrent replays only one sends them.

Unload partitions every channel without duplicating rows. Every piece of a
multi-piece unload split gets a fresh ID. Each unload piece is at most 52,428
UTF-8 JSON bytes. Keepalive requests share that
in-flight budget; deferred pieces and indivisible oversized records remain in
the bounded outbox for ordinary delivery. Recorder transport is separate.

### SDK network capture and trace link

`features.network` installs fetch/XHR instrumentation and resource timing;
`features.networkBodies` additionally permits same-origin text-like bodies.
Cookieless mode installs no network instrumentation. The patch is shared across
ESM and IIFE bundles via a global symbol; subsequent initialization updates its
policy instead of wrapping again. SDK `/_turmeric/` traffic and the configured
renewal URL are excluded before capture or trace propagation.
Relative request URLs use the effective document base (`document.baseURI`),
including cross-origin `<base href>` values. XHR retains that resolved URL at
`open()` so subsequent base changes cannot alter body or trace policy.

Bodies retain at most 153,600 UTF-8 bytes, with `original_size` counting the
complete stream and `truncated` marking the retained prefix. Fetch responses
are read through `clone()`; application responses and promises are returned
unchanged. Binary, form-data and request streams are not inspected. Resource
timing phases merge into matching recent fetch/XHR records where available.

`redact_network(record)` receives the redacted request record and returns a
replacement or `null`; `before_send_network` runs next. Both are followed by
the non-overridable header/body/URL redaction floor. Capture and callback
failures cannot throw into application requests. `before_send` remains Event-only.

Same-origin HTTP requests carry W3C `traceparent`; `traceOrigins: string[]`
adds exact cross-origin origins (the API must allow the header through CORS).
Unsampled sessions and `no-cors` fetches do not receive generated trace headers.
Existing application trace headers are preserved. Trace IDs use 32 lowercase
hex characters and span IDs use 16, matching event properties. The initial
pageview reuses valid edge `<meta name="traceparent">` IDs; SPA views do not
reuse the document span.

Network capture increased the historical full-graph ESM gzip baseline from 9,985
to 12,299 bytes (+2,314 bytes).


### SDK classic asset extension

`sdk/browser/scripts/build.ts` cleans dist and builds standalone classic leaf
bundles before the entry. Each filename is the first 16 lowercase SHA-256 hex
digits of its final bytes plus `.js`. The entry embeds those final addresses;
its own address therefore changes when any lazy dependency changes. There are
no runtime module imports or shared chunks in the classic graph. Profiling is
part of the lazy vitals leaf. ESM consumers retain native lazy imports in
`turmeric.js`; `turmeric.iife.js` remains the manual classic entry alias.

To add a lazy asset: extend `AssetId` and the build's leaf list, register the
leaf's exports at `Symbol.for("turmeric.asset.<id>")`, add the native import
branch in `load.ts`, and call `loadAsset` only behind effective consent and
cookieless policy. `load.classic.ts` captures `currentScript.src` and `.nonce`
synchronously, deduplicates concurrent loads, and resolves URLs against that
script, never the document or its base element. A rejected optional load must
not disable core capture. Do not add replay recording or uploads through this API
without the replay consent and privacy contract.

The ingest build embeds only `dist/classic`, populated from current manifest
outputs. Run the SDK build before compiling release Rust artifacts. Browser
route coverage lives in `e2e/tests/assets.spec.ts`; the service-independent
`sdk-assets` example mounts the same production router, not a second server
implementation. Graph budgets and real-service delivery remain e2e gates.

`bun run size` traverses emitted JavaScript, not catalog URL strings. Startup
is every module reachable from the injected entry or `turmeric.js`, including
side effects and transitive imports, deduplicated once. Dynamic imports and
their exclusive transitive modules are performance-only; rrweb is absent.
Repeated builds clear stale dist outputs, and only current manifest outputs
are embedded or served.

The verified injected startup graph is 16,688 gzip bytes, cap 18,357 (10%).
Its lazy performance leaves are 16,422 gzip bytes. The full static ESM startup
graph is 17,005 gzip bytes, cap 18,706 (10%), with 12,077 gzip bytes of
performance-only modules. Relative to the pre-standalone-cutover ESM graph
(16,933 startup / 12,042 performance), this is +72 / +35 bytes and stays inside
the existing allowance. The earlier 7,448 / 11,875 figures were WIP string
estimates, not deployment measurements.

### SDK console and error capture

`features.console` captures `console.{log,info,warn,error,debug}`;
`features.errors` captures `error` events and `unhandledrejection`. Cookieless
mode installs neither. Each method calls through with the original arguments
and returns its original value; the patch is installed once per console across
ESM and IIFE bundles and is driven by a replaceable policy, so a later
initialization neither wraps nor duplicates listeners. Capture failures are
swallowed and cannot throw into application logging or error handling.

Arguments are capped at 8 entries (an overflow marker names the remainder),
1,000 characters each and four levels of nesting; serialization handles cycles,
`Error` values, DOM nodes, dates, sets and maps. Records carry the level and
the page URL. `error` events record the parsed stack and constructor name, with
`filename`/line/column as the fallback when no stack parses; thrown non-Errors
and rejection reasons that are not `Error` are serialized safely. Stacks parse
client-side from V8, SpiderMonkey and JSC text into frames; symbolication stays
server-side. Resource load failures are skipped, not recorded as exceptions:
they do not bubble to the window and belong to network capture. `release` comes
from bootstrap.

The shared redaction floor applies to messages and arguments before egress, so
`before_send_errors` sees already-redacted records. Nested string values retain
JSON quoting so structured OAuth credentials pass through the same redaction
rules as JSON text. Serialized arguments are redacted before length truncation,
so the cap cannot remove a credential's closing quote before it is matched.
Programmatic cookieless initialization also disables both producers, regardless
of diagnostic feature defaults.
Identical records within 1 s coalesce into one pending record whose `count`
grows, with the winner keeping its UUID; that count crosses the wire in the
`errors[].count` field. At most 200 records are queued per page; later records
are dropped. Pending coalesced records drain on the periodic flush, `flush()`,
session reset and page exit, so a lone record waits at most one flush interval.
`onError(listener)` is the internal hook for error-click detection: it observes
every captured occurrence with the delivered UUID and its own capture time,
including coalesced and page-capped ones.

Console and error capture increased the historical full-graph ESM gzip baseline
from 12,299 to 14,646 bytes (+2,347 bytes).


## 6. Edge

### 6.1 Caddy module (`turmeric { … }` directive)

| Function | Detail |
|---|---|
| Inject SDK | 2xx `GET` `text/html` only. Streaming insert after `<head>`. Handles upstream compression and Content-Length. Reuses the CSP nonce or adds a hash. Idempotent marker; skips `HEAD`, `206` and upgrades. |
| Consent gate | Consent categories (analytics / replay / network) decide what is injected and enabled; cookieless until analytics consent |
| Identity | Reads the configured auth headers (e.g. `X-Auth-Request-User`/`Email` from `forward_auth`) into the injected config; ingest takes identity from the token, never the payload |
| Token | Short-lived HMAC: `project`, `origin`, `session_id`, `user?`, `iat`/`exp`, `kid`. Renewal at `/_turmeric/renew` (behind `forward_auth` on gated apps). Test vectors in `spec/token-vectors.json`. |
| Release stamp | Injected release/version per configured source |
| Trace | `<meta name="traceparent">` for the document request |
| Remote config | A signed per-project SDK config document, cached |
| Headers | `Document-Policy: js-profiling` when profiling is enabled |
| Server-side pageviews | Access-log records forwarded as events (AI agents and scrapers that never run JS) |
| Credentials | An edge credential scoped to projects; signing keys fetched and cached, so key rotation needs no reload |

### 6.2 Ingest endpoints

- Same-origin `/_turmeric/*` on every proxied host (no CORS, fewer ad-block hits).
- Public `t.shdr.ch` for external apps, inheriting the `*.shdr.ch` Cloudflare-only route (`public_gateway_stack/caddy/Caddyfile.j2:115-128`), CrowdSec IP reputation, and an **AppSec body-inspection exemption** (replay HTML would trip CRS). Neutral path names.

## 7. Ingest and transport

1. Verify the token (kid → project key), Origin, and caps (raw size, decompressed size, batch count, JSON depth, timeouts).

Ingest uses the unverified token `project` (the control plane's
`ch_project_id`) only to resolve a project; MAC verification uses only that
project's key ring. Project ids outside `^[a-z0-9_-]{1,64}$` cannot name a
row and are answered without a lookup. Origins and keys share a bounded,
per-process cache entry with a 60-second TTL, including negative entries for
unknown projects. Negative entries live in a separate bounded map, so
unauthenticated junk lookups cannot evict a cached project; concurrent misses
for one project share a single-flight lookup that runs to completion even when
the request that started it disconnects, and at most eight concurrent database
misses run at once. Each map's expiry index holds one record per live entry,
so its metadata is at most that map's capacity and does not grow when the same
key is refreshed or moves between the positive and negative maps. The cache
lock is taken only for a hit's constant-time read and for an insert or
removal's logarithmic index update, never
across a database round trip, so a stalled lookup cannot delay a cache hit. A
miss that cannot acquire one of those eight permits within 500 ms returns 503
without delaying cache hits; that timeout bounds permit admission, not the
database lookup itself, for which no repository-configured deadline exists. A
successful cold lookup performs three sequential queries — project id, origins
and signing keys — while an unknown well-formed id performs one, and both
kinds of miss share the same eight permits. A warm cache entry does not keep
an entire ingest request off Postgres: quota refresh uses the same control
pool. These are current boundaries, not a throughput promise and not a fix for
shared-pool starvation. Rotation
retains previous keys; explicit revocation deletes an inactive key. New keys,
revocations, origin edits and newly created projects propagate within 60 seconds
plus the next lookup's database latency; expired entries are not served on a
database failure (503). Malformed tokens (including invalid signature encoding),
unknown project, unknown kid and bad MAC all return the same 401 `bad_signature`
response without project-specific CORS headers. No
token, key or project lookup input is logged. The control plane is required:
a deployment cannot configure a static project, signing key or origin list.

The edge caches the fetched signing-key snapshot. If a refresh fails, it keeps
serving the last snapshot for up to 600 seconds past freshness, so an edge
during a rotation outage can mint with the rotated-away key until the next
successful fetch. This stale-key window is an accepted risk (A-19 in the
security audit); ingest still verifies the previous key until it is explicitly
revoked, so the stale edge does not widen acceptance beyond that revocation
window.

2. Correct clock skew, normalize, enrich (UA, geo from `CF-IPCountry`, bot taxonomy inputs), apply the per-channel PII redaction floor, apply ingestion filters (dry-run support). `batch_id` must be a UUID (`format: uuid` in the wire schema); anything else is refused `400 malformed_batch` before quota, so a non-SDK client cannot lose warnings or a quota rejection to an unusable id.
3. Replay chunks go to RGW (per-session encryption key, content-addressed assets); the index record goes to NATS.
4. Split each accepted batch into non-empty channels and publish to NATS JetStream `TURMERIC_INGEST` with `Nats-Msg-Id` = `<project_id>:<batch_id>:<channel>:v2` - the warnings scheme plus a namespace marker, because the stream is shared across projects and its duplicate window is stream-wide: without the project, two projects reusing a batch id would silently drop the second channel. The trailing `:v2` keeps every scoped id disjoint from the pre-scoping namespace: a pre-scoping id is any visible-ASCII batch id (colons included) followed by `:<channel>`, so it always ends in a channel name and can never equal `<project_id>:<batch_id>:<channel>:v2`. A historical channel id therefore cannot occupy a scoped id. A duplicate ack on a scoped publish is success only when it names this channel's own message on this subject: a marker's claim under the same id proves nothing and is a retryable 503, never an acknowledgement of data the server did not store. `batch_id` is the canonical lowercase hyphenated UUID, so the equivalent spellings `parse_str` accepts (uppercase, 32-hex, braced, URN) are one batch for quota admission and for the scoped id. Before scoping, a channel was stored under `<batch_id>:<channel>` in the spelling the client sent. While the stream's current duplicate window has not elapsed since this process started - the window is re-read from the shared stream, so another role converging it to a larger value extends the probe - a channel this process has not yet acknowledged is first probed under the pre-scoping ids of the spellings a client actually sent: this request's spelling, and the spelling the acceptance was admitted under when one is retained, deduplicated, so at most two. Only those spellings are probed, and only when they carry no colon. A marker id is `<spelling>:<channel>`, and a spelling that carries a colon can equal another project's message id: `urn:uuid:<V>:events` is exactly the warning id of project `urn`, batch `V`, channel `events`, reason `events_rejected`, and `urn` is a legal project id (`^[a-z0-9_-]{1,64}$`). `parse_str` accepts that URN, so a request spelling with a colon is not probed, and a colon-free marker has fewer segments than a warning id and never the `warnings` segment. A braced spelling carries no colon, so it is probed. The other UUID forms are not guessed. A pre-upgrade channel was stored under the spelling its own request carried, and the SDK retries that batch verbatim, so the request spelling finds it; guessing the canonical and uppercase forms would store a marker per channel for every fresh batch, and a marker lives for the stream's max age rather than the probe window. A retry that changes spelling is found through the admitted spelling, which the first request stored. The probe publishes a marker carrying the id to `turmeric.ingest.<project_id>.migration`, a subject no consumer reads; the marker is stored only when no message in the window holds that id. A duplicate ack names the message that holds it. When that message is this channel (same subject and id), the channel is stored, and the scoped id is claimed by a marker on the same subject, so every later publish of the scoped id is a duplicate, in any spelling and in any process. Otherwise the channel is published under the scoped id. Either way the probed id is claimed for the rest of the window. The pre-scoping probe reads only the message a duplicate ack names, never the subject: a last-message read would return a stored payload that a client can size to `max_payload`, paid by every accepted channel. The scoped id is looked up without publishing anything: the last message on the channel's subject, read only for an oversize channel of an unpublished acceptance, proves the channel stored when it carries that id, so a channel an earlier attempt stored under it counts as stored even when this attempt's serialization has grown past the NATS cap, and an id nothing holds stays free for a fitting delivery of the same batch. A retained acceptance published in full, meaning every channel is held under its scoped id, is not probed for dedupe again. Markers are therefore stored at most once per channel and probed spelling: at most two per charged first admission, per retained unpublished acceptance, and per eviction replay. Two residual costs are accepted. A retry after an eviction reads the pre-scoping message its duplicate ack names, up to `max_payload`, on each replay while that id is inside the window (channels stored before the scoped deploy, for the first window after it). A pre-scoping copy stored under a spelling outside the probed set is not found after an eviction or a restart: that covers a retry that changes spelling when the admitted spelling was not retained, and a colon-bearing spelling, which is not probed because its marker can name another project's warning id. SDK clients send canonical UUIDs and retry them verbatim, so only non-SDK clients are affected, and the result is a duplicate copy, metered as usage, not lost data. The degradation ladder checks each projection's size before it reserves, and that check stores nothing: a body-bearing channel that does not fit can still fit once its body is stripped, and a console channel the same way once it is dropped, so the check must not refuse a batch the ladder can make publishable and must not claim a scoped id the stripped projection will publish under. Only the projection the ladder settles on, and only when that decision is an acceptance, is probed: under those spellings with a claiming marker, and under its scoped id with a read that stores nothing. A stored copy is landed and skipped, and a pre-scoping copy's scoped id is claimed so no later publish stores a second copy. A channel that must be published and cannot fit refuses the request `413 payload_too_large` before any reservation. A rejection publishes nothing, so its retry is never a 413 for size: the retained decision and its 429 stand even when a later attempt's serialization no longer fits. A retained published acceptance skips this size probe: every channel is already held, so an oversize one counts as landed and its retry is `200` with no second copy. The `[ingest] legacy_probe` fence (below) turns the probe off; a fenced process has no probe to find a landed copy, so every oversize channel of an unpublished acceptance is refused `413`. Because the probe claims the pre-scoping id, an old replica must never serve alongside a new one while unscoped ids can still be inside the duplicate window: the shipped chart rolls ingest with `Recreate`, and an upgrade outside the chart must stop every old ingest replica before starting a new one. **Downgrade:** the fence is `[ingest] legacy_probe = false` (chart value `config.ingest.legacyProbe`). A fenced process never claims a pre-scoping id. It publishes every channel under its scoped id, stores a retry of a batch from before the fence again as a metered duplicate, and refuses a new oversize channel with `413` without probing it. Roll back in three steps with ingest serving throughout: (1) roll out this release with `legacy_probe = false`, a ConfigMap change that the `Recreate` strategy rolls out, so no probing replica serves once the rollout completes; (2) wait `stream.duplicate_window` after that rollout completes, the claim lifetime, since a claim expires one window after its marker is stored and no probing replica stores one after the rollout; (3) start the older release by any means, including `helm rollback`, because a fenced replica never claims and cannot conflict with an older one. The wait is required: a probe can claim an id and crash before its scoped publish, and an old replica that receives the duplicate ack for that id treats it as landed, answers 200, and the SDK removes the batch, so that batch is lost. Within the fenced rollout the one residual loss is an unpublished acceptance whose oversize channel was landed under a pre-scoping id before the fence while its other channels were still unstored: its retry is refused `413`, which the SDK does not retry (`transport.ts`), so those channels are lost. A deployment that cannot accept that residual uses stop-wait-start instead: stop every replica of the new release, wait `stream.duplicate_window` after the last one stopped, then start the older release, at the cost of an outage. After the wait, an old replica may store a copy of a batch this release already stored under the scoped id, because the unscoped id has left the window: that is a duplicate, metered as usage, not a loss. The lookup is not an offer with `Nats-Expected-Last-Msg-Id`: a rejected offer still records the id as in flight on a replicated stream, and every later publish of that id fails as a duplicate in process. A probe failure, or a duplicate ack whose named message cannot be read, other than `no message found`, is a retryable 503 rather than an unproven publish or a terminal 413. After the duplicate window a batch is one scoped publish. **Acknowledge the browser only after every channel's R3 `PubAck`.** A failed publish returns 503; retries deduplicate channels that already landed; a channel that must be published now and cannot fit the scoped header is a definite 413.
5. Over quota: return 429, and degrade in the order replay → network bodies → console → events, each recorded as an ingestion warning.

The pre-scoping probe is a migration aid, not steady-state behaviour: every
request looks its channels up under their pre-scoping ids while the window is
open, whatever `attempt` it reports. The shipped SDK replays a batch that left
the page on unload still at attempt 1, so an attempt gate would miss the copy
the probe exists to find. A probing process keeps the window open for one
duplicate window after it starts, which covers the dedupe lifetime of every
message stored before it, and re-reads the stream's window so a widened one is
covered too. After that the scoped release is the only writer and the lookup
stops. All markers of one acceptance go out together, so the lookup pays one
acknowledgement round trip however many channels and spellings it covers.

These rules refine step 4 above: the probe runs on the projection the ladder
settles, whether that projection is an acceptance or a size-refused one, and a
channel that must be published and cannot fit is refused on its own once the
batch's other channels publish. The size probe is bounded and says so. The
dedupe probe guesses no other UUID form, but the size preflight probes the
canonical lowercase forms (hyphenated, 32-hex, braced) plus the uppercase
hyphenated variant, beside the two dedupe spellings; colon-bearing forms stay
unprobed for the reason above.
It does not enumerate arbitrary case forms: a copy stored under mixed case or
uppercase 32-hex is not found. The ladder's own size check stores nothing, so a
projection it strips can never find its scoped id already claimed; the probe
runs once, on the projection the ladder settles. A projection that settles as
a rejection and fits publishes nothing and is not probed at all, so its retry
keeps the retained `429` however its serialization grows.

An oversize channel the probe cannot prove stored must not refuse the whole
batch while the window is open: that is the duplicate-not-loss rule, and a
spelling the probe does not cover is exactly the case it exists for. So the
channels that fit are published first, each under its scoped id and therefore
duplicate-safe on a retry, and only the unproven oversize channel is refused.
The request is then answered `413 payload_too_large` after those PubAcks; it is
never a `200`, which would claim whole-batch success for data the server did
not store, and the byte cap is never relaxed to make the channel fit. The
batch is not marked published, so a retry probes again, deduplicates the
channels already stored and repeats the `413`; the refused channel's data is
still metered, because the admission reserved it. A batch where every channel
is oversize and unproven is refused `413` before any reservation, as before. A
channel whose PubAck was already recorded is landed without a probe, so a
partially published acceptance still answers its retry after the duplicate
window closes. With the window closed a process cannot prove any copy, so an
unpublished acceptance with an oversize channel is refused `413` as a whole
before anything publishes; that is the fenced and post-window behaviour, and
it is unchanged.

Only a pre-scoping replica is unsafe to overlap: two replicas of this release
both claim ids and publish scoped data, never unscoped data. The chart's
`config.ingest.rolloutStrategy` therefore defaults to `Recreate`, which the
rollout that introduces scoped ids must use, and may be set to
`RollingUpdate` by a deployment that is past the migration window: no
pre-scoping replica can then serve, and a delayed replacement replica no longer
gaps ingest.

The batch route admits at most **eight in-flight request lifecycles** in one
ingest process, so each replica has its own gate. The gate is process-wide and
fixed, not a configuration value.
It is acquired after the token, MAC and project origin-allowlist checks and
before the request body is read; its RAII permit is held until the body,
validated/prepared owned payload, publication and warning processing are
complete or the request is cancelled. Because the allowlist is decided first, a
token whose origin the project no longer serves is `403 origin_not_allowed`
even when the gate is full, and never occupies a permit. A ninth otherwise-valid
batch is answered `503 unavailable` immediately: its body is not read or
decompressed, no quota settings or evidence read runs, and nothing is published.
There is no queue of buffered bodies waiting for a permit.
A permit is released when its request completes, is rejected or is cancelled,
and a holder that stalls in its body read is released by the existing
`[ingest] body_timeout_ms` cap (10 s by default, `408 body_timeout`).
This bounds concurrent batch lifecycles, not
process RSS, CPU rate or per-tenant fairness: eight concurrent authenticated
clients that withhold their bodies occupy every permit on that replica until
that timeout, and repeating them keeps every other project's batch shed for as
long as they continue. `POST /_turmeric/r` is outside
this batch-only gate and is not bounded by it.

Warning infrastructure is independent of quota evaluation. `turmeric-ingest::warnings`
provides typed decisions and a response helper: warnings must receive JetStream
PubAck before a degraded 200 or quota 429 (`quota_exceeded`) is returned. A
warning submit/PubAck failure returns 503 `unavailable`, never a successful or
quota response with a silently lost warning. Accepted data's PubAcks must finish
before the helper is called. Responses retain `ok`/`error` and add an optional
`warnings` array of stable reasons (`replay_disabled`, `network_bodies_removed`,
`console_dropped`, `events_rejected`). SDK 200 settlement and 429 retry semantics
are unchanged. This channel does not itself choose when to degrade.

Each decision publishes on `turmeric.ingest.<project_id>.warnings`, covered by
the existing stream's `turmeric.ingest.*.*` subject, with stable message ID
`<project_id>:<batch_uuid>:warnings:<channel>:<reason>`. A probe marker never
holds a warning id: only a colon-free spelling is probed, so a marker id is
`<uuid form>:<channel>`, which has fewer colon-separated segments than this id
and never the `warnings` segment. A colon-bearing spelling such as the URN form
is not probed, because `urn:uuid:<V>:events` is this id for project `urn`. The durable
`ch-writer-warnings` consumer validates the project/subject, channel/reason pair
and strict payload shape, then inserts into `ingestion_warnings` using the
existing stream-generation/sequence dedupe token. Invalid records terminate;
database/ClickHouse outages retry. The table stores only project ID, timestamp,
bounded channel/reason, batch UUID and project-retention expiry: no payload,
body, URL, user, session or free-form metadata. Ingest never writes it directly.
`turmeric.ingest.warnings` counts PubAck-confirmed warning attempts with
`project` and bounded `reason` labels; retries may increment telemetry while
JetStream and ClickHouse dedupe the durable record.

### Durable quota reconciliation evidence

`turmeric_store::usage::read_evidence(client, project, DayRange, candidates)`
(the quota contracts live in `turmeric_protocol::usage`) returns
`Evidence { usage, visible }`. It reads only `usage_daily`, once.
`turmeric_protocol::usage::Contribution::{Event, Network, Error, Vital}` uses
the record UUID parsed by
normalization, namespaced by channel and project; `Replay` uses the chunk
object key. Batch IDs identify transport retries, not individual contributions.
The evaluator must validate batch headers before reserving and reserve only
normalized, retained records; malformed UUIDs and dropped records contribute
nothing. Retried records reuse their identity, not their attempt or received_at.
Replay reservations use recovered `bytes_stored`: ciphertext plus assets whose
conditional creation metadata names this chunk key, stable across retries.

Migration 009 retains identity in the same SummingMergeTree row and sorting
key as its usage counters. Anonymous historical rows still count in totals but
cannot retire reservations. Source tables and session states are independently
materialized: their visibility is never evidence that usage counters landed.
Neither source TTL nor source deletion removes the counter/evidence row;
usage evidence has the same indefinite retention as channel usage. Sessions
are zero in this API (not a quota dimension); reporting still uses `usage::read`.
The identity includes no payload, URL, body, user or session; replay keys follow
the existing object-key contract. Deploy migration 009 with writers paused:
it replaces materialized views and does not backfill or infer historical IDs;
it predates the no-DROP rule in §8.1.

The single table scan streams counters grouped by UTC day and contribution.
With no candidates the query returns only day totals. The SQL size is
independent of candidate count. The reader matches requested keys locally
and includes all other rows only in totals. Totals and visible amounts
derive from exactly those same rows, including before/after merges. A concurrent insert is therefore included
in both or neither, never evidence from a newer snapshot than the totals.
Partial publication returns only included record/day amounts, not a batch-wide
acknowledgement. Duplicate durable inserts remain metered; evidence reports
their actual summed amounts rather than claiming global exactly-once delivery.
No counter increase from another replica retires a local reservation.

Dependent evaluator contract: freeze candidates and their local reservation
generation before the read; install the result atomically with ledger updates,
preserving reservations accepted during refresh. For each frozen record/day
and quota dimension compute `max(local_reserved - visible_amount, 0)`, then
add these residuals and all later reservations to durable usage. Do not retire
an entire identity on partial evidence, reuse a stale response to retire newer
reservations, or permanently forget identity merely because this snapshot
included it. Refresh replaces a baseline; it does not increment it. Day moves
from retry clock normalization require per-day reservations and evidence, not
identity-only cancellation. These are local cached accounting guarantees,
not distributed strict-limit enforcement or spike detection.

### Quota admission, adapters and bounds

One ingest process owns one `quota::Evaluator`, shared by
`batch_quota::Adapter` and `replay_quota::Adapter`. These are service-usable
preparation/publication APIs, not just ledger helpers. Batch preparation chooses
ordered network-body, console and final event degradation. HTTP quota responses
and warning integration run through `POST /_turmeric/e`: the handler admits
with `pipeline::validate`, then the shared `batch_quota::Adapter`, publishes
accepted channels, and answers every degraded or rejected outcome with
`warnings::respond` (429 and zero data publication on event rejection; 503
when a warning or publication cannot be confirmed). Replay stays on its own
adapter and the same evaluator. `POST /_turmeric/r` authenticates, then calls
`replay::accept` and `replay_quota::Adapter::prepare` before any session open
or object write. A rejected chunk publishes `replay_disabled` and returns 429
`quota_exceeded` with no chunk or asset write. An accepted chunk stores and
publishes through `store_and_publish`; a failed index publication leaves the
reservation ambiguous and a later retry publishes the same objects. Event
admission is a separate dimension: a replay rejection does not
change it. One ingest process owns the evaluator wired to Postgres and
ClickHouse at startup.

Authentication precedes admission reads: batch preparation takes
`pipeline::Validated`; replay preparation takes `replay::accept` output.
Prepared payloads and decisions are read-only. One project mutex in the
evaluator serializes the complete check-and-reserve across both adapters.
NULL settings mean unlimited. Settings and evidence are refreshed together on
a cache miss or after 60 seconds, or explicitly through `refresh`. Failed
reads fail admission without installing a partial baseline. Cache age starts
at refresh initiation; database latency and scheduling have no finite bound,
so 60 seconds is not an end-to-end propagation deadline. Retained retries can
return their previous decision without refreshing settings.

For each quota dimension and UTC day, projected usage is durable usage plus
the sum of local residuals. Refresh freezes contribution identities, days and
generations before reading `usage_daily`, then atomically replaces baselines.
Each unchanged frozen reservation becomes `max(reserved - visible, 0)` per
dimension. Reservations admitted or changed during the read retain their
current residual. Unrelated usage never releases a reservation; excess evidence
for the same identity saturates at zero, not a credit. Identity remains known
after reconciliation. A refresh replaces totals rather than accumulating them.

Batch lifecycle:

- Preparation serializes per project. It retains, for 48 hours after first
  preparation, only the logical fingerprint, decision, ordered charges,
  warning reasons and retained timestamps; the normalized channels and payload
  are never retained. Identical logical retries re-normalize the incoming body
  and return the retained decision, ordered charges, charge days, corrected
  record `ts` values, record `client_ts` values and reasons unchanged,
  including rejections after a limit increase or release. The attempt and
  request enrichment come from the retry; both timestamps are pinned in the
  retained charge. A network body is republished only when its redacted byte
  length fits the retained charge, so a retry cannot grow a reserved body.
  Changed logical payload under a retained batch ID is a conflict.

- Batch request, per-record and replay retention share one process-wide,
  byte-accounted budget configured by `[ingest] quota_retention_bytes`
  (default 64 MiB, at least 1). Request decisions and replay entries expire 48
  hours after first preparation (the first admission for replay); record
  identities expire at charge day + 3.
  Expiry and least-recently-used eviction keep the accounted bytes within the
  budget. Eviction rebuilds the projection the evaluator already decided for
  that batch request: the accepted variant when one was decided, or the last
  rejection when that variant has no network body and no console record left
  to drop. An earlier rejection is an unfinished preparation, and the retry
  resumes the degradation ladder; the evaluator's per-variant decisions make a
  resumed step repeat its stored result. A finished retry re-normalizes its
  body and keeps that decision, its records, charge days and corrected `ts`
  and `client_ts` values; the retry supplies only the attempt and request
  enrichment. It is not admitted again, so a final rejected variant is not
  re-decided against a changed quota and a reservation is not pruned by the
  recovery. The adapter's own retained entry, including its exact warning
  reasons, is not re-inserted; the warnings are re-derived from the recovered
  charge set. A replay retry after expiry or eviction is a new admission with
  its own accepted input and corrected timestamps; the evaluator's retained
  request decisions and accounting reservations still apply, so an exact
  variant keeps its decision and a changed payload conflicts while they retain
  it. The evaluator's request decisions are pruned after 48 hours; accounting
  reservations are not released by adapter eviction. Batch reservations expire
  after charge day + 2. Completed replay reservations expire 48 hours after
  their last evaluator admission. Unsettled charges remain reserved. After
  the request window the retry is a plain new admission. The budget reports
  its accounted bytes as `turmeric.ingest.quota_retained_bytes`; those bytes
  cover the slot, key copies and charge vectors, not allocator or hash/index
  node overhead, so the gauge is a lower bound on resident memory.
- Batch preparation removes exhausted network request/response bodies at the
  validated pre-normalization seam, preserving headers and metadata. A rejected
  body-bearing variant retries body-free, then without console-kind errors;
  other errors and channels remain. Final rejection blocks every data channel.
  The existing evaluator owns every variant decision and reservation. Prepared
  exposes read-only typed warning reasons, batch ID and receipt time; those
  retained values survive a matching retry. Bodies are excluded before
  fingerprint normalization; body-byte measurement uses the redacted stored
  byte length.
  Repacked admitted network identities keep their evaluator reservation amount
  and body-free projection if previously degraded; only new identities lose
  bodies when existing reservations exhaust the quota.
- SHA-256 fingerprints cover redacted normalized records, excluding delivery
  attempt, raw/corrected timestamps, request enrichment and network bodies.
  Fingerprinting validates without the receipt-dependent age horizon; only
  first preparation applies that horizon. Retained retries remain valid after
  their records age past 25 hours. Changed record payloads, including redacted
  URLs, conflict; changing attempt, receipt skew or User-Agent does not.
- Record fingerprints and first retained `ts` survive through charge day + 2
  (expire at UTC midnight starting day + 3) while their entry remains in the
  quota budget. Repacked records within that window retain their original day
  and timestamp, including across midnight and after another batch replaced
  the record entry. A surviving evaluator reservation carries the same
  timestamp, so it is recovered after expiry or eviction as long as the
  reservation survives. A retry charge is the logical contribution — identity,
  payload, day and amount — and its record timestamp is delivery bookkeeping,
  so receipt skew can never make an unchanged contribution conflict.
  A retry that repeats one identity keeps the copy whose payload matches the
  retained charge. Receipt skew moves every timestamp, so a copy that only
  shares the identity (an age-filtered duplicate with a different console
  count, for instance) cannot replace the admitted record or publish under
  its smaller charge.
  After expiry or eviction, normalization and durable usage govern a new
  admission.
- Each non-empty channel must fit the NATS cap before reservation. Publication
  marks its contributions `Ambiguous` before submit and `Published` after
  PubAck. Channel outcomes are independent: partial publication and lost PubAck
  keep all possibly published usage. A recorded `Published` is monotonic: an
  attempt that cannot prove its own outcome (its PubAck was lost) leaves the
  channel `Published` rather than downgrading it, so a retry whose payload has
  grown past a smaller cap still counts that channel stored and recovers
  instead of refusing the batch. `DefiniteFailure` releases only proven
  unattempted data, is terminal, and blocks republishing that retained
  acceptance.

Replay lifecycle:

- Preparation serializes per chunk. It retains, for 48 hours after first
  admission, only the logical fingerprint, decision, ordered charges and first
  admission timestamps; the accepted chunk, plaintext, parsed events and
  assets are never retained. Fingerprints include the logical chunk payload and
  the client's `first_ts`/`last_ts`, but not receipt time. Identical logical
  retries use their own accepted input and assets, and return the retained
  decision, charges, charge day, corrected timestamps and receipt time
  unchanged, including rejections. Changed payload under a retained chunk
  identity conflicts. Replay entries share the process-wide byte budget above:
  expiry and least-recently-used eviction keep their accounted bytes within
  it. An evicted or expired entry is a new admission; durable accounting-owner
  metadata and the evaluator's retained request decision still keep a changed
  payload a conflict, and neither eviction nor expiry releases an outstanding
  accounting reservation. `DELETE …/replay` runs in the API role and cannot
  see this budget. After the tombstone and key delete it commits its audit
  row, then publishes `turmeric.replay.shred` (core NATS, not the ingest
  stream) naming the ClickHouse project and session; the publish is bounded
  by a short timeout, so a disconnected NATS cannot hold the route, its
  pooled connection or the audit transaction. Each ingest replica subscribes
  and drops that session's retained replay entries from its own budget,
  including entries admitted while the notice is in flight, and reports
  `turmeric.ingest.quota_retained_bytes`. To catch an admission already
  preparing, each replica counts in-flight admissions per session — ids-only
  coordination state bounded by live admissions, like the per-chunk publication
  locks, not retained metadata; a cancelled admission (client disconnect)
  releases its registration when its future is dropped, including any flagged
  eviction — and a notice flags the admissions
  registered at that moment. An admission that was flagged drops the
  session's retained entries after inserting its own, so neither the shared
  budget nor LRU order can lose the shred; the flag disappears when the last
  registered admission finishes and a notice leaves no state of its own. The
  notice carries no fingerprint, chunk body or key. A replica that misses it
  keeps the entries until they expire; that is the same admission as an
  ordinary eviction, and the evaluator's reservation is not released.
  The same holds for an admission that starts after the notice: it is not
  flagged, so the storage check that finds the tombstone drops the session's
  entries, including its own. A chunk refused by its quota decision never
  reaches storage and keeps its decision record until expiry; it holds no
  plaintext or key. Batch and record entries are not removed.
- Before writes, HEAD recovers the exact ciphertext size and assets whose
  accounting-owner metadata names this chunk. Reserve ciphertext (plaintext
  length + 28 when absent), owned assets, and every absent asset. This is an
  upper bound until conditional creation establishes shared-asset ownership.
- `store_and_publish` serializes retries per retained chunk and marks ambiguity
  before session creation or object writes. Partial asset writes, interrupted
  chunk writes, storage errors and index submit/PubAck failures retain possible
  usage and leave publication to a later retry.
  Cancellation releases only an unattempted reservation and is terminal.
- Successful storage settles downward to ciphertext plus owned assets; only
  proven foreign ownership releases the shared-asset difference. Retries use
  recovered sizes, not newly written bytes. Fresh adapters sharing the evaluator
  may prepare a smaller HEAD-proven charge, but the existing upper bound remains
  reserved until storage settles. Growth and payload changes conflict; the
  original accepted decision survives settlement.
- Chunk conditional creation stores the logical fingerprint in accounting-owner
  metadata. Preparation and conditional-put losers reject a different payload
  before publishing its index. Legacy chunks without metadata fail closed on
  upload retries; their read path is unchanged. Published index evidence
  reconciles the settled amount on refresh.

Attribution and retention:

Reservations and evidence are keyed by contribution and UTC charge day from
retained batch `ts` or replay `first_ts`, never receipt time. Midnight resets
the day being projected, not outstanding old-day usage. Replay `first_ts` is
skew-corrected and clamped to `received_at` within the batch horizon
[`received_at - 25 h`, `received_at`]: admission reads and charges that corrected
UTC day, and refresh continues reading days with retained reservations. A retry
repeats the client's `first_ts` and `last_ts`, so the fingerprint stays stable
across attempts even though `sent_at` is restamped and each attempt is
corrected from its own delivery clock. At the
core API, a changed charge day reserves on the new day without cancelling a
possibly published old-day attempt. Each day has independent evidence/outcomes.
Adapters instead preserve their retained timestamps as described above.

Evaluator request-variant decisions last 48 hours. An exact rejected variant
stays rejected; the core can evaluate a distinct subset or body-free network
projection. Once accepted, variants cannot add contributions. Batch adapters
retain the final ordered projection, its reasons and its timestamps inside the
byte budget; replay adapters retain the first decision, ordered charges and
first-admission timestamps inside the same budget. Evicting that retention
never releases an evaluator reservation. Batch reservations survive through
charge day + 2. A successful refresh retires a replay reservation only
after 48 hours since its most recent evaluator admission and zero residual.
This requires publication, a terminal definite failure, or a lost PubAck
with the full positive charge visible. Partial evidence keeps the reservation.
A shredded first attempt proven unattempted can still release immediately.
After retirement, retries pass through fresh admission and durable ownership
checks. Existing durable usage remains in the baseline.
A replay retry after its retained adapter entry is evicted is a new admission
for input timestamps, but it reuses an existing reservation's charge day. A
restamped `sent_at` that moves `first_ts` across UTC midnight therefore cannot
reserve the same chunk on a second day. The retry's byte count is admitted only
when it does not exceed the existing reservation.
The evaluator prunes request decisions after 48 hours. These entries and
replay reservations live outside the adapter byte budget. To bound growth
when a writer stalls, each project allows up to 65,536 unresolved replay
reservations per evaluator, counted at the last refresh plus new admissions.
At capacity, new replay reservations return retryable 503 until reconciliation
frees space. Retries of existing charges and ordinary batches remain eligible.
This guard does not bound the bytes of all traffic in the active retry window.
State is in memory: restart loses local decisions, fingerprints and residuals.
Object metadata recovers replay ownership, not a distributed admission
decision. Durable usage remains metered after restart.

Exact scope of bounds, per dimension and UTC day:

- With fixed finite cap `C`, one uninterrupted evaluator admits new unique
  charges only when durable baseline plus every retained residual plus the new
  charges is at most `C`. A charge larger than `C` is rejected on an empty day.
  This is a bound on local admitted amounts, assuming retained accounting and
  no unaccounted external/duplicate writes, not a bound on arbitrary durable
  inserts. Already admitted retries do not reserve again.
- Starting with common durable usage `D <= C`, `N` independent evaluators can
  each reserve up to `C - D` before seeing the others. Their unique admissions
  plus that baseline can reach `D + N * (C - D)` (at most `N * C`); excess above
  `C` can reach `(N - 1) * (C - D)`. They do not share residuals or a lock.
- The accepted-but-not-visible amount within that scope is at most the admitted
  amount (at most `C` locally from an empty day), not bounded in elapsed time.
  Writer lag, outages and refresh latency can be unbounded. No finite lag-time
  guarantee or spike detector is provided.
- Duplicate stores are additional metered usage, not additional reservations.
  JetStream and ClickHouse deduplication have finite windows; retries outside
  them can write again. Restarts, expired batch accounting, bypassing adapters,
  or arbitrary repeated duplicate writes invalidate a global `N * C` bound.
  Repeated restarts during invisible usage can each reopen capacity, so there
  is no finite aggregate bound without bounding those admission epochs/retries.
- Cap changes are not linearized across replicas. Lowering a finite old cap
  does not undo old admissions; during stale-cache admission, the old cap still
  governs each evaluator. The applicable amount bound is the old cap per
  uninterrupted evaluator, not the new one. A previous unlimited setting has
  no finite amount bound. Raising caps or setting NULL affects new admissions
  after refresh, not retained rejections. External durable usage can already
  exceed either cap; new charges cannot repair it.

These are local cached accounting guarantees, not distributed strict limits.

### NATS JetStream (Turmeric's own cluster)

- Subchart of the Turmeric Helm chart; 3 replicas; file store on a PVC sized for the retention window.
- Stream `TURMERIC_INGEST`: subjects `turmeric.ingest.<project_id>.{events,network,errors,vitals,replay_index,warnings,migration}`, limits retention (~72 h, by age and bytes), dedupe window ≥ the SDK retry horizon. `migration` carries only the pre-scoping probe markers and scoped-id claims; no consumer reads it.
- Stream size limit: `[nats] max_bytes` (env `TURMERIC_NATS_MAX_BYTES`, which replaces the file value; chart value `turmeric.nats.maxBytes`). The unit is bytes per stream copy, and the default is 3221225472 (3 GiB). The stream discards old messages: at the limit NATS removes the oldest batches and keeps accepting new ones. `max_bytes` times `stream_replicas` must stay below the `TURMERIC` account quota of 12 GiB (12884901888 bytes), and config load rejects any other value. Ingest and the worker apply the limit to an existing stream at startup, in place. Risks:
  - If consumers fall behind by more than about `max_bytes` of data, NATS drops batches that consumers did not process yet.
  - On the first rollout of the limit, the stream update removes the oldest stored batches until each copy is at or below the limit.
  - NATS removes a dedupe entry only by time, not when it deletes the message. So if more than `max_bytes` arrives inside the duplicate window (24 h), a retry of a stored batch that NATS already dropped gets HTTP 503 until the window passes. Example: the limit drops a stored batch, and the SDK retries it. The publish gets a duplicate ack for a deleted sequence, `stored_on_subject` returns false, and `publish_scoped` fails. Thus `max_bytes` must hold at least one duplicate window of traffic. The 3 GiB default holds more than one day at the recorded peak of 2.4 GiB a day.
  - NATS reserves `max_bytes` times replicas against the account limit. Other streams in the `TURMERIC` account must fit in the remaining 3 GiB. Otherwise the stream update fails at startup, and the process exits with the `ensure_stream` error (`updating stream TURMERIC_INGEST`). To recover, set `TURMERIC_NATS_MAX_BYTES` to a smaller value that still holds one duplicate window, and restart the pod. Do not delete the stream: that also deletes the dedupe state.
- Derived subjects `turmeric.derived.<project_id>.*` (`session_closed`, `release_deployed`, …).
- Consumers:
  - `ch-writer`: durable pull; ClickHouse insert with `insert_deduplication_token` = the batch's stream sequence range plus the stream's creation time. That creation time is read from the server once, before the pull opens, and every delivery that pull buffers is inserted and settled under it, so a stream deleted and recreated under the same name (its sequences restart at 1) cannot share a token with the previous generation. While the un-suffixed durable consumer from before generations were named still exists, the writer keeps consuming it: it already belongs to this stream and holds the per-message progress, which an ack floor cannot express, so nothing already stored is re-inserted. A generation-named consumer, named with the stream's creation time, is created only once that one is gone. Whichever consumer a bind takes, it re-reads the creation time after the consumer is settled and retries while the two disagree, so a stream replaced during the bind — between any of the name-addressed lookups and creates — is never consumed under the generation just read. The ack subject carries the consumer name, so an ack still in flight from the previous generation is addressed to a consumer the new one does not have and cannot settle the new generation's message at the same sequence; `non_replicated_deduplication_window` set on the tables. `max_deliver` is 20 and `max_ack_pending` is set explicitly (2000). A batch whose insert still fails on its 20th delivery is dead-lettered: the writer logs it at error, increments `turmeric.worker.dead_lettered{channel}` and answers `Term`, so one poison batch cannot hold the channel's ack-pending budget or redeliver forever. Any transport error on the pull (a NATS restart, a dropped subscription, a missed heartbeat) rebinds before another delivery is taken: the channel looks the stream up again and reads the generation that name points at now, retrying until shutdown, because the pull is addressed by name and can resume serving a stream recreated during the gap. The channel exits only on shutdown. A deleted consumer therefore never takes the other channels down with it.
  - triggers: session close, scanner eligibility, release guard.
  - live tail: event debugger.
- One NATS account for Turmeric services only; credentials from OpenBao; a CiliumNetworkPolicy restricts 4222 to Turmeric pods.
- Optional later: a leafnode to daimyo for its v2 product event bridge.

## 8. Storage

### 8.1 ClickHouse (`turmeric` database)

| Table | Engine / key | Notes |
|---|---|---|
| `events` | MergeTree `ORDER BY (project_id, toDate(ts), distinct_id, ts)` | Raw, custom and derived events. Event UUID from the SDK. `$groups` and snapshotted profile properties stored on the event. Release, session ID, trace IDs. `expire_at` per row. |
| `person_distinct_id` + dictionary | ReplacingMergeTree(version) | Read-time identity; mega-merge guards. Anonymous-event mode skips person processing. |
| `sessions` | AggregatingMergeTree via a materialized view | Unsampled thin row for every session: health, vitals, counts, frustration, notability, entry/exit, replay pointer, live flag |
| `network` | MergeTree | Endpoint pattern ID, timings, redacted headers and bodies, trace ID; short TTL |
| `errors` | MergeTree | Raw and symbolicated stacks, fingerprint, release |
| `vitals` | MergeTree | Attribution fields, LoAF scripts, profiling references |
| `replay_index` | MergeTree `ORDER BY (project_id, session_id, seq)` | RGW keys, time range, bytes, key reference |
| `virtual_events`, `property_rules`, `lookup_tables`, `endpoint_patterns` | Small ReplacingMergeTree | Retroactive definitions, compiled into queries |

Codecs: ZSTD and `LowCardinality`. Retention: per-row `TTL expire_at`, with an optional cold volume via `TTL … TO VOLUME` if one is available.
`012_event_properties.sql` adds four stored `DEFAULT` columns on `events`:
`prop_current_url`, `prop_pathname`, `prop_host` and `prop_event_type`. Each
is the string value of `$current_url`, `$pathname`, `$host` and `$event_type`,
or `''` when that JSON value is missing, null or not a string. ClickHouse
evaluates a `DEFAULT` when an insert omits the column, so the writer keeps
inserting the JSON object and never names these columns. They are `DEFAULT`
rather than `MATERIALIZED`: ClickHouse 26.6 moves a predicate on a
`MATERIALIZED` column into `PREWHERE` and then evaluates the column as its
default, dropping rows the same predicate matches in `WHERE`, and a
provisioned reader is `readonly` so it cannot disable that move. `ADD COLUMN`
gives existing parts the default expression, and the migration's
`MATERIALIZE COLUMN` (`mutations_sync = 2`) stores those values before the
version is recorded. The pass adds columns only; it does not drop or rewrite
destructively, and a fresh table needs no second rewrite. The compiler's
substitution of these columns is specified in §11.


Schema migrations are embedded in `turmeric-store` and applied in version
order. `turmeric migrate`, the Helm pre-install/pre-upgrade job and
`turmeric bootstrap clickhouse-sync` hold the same session-level Postgres
advisory lock as the control-plane migrations, rechecked before every
ClickHouse statement. Control-plane DDL and its version record commit in one
Postgres transaction. Every ClickHouse statement the migrator sends is
idempotent and convergent: legacy migrations that replaced a view with
`DROP VIEW` + `CREATE MATERIALIZED VIEW` are applied as
`CREATE ... IF NOT EXISTS` plus `ALTER TABLE ... MODIFY QUERY`. Each request
also carries a query id; if ownership is lost mid-request, the migrator kills
that ClickHouse query. A delayed statement therefore cannot undo a migration
another migrator completes. Every migration after
`010_identity.sql` must not contain `DROP VIEW` or `DROP TABLE`; the
migrator's unit test enforces that rule. Change a `TO`-table materialized view
with `ALTER TABLE turmeric.<mv> MODIFY QUERY ...`, which is
atomic for writers and loses no rows inserted while it runs. A migration that
cannot be atomic — a destructive table change or an online backfill — requires
pausing writers: scale the `worker` Deployment to zero, wait until its pods
are deleted (a terminating pod still finishes the insert it already pulled),
and only then upgrade. The new revision restores the configured replicas. The
chart README records the exact procedure. `009_usage_evidence.sql` predates the rule;
it is the last view-replacing migration and still requires writers paused.

Frustration migration `004_frustration.sql` adds per-signal session counters
and merged weight totals. `session_frustration` exposes scores capped at 100.
Notability `[INFERENCE]` is frustration weights + 20 per exception occurrence
+ 5 per console-error occurrence + 10 per failed network record + 10 per poor
vital record, capped only after merging. See `spec/frustration.md` for all
thresholds, weights, pageview and page-group semantics.

Pageview migration `005_pageview_count.sql` recreates `sessions_mv` to count
`$pageview`, the name the SDK emits. Sessions aggregated before it keep the
zero `pageview_count` they already stored; events received afterwards add to
those rows.

Capture storage uses migration `002_capture.sql`. The ClickHouse writer has a
durable wildcard consumer per channel (`turmeric.ingest.*.<channel>`). A test
writer may narrow that filter to its own project and delete only the consumers
it created, so a later test is not waiting behind that project's backlog. One
durable's acknowledgements do not settle another durable's deliveries, and a
stopped pull does not keep acknowledging. The
worker resolves each batch's project to its database `retention_days` and
`network_retention_days` through a 60-second positive/negative cache; unknown
projects are terminated without insertion, and lookup failures are retried.
`[retention] network_days` seeds a new project's `network_retention_days`.
Session health merges counters and worst LCP/INP/CLS.
Network URLs are stored exactly as accepted after redaction. `host` and `path`
are derived when WHATWG parsing succeeds (a scheme-relative reference parses
against a synthetic scheme; the scheme is not stored). A redacted URL that
cannot be parsed — a redacted authority, or a relative callback path — keeps the
URL with an empty host, while a relative reference keeps its textual path before
any query or fragment. Such a row never fails or retries its batch.
The live flag is computed at query time from last activity (`end` within five
minutes), never persisted. Replay index messages are published only after the
object writer has durably stored the chunk, using the internal
`turmeric_protocol::replay_index::IngestedReplayIndex` contract.
`POST /_turmeric/r` applies the batch origin and token checks, then the replay
raw and decompressed caps. Redaction and asset extraction happen before
session encryption. Chunk and asset writes are conditional. The index is
published with `Nats-Msg-Id` equal to `chunk_id`, and `2xx` waits for its
`PubAck`. A duplicate chunk or shared asset adds no object. `bytes_raw` counts
only a newly stored chunk; `bytes_stored` counts ciphertext and asset bytes
written by that request; `bytes_deduped` counts extracted bytes already present.
A retry adds none of the three. A shredded session is `410 session_shredded`
and cannot mint another DEK.

The errors worker symbolicates each record before INSERT. `fingerprint` is
`turmeric-symbolicate` v1 and `symbolicated_stack` is the JSON frame array
(raw frame, `in_app`, original location, and `reason` when unresolved). There
is no later UPDATE. A missing map, invalid map, oversized map or storage
failure keeps the raw frame with that reason and the fallback fingerprint;
the batch is still inserted and acked. One 512 KiB budget
(`MAX_SYMBOLICATED_BYTES_PER_BATCH`) bounds the source and function strings a
whole errors batch retains, counted both as the `Original` strings and as
their escaped row copies; a frame that does not fit, and every later frame of
the batch, keeps its raw fields with `budget_exhausted`. §8.2 records the cap's
RSS arithmetic.

Map work is capped per batch too: `MAX_MAP_FETCHES_PER_BATCH` and
`MAX_MAP_PARSES_PER_BATCH` are 8 each, so one errors batch fetches and parses
at most 8 x 16 MiB of map bodies however many frames or records it carries.
Failed fetch and parse outcomes are remembered for the batch, and the most
recent parsed entry too large for the 8 MiB cache is retained so its repeated
frames reuse one parse. A frame that would need a fetch or parse after either
cap is spent keeps its raw fields with `work_exhausted`; parsed-cache and
retained-entry hits still resolve because they add no map work.

One bounded symbolicator (8 MiB parsed
cache) is shared by the worker and reads `[object_storage]`; with no object
storage every frame is `missing_map`. `ErrorRecord.count` stays one row.
The ingest contract carries no error trace ID or vital page URL/release; those
columns stay empty rather than inferred.


### 8.2 Object storage (Ceph RGW)

- `replay/{project_id}/…`: chunks, encrypted per session (crypto-shredding).
- `assets/{project_id}/{hash}`: content-addressed stylesheets, fonts and images.
- `sourcemaps/{project_id}/{release}/…`.
- Lifecycle per the retention-by-interest policy. Tenants never hold bucket credentials; the API issues presigned URLs after checking authorization.

Replay caps live in `[replay]`; `TURMERIC_REPLAY_KEKS` and
`TURMERIC_REPLAY_ACTIVE_KID` come from an aether-owned secret referenced by
Helm (`secrets.keys.replayKeks`, `secrets.keys.replayActiveKid`), never from the
ConfigMap.

#### Sourcemap release objects

The project bearer token authenticates all three operations (RFC 9457 errors):

- `PUT /api/v1/projects/{project}/releases/{release}/sourcemaps/{path}` stores
  raw map bytes, replacing that name atomically; repeated PUTs are idempotent
  and return `204`. No multipart, compression, remote URL fetch or JSON parsing.
- `GET /api/v1/projects/{project}/releases/{release}/sourcemaps` returns one
  page of that release: `{ "maps": [ { "path": "assets/app.js.map", "size": 123 } ], "next_cursor": null }`.
  `limit` defaults to 100 and must be between 1 and 1000 (S3's page ceiling);
  a larger or non-numeric limit is `400`. `next_cursor` is absent or `null`
  on the last page and an opaque cursor otherwise. The next request repeats
  the same path with `?cursor=` and is authorized again, so a revoked token
  cannot continue. A cursor is bound to the authenticated project and the
  validated release prefix: a malformed cursor is `400`, and a cursor minted
  for another project or release is `404`. One request lists and serializes
  only that page; it does not follow the prefix or sort the release. This
  bounds the response, not stored bytes or upload volume.

The path project must resolve inside the token's org and equal a pinned token's
project; a missing role or scope is `403` and a tenant or pin mismatch is `404`.
These routes reuse the API role's optional `[object_storage]` configuration and
S3 credential environment variables; no KEK is needed for sourcemaps. Missing
storage or storage failure returns `500`; credentials remain server-side.
Each upload is limited to **16 MiB raw bytes** (`413`, including streamed bodies)
and a **30 second** body-read deadline (`408`). Failed body reads do not replace
the previous object. Objects are stored at
`sourcemaps/{project}/{release}/{path}` via `turmeric_objects::sourcemap_key`.
Release is one key segment; map paths may nest. Empty, dot, traversal, control,
backslash and otherwise unsafe key segments are rejected, not normalized.

Upload naming contract for the symbolicator: take the minified frame URL's
pathname, discard its leading slash, query and fragment, then append `.map`.
For `https://cdn.example/assets/app.js?v=1`, upload `assets/app.js.map` in that
frame's release. URL-encode API path segments when uploading (the router decodes
once). Hosts are not part of the key: one project/release must use distinct
pathnames for distinct bundles across hosts. No arbitrary client URL, source
URL or `sourceMappingURL` is ever fetched. Symbolication reads only this local
project/release key with the same 16 MiB input cap and three per-body budgets,
each charged while the body is walked and before the pinned parser decodes it;
crossing one is `oversized_map`:

- **150,000 JSON elements** outside `mappings`: array elements and object members
  at any depth, the root's included, so `names`, `sources`, `sourcesContent` and
  unknown values share one cap. Borrowable unknown strings add no copy (serde's
  flatten buffer keeps them borrowed): 149,990 unknown top-level members and a
  15 MB unknown string both measure 74.90 MiB at 475,000 separators. Escaped
  unknown strings are copied once, at most their raw bytes, and the flatten buffer
  costs about 64 bytes per element, so the element cap bounds it: 100,000 members
  of 100-byte strings peak 8.00 MiB, 25,000 members of 600-byte escaped strings
  4.67 MiB, 149,990 members of one-byte strings 16.00 MiB. The typed keys
  `version`, `ignoreList`, `x_facebook_offsets`
  and `debugId`/`debug_id` are checked by type here (a number, arrays of numbers, a
  debug ID of at most 36 bytes), because the parser's error text quotes a string
  value in full, escaping each 0x7F byte as six, so a 16 MiB string there would cost
  about 96 MiB before the parser rejects the body; their array elements still cost
  element units, so a typed array cannot build an unbounded vector in the parser.
  A body whose first non-whitespace byte, after the optional `)]}'` header, is not
  `{` is `invalid_map` before the walk, so a root-level string is never quoted into
  an error either.
- **475,000 mapping separators**, the `,` and `;` bytes of the top-level
  `mappings`. The pinned parser reserves a `RawToken` per separator before any
  token is valid, so the count is charged first; a segment yields at most one
  token, so the same cap bounds the flattened tokens. A map whose lines carry no
  empty segment holds one more mapping than separators, so `parse` also rejects a
  decoded token count over the cap: 475,001 mappings on one line are
  `oversized_map` although they carry only 475,000 separators. Measured with a
  counting
  allocator on `Symbolicator::symbolicate`, one frame, a 16 MiB raw body padded to
  the cap: total = 25.15 MiB worker baseline + 8 MiB parsed cache + 16 MiB body +
  parse peak. The worst body is 149,900 names, each referenced by its own token,
  with a `sourceRoot` filling the owned budget: 99.30 MiB at 475,000 separators,
  100.39 MiB at 500,000, so 475,000 is the largest 25,000 step under the 100 MiB
  target. The same body at 1,000,000 separators measures 124.94 MiB without the
  root. Other bodies at 475,000 separators: 74,995 one-member objects with tokens
  74.90 MiB, with a root 81.10 MiB; `sourcesContent` strings with a root 92.25 MiB;
  `x_metro_module_paths` strings with a root 85.13 MiB; numeric `names` with a root
  93.67 MiB.
- **4 MiB of copied string bytes** across `sourceRoot`, `sources`, `names`,
  `sourcesContent`, `mappings`, `file`, `rangeMappings` and `x_metro_module_paths`,
  and the product of the `sourceRoot` length and the `sources` count. sourcemap
  copies each of these, and the parser prefixes every relative source with the
  root before the symbolicator can clear it, so a 16 MiB root beside 149,000
  sources would allocate about 550 GB without the product bound. Before `file` was
  counted, a 14 MB `file` beside 149,900 referenced names measured 110.87 MiB at
  475,000 separators; that is why `file` is in the owned set. Numbers under `names`
  are copied as text too, 24 bytes each: 135,176 of them beside 475,000 separators
  measure 89.09 MiB, so they do not bind the cap.
- **Scalars and keys.** `names` elements and `file` must be scalars (string, number,
  boolean or null); an array or object there is `invalid_map`, because sourcemap
  would build a serde_json tree for it outside every budget. `mappings`,
  `sourceRoot`, `sources`, `sourcesContent`, `file`, `rangeMappings` and
  `x_metro_module_paths` may each appear once; a repeated key is `invalid_map`, so
  every charged value is the one sourcemap keeps.

A non-null `sections` (index map) or `x_facebook_sources` (Hermes map) is
`invalid_map` before the parser decodes any nested `mappings`, because sourcemap
would decode those first and reject the body afterwards. Every `mappings` segment
must have 1, 4 or 5 fields, as the parser requires; any other count is
`invalid_map` before the parser collects the segment's fields.

Invalid maps remain raw frames, not failed event ingestion. SDK
frame lines and columns are one-based; source-map lookup columns are zero-based
(subtract one on lookup, add one on output); source-map lines remain one-based.

`turmeric-symbolicate` is the algorithm; the errors worker in `turmeric-store`
owns storage. On a cache miss or expiry it calls `Artifacts::load_map` (bounded
by the 16 MiB cap via `Storage::get_limited`) and then `Artifacts::map`.
Entries expire 30 seconds after loading; hits do not extend their lifetime.
Thus API replacement/deletion becomes visible to every worker on its first
lookup after expiry, without API-local invalidation. Failed reloads leave raw
frames with a reason, never stale originals. Crate docs define the v1 hash and
one-based coordinates. The parsed-token LRU defaults to 8 MiB of accounted
retained allocations: flattened mappings are 20 bytes plus one shared 8-byte
run per generated line, and they index per-entry interned source and name
tables that hold only the raw strings a mapping references (copied once, both
counted towards the entry), so a name repeated by mappings costs four bytes and
an unreferenced source or name is never copied. A map's nonempty `sourceRoot`
is retained once and joined onto those sources when a frame resolves, so
original paths and their fingerprints keep the root. Oversized entries are used
once, not cached.

Resolution output is bounded separately from the map body. A resolved frame
copies its source path and function into an owned `Original`, and the row
persists them again JSON-escaped. One errors batch shares
`MAX_SYMBOLICATED_BYTES_PER_BATCH` = 512 KiB across all of its records; each
frame charges both copies before allocating, and a frame that does not fit,
plus every later frame of the batch, stays raw with `budget_exhausted`. A
1 MiB batch of about 16,000 frames whose map source is near
`MAX_OWNED_STRING_BYTES` would otherwise retain about 64 GiB in the one
process-wide symbolicator. At the measured map-cap peak of 99.30 MiB, the
batch adds at most 0.5 MiB, keeping the worst case at 99.80 MiB. No map,
cache or role RSS cap changes.

Map work is bounded per batch as well, independently of frame and record
count. One errors batch fetches at most `MAX_MAP_FETCHES_PER_BATCH` = 8 map
bodies and parses at most `MAX_MAP_PARSES_PER_BATCH` = 8, each body at most
16 MiB, so the batch reads and parses at most 128 MiB of map bytes. A failed
fetch or parse is remembered by key for the batch, so repeated frames of a
missing, invalid or oversized map cost no further work. The most recent parsed
entry that does not fit the 8 MiB cache is retained for the batch in one slot
and dropped before the next parse, so it never sits beside the measured parse
peak and the 99.80 MiB worst case does not move. A frame that would need a
fetch or parse after either cap is spent stays raw with `work_exhausted`;
parsed-cache and retained-entry hits still resolve.

The worst-case batch at both caps was measured in release mode on the CI
image: eight distinct keys, each the measured worst body (475,000 separators,
149,900 referenced names, one source and a `sourceRoot` filling the owned
budget, padded to 16 MiB), then 2,000 frames that name a generated line the
map does not cover, so the separate 512 KiB output budget does not stop the
loop. `cargo test --release -p turmeric-symbolicate --test work_bound --
--ignored --nocapture` (`worst_case_batch_at_the_caps`) measured 1.34 s for
the eight parses and the frame loop, against the errors lane's `ACK_WAIT` of
30 s. The measurement uses in-memory map bytes, so it excludes object-storage
transfer; the transfer is bounded by the same eight fetches of at most 16 MiB
each.

A stored build artifact may supply `sourceMappingURL`; only its local
project/release key is read. Metrics: `turmeric.symbolicate.cache`
(`result=hit|miss`) and `turmeric.symbolicate.duration` (seconds); no tenant
or URL labels.

The small symbolication fixtures were generated once from `tests/fixtures/app.js`
inside `crates/turmeric-symbolicate` using terser 5.44.0 with `--module --compress`,
`--mangle` for release a only, and external source maps with `includeSources`.
Smoke: `cargo run -p turmeric-symbolicate --example fixture`.

Daily usage (`schema/007_usage.sql`) is ClickHouse operational/quota input,
not a spike detector. Channel materialized views meter deduplicated inserts
into `usage_daily` (SummingMergeTree); reads always sum, before or after merges.
Events/network/vitals count records; errors and console sum coalesced `count`.
Network body bytes count UTF-8 bytes in retained redacted `body` strings,
not JSON envelopes, nulls, original_size, or compressed wire bytes.
Replay `bytes_stored` includes ciphertext plus newly stored assets. Asset S3
metadata attributes each conditional creation to its chunk object key, allowing
publication retries to recover the same accounting without charging shared
assets twice. Key envelopes are excluded. Existing rows default to ciphertext
bytes; historical asset attribution cannot be reconstructed.

`turmeric_store::usage::read` is the shared project/date-range total for quota
evaluation. `turmeric_store::usage::read_daily` is the same half-open range
grouped by UTC day for reporting. Ranges are half-open UTC calendar days;
trailing N days includes today's partial UTC day and the preceding N-1 days,
not a rolling N*24-hour window. Channel dates use ts (replay first_ts).
Sessions use the day of minMerge(start), grouped by project/session across
all channels before date filtering. Late arrivals can move a session to an
earlier day. The ordinary `usage_session_daily` view supplies these exact
counts; the physical `usage_daily.sessions` column stays zero rather than
counting aggregate input blocks. Session usage follows session retention;
channel counters persist. Neither read requires OPTIMIZE.

`turmeric_protocol::usage::Quota::from(&ProjectSettings)` maps the four
`max_*_per_day` settings. Its `exceeded` helper reports every daily limit the
recorded usage has reached, in the §8.1 degradation order replay → network
bodies → console → events: equality (`usage >= limit`) is already reached
because the cap is consumed. That helper only classifies a recorded snapshot.
Ingest admission is implemented (§7). For each dimension and charge day the
evaluator accepts a request when the durable baseline plus retained
reservations plus the request's new charge amounts is `<=` the configured
limit (`Counters::fits`); a NULL limit is unlimited. The comparison includes
the new amounts, not only the counters already recorded. Limits are per UTC
calendar day, not a rolling 24 hours.

### 8.3 Postgres (CNPG, sqlx)

Control plane: orgs, projects, members, roles, API tokens (hashed), signing keys, edge credentials, quotas, retention policies, definitions, scanners and scouts, insights and dashboards, cohorts, LLM policy, audit log (OCSF-exportable), usage. Async query jobs and leases use daimyo's advisory-lock plus `NOTIFY` pattern.

The M4 control schema adds migration targets in Postgres itself: `turmeric migrate` applies the embedded `turmeric-control` migrations before the ClickHouse schema, recording version and SHA-256 checksum under an advisory lock. `turmeric bootstrap` creates the first org, project, signing key and edge credential. `GET /api/v1/edge/config` selects a project with the additive `X-Turmeric-Project` header and authenticates its credential against the database.

Every runtime role (`api`, `ingest`, `worker`, `migrate`) requires `[control]`
and a Postgres URL, supplied as `control.database_url` or
`TURMERIC_DATABASE_URL`. Missing control configuration or an unreachable
database fails startup before serving or consuming. There is no static
project, API token, edge credential or signing-key configuration fallback.
An optional `control.acquire_timeout_secs` (a positive integer, absent by
default) bounds how long startup waits for a database connection; absent keeps
the driver's 30 s default. Only tests that expect an unreachable database set
it.
API authentication resolves hashed database tokens and member roles; edge
authentication resolves database project-scoped credentials.
`turmeric token mint --project` accepts a database project UUID or unambiguous
slug, validates its stored origins, and signs with its stored key. The token
always carries that project's `ch_project_id`, never its UUID or selector.
Worker retention is required database state; `[retention] network_days` is
only a creation default copied into `project_settings`, not a writer fallback.

The Playwright e2e harness and the runtime budget bootstrap their own Postgres
orgs and projects through the bootstrap CLI and control HTTP routes. The e2e
harness keeps `ch_project_id=e2e` for the first project so existing ClickHouse
queries remain valid, and passes its project UUID and edge credential to the
4174, 4176 and 4175 Caddy sites through `TURMERIC_E2E_PROJECT_ID` and
`TURMERIC_E2E_EDGE_CREDENTIAL`. A second org and project
(`ch_project_id=e2e-b`, origin `http://127.0.0.1:4177`) is bootstrapped the
same way, with its own signing key, edge credential and pinned API token, and
reaches Caddy only through `TURMERIC_E2E_PROJECT_B_ID` and
`TURMERIC_E2E_PROJECT_B_EDGE_CREDENTIAL`. The Caddyfile carries no static
project, token, signing key or credential. `turmeric bootstrap clickhouse-sync
--rotate --project <ch_project_id> --manifest <file>` provisions each project
and atomically merges the `version: 2` document. The harness starts the API
with the empty document in a private temporary directory (directory mode 0700,
file mode 0600), points `TURMERIC_CLICKHOUSE_READERS` at it, then replaces the
file with the rotated entries; the running API reloads it before the next read,
so mounted credentials reach the event and replay routes (§10) while a
restricted context stays unavailable until its ready descriptor matches.
Teardown removes the directory after the API stops; no manifest is written
under the checkout or the Docker build context.

Implemented in M4: orgs, members and the four roles, hashed API tokens,
signing keys with rotation and explicit revocation, database edge credentials,
per-project settings (retention, quotas, token TTL), the audit log, daily
usage, the ClickHouse read-only users, and the query-job queue, HTTP routes and
executor (§8.3, §11). Still ahead, each named with the milestone that owns it:
OIDC login (M6), SCIM (M6), property-level access and data views (M5), and
scanners, scouts, insights, dashboards, cohorts and the LLM policy (M6–M8).

Definitions are authoritative in Postgres (`003_definitions.sql`), with stable UUIDs and project/kind/name keys. `GET /api/v1/projects/{project UUID}/definitions/{kind}` lists active definitions; `GET`, `PUT`, and `DELETE` on `/{name}` read, replace, and tombstone a definition. Kinds are `virtual-events`, `property-rules`, `lookup-tables`, and `endpoint-patterns`; endpoint patterns use the pattern as the URL-encoded name and accept exactly `{}` as their definition. Reads require `definition:read` and viewer; writes require `definition:write` and member. Project resolution conceals tenant and token-pin mismatches. PUT accepts `{ "definition": { ... }, "rows": { "key": <typed value> }, "managed_by": "<owner>" | null }`; rows default to empty and are only allowed for lookup tables. `managed_by` is optional: absent keeps the stored owner, `null` releases it, and a string claims the definition for that owner under the rule in §10. PUT validates the closed types and semantics described in §11, returning RFC 9457 `application/problem+json` with status 400 on invalid input. The generated `spec/definition.schema.json` describes the PUT request, `managed_by` included, and its document alternatives; the URL kind selects the permitted alternative. Expansion remains compiler work, not CRUD.

A project keeps at most 32 live endpoint patterns (`MAX_ENDPOINT_PATTERNS` in `turmeric-protocol`), at most 128 distinct names over its lifetime, live plus tombstones (`MAX_ENDPOINT_PATTERN_HISTORY`), and one name is at most 1024 bytes (`MAX_ENDPOINT_PATTERN_BYTES`). A PUT that would add a live name beyond the live count, add a name the project does not already hold beyond the history count, or whose name is longer than the byte cap, is refused with status 400. A name the project already holds is updated or resurrected even when the project is past the history count, which is the state an upgrade finds; reusing a live or deleted name updates that row instead of adding one. A tombstone frees its live slot but keeps its name. Every Paths query applies all live patterns and reads the project's endpoints mirror with `FINAL`; the live and history caps bound that scan, and the live cap bounds the applied set. The query side refuses a project over the live cap too, for patterns stored before these rules.

ClickHouse migration `006_definitions.sql` creates versioned mirror tables, including `lookup_rows`. Mirror workers must retain deleted rows, select the latest version before filtering tombstones, and use Postgres as the source of truth. Project-row locking serializes mutation commits; timestamps advance monotonically within each project. Poll each project in a fresh READ COMMITTED snapshot with an inclusive timestamp boundary and version deduplication (not a transaction-start timestamp or a cross-project timestamp cursor). Lookup row removals retain their keys and the parent mutation version; the parent timestamp is their polling watermark. Query-time resolution of the mirrors is specified in §11 ("Query-time definition resolution").

The worker polls immediately at startup and every 60 seconds while telemetry consumers continue independently. Pages contain at most 128 parents and a coherent snapshot of each parent's retained lookup keys, under the same project lock as mutations. A `(updated_at, id)` cursor orders each scan; the next poll replays the last timestamp inclusively. Watermarks advance only after the parent and every lookup row have been acknowledged by ClickHouse. Failed or partially acknowledged inserts retry with the same PG versions; a worker restart rebuilds from retained PG state. ReplacingMergeTree versions make this replay idempotent. Mirror reads are eventually consistent, not read-your-writes: HTTP reads use PG, and ClickHouse readers must use `FINAL` (or equivalent latest-version aggregation) before testing `deleted = 0`. Parent and lookup tables are not atomically published together. Lookup replacement tombstones omitted keys at the new parent version, and deletion tombstones every retained key; recreation never resets versions. No `ALTER DELETE` or telemetry expiry is used. Bootstrap ClickHouse sync enumerates `system.tables` after migrations on every provision/re-provision, including `lookup_rows`; no definition table list controls row-policy coverage. Definitions and lookup values must not enter worker logs.

Mirror JSONEachRow inserts send the statement and the row as separate request parts, so definition names, documents, lookup keys and values are data, never client-side SQL placeholders. Literal `?`, `??`, and `?fields` survive mirroring unchanged.
The worker writes each complete serialized row before ending the insert, including rows larger than the client's insert buffer.

Mirrors are the only definition source the query compiler reads, so definition changes are eventually consistent in queries, not read-your-writes: a PUT or DELETE answered by the API becomes visible to insights after the next worker poll (up to 60 seconds plus ClickHouse scheduling), and a query running in between uses the previous version. Because definitions are applied at query time to stored events, a new version or a tombstone changes the meaning of already-ingested events retroactively; nothing is rewritten in `events`.

**Query jobs (M5-13a).** The durable queue behind async insight queries is a
`turmeric-control` library in `query_jobs.rs`. Its executor is the API role
(below, "Query execution"); its HTTP routes are in "Query-job HTTP API" below.
Migration `005_query_jobs.sql`
adds `query_jobs`, `query_scheduler` (a singleton holding the global cap and a
lease-grant counter), `query_project_turns` (each project's last grant) and
`project_settings.max_concurrent_queries`.

- *Rows.* A job stores its principal, insight document, `spec_hash` (SHA-256
  of the insight's compact JSON with sorted keys), state, `attempts`, lease
  owner, lease token and expiry, `ch_query_id`, `orphan_query_id`,
  `orphan_not_before`, `result` (succeeded only), `error` (failed only: an
  RFC 9457 document whose `type` is `urn:turmeric:query-job:<code>`),
  `created_at`, `started_at` (latest lease), `finished_at` (terminal only) and
  `updated_at`. The lease columns are set exactly while the job is `running`.
  `orphan_not_before` is set exactly while `orphan_query_id` is (migration
  `006_orphan_fence.sql`). Deleting a project deletes its jobs.
- *States.* `queued` becomes `running` on a lease grant; `running` becomes
  `succeeded` or `failed` on completion; `queued` or `running` becomes
  `cancelled`. The three finished states are terminal.
- *Serialization.* Lease grants, expiry recovery, cancellations and global-cap
  changes take the transaction-scoped advisory lock `turmquer`
  (`0x7475726d71756572`). Caps are counted under it, so claimers in different
  processes cannot overshoot them. Renewal and completion take no lock: their
  updates are fenced by their predicate.
- *Grant.* A claim first recovers expired leases, then grants at most one
  lease, and only when both caps have room. Lease TTL is 1 to 3600 seconds. A
  grant sets a fresh random `lease_token`, increments `attempts`, sets
  `started_at`, and sets `ch_query_id` to `turmeric-` followed by the token's
  32 hex digits. The executor sends that value as the ClickHouse `query_id`.
- *Fencing.* Renewal and completion apply only while the job is `running`, its
  token matches and `lease_expires_at > now()`. Otherwise they return
  `LeaseLost`, which the API maps to 409. Completion consumes the lease. A
  holder that gets `LeaseLost` stops and records nothing further.
- *Expiry.* The next claim recovers a running job whose lease has expired. It
  returns to `queued` with its `ch_query_id` moved to `orphan_query_id`. Once
  `attempts` reaches 3, it becomes `failed` with problem code `lease_expired`,
  and its query is still set as the orphan. Lease expiry itself sends no
  notification; the claim that recovers it notifies when it changed a row.
- *Orphans.* An orphan is the query of an abandoned attempt, which may still be
  running. Expiry recovery and cancelling a running job both set one. While
  `orphan_query_id` is set the job is not leasable and its slot is occupied.
  `orphan_not_before` is the fence before which the orphan may not be killed
  or acknowledged. Expiry recovery sets it to `now() + ORPHAN_FENCE` (10
  seconds, `turmeric_control::ORPHAN_FENCE`). Cancelling a running job sets it
  to `greatest(lease_expires_at, now()) + ORPHAN_FENCE`: a holder can still
  start a query until the deadline its last renewal recorded, so the fence
  runs from that deadline, at most one lease TTL after the cancel.
  `next_orphan_query` lists an orphan only once `orphan_not_before <= now()`.
  A runner MUST kill that `query_id` in ClickHouse and then call
  `acknowledge_orphan_query`, which applies only after the fence and is
  idempotent. An acknowledgement before the fence changes nothing. Runners
  drain orphans with `next_orphan_query` before claiming.
- *Caps.* An occupied slot is a `running` job or a job with an orphan, in any
  project. A grant needs occupied slots below the global cap, and occupied
  slots of its project below `project_settings.max_concurrent_queries`. The
  project cap is an integer from 1 to 1000; new projects default to 4, and
  existing rows get the same default. Settings PATCH replaces it like the
  other settings. The global cap is `query_scheduler.max_concurrent_queries`:
  an integer from 1 to 10000, default 16, changed with
  `set_global_query_concurrency`. Lowering a cap never revokes a lease.
- *Fairness.* Among projects with an eligible job and room under their caps,
  the least-recently-served one is chosen: the smallest `last_claim`, with a
  project never served counting as 0. Its oldest eligible job is granted. A
  saturated project is skipped, so the other projects progress.
- *Cancellation.* Cancelling a queued or running job sets it to `cancelled` in
  one statement, and a running attempt's query becomes its orphan. Cancelling a
  cancelled job returns it unchanged. Cancelling a succeeded or failed job is
  `Conflict`. A job outside the given project is `NotFound`.
- *Bounds.* An insight over 64 KiB of compact JSON is `Invalid`, and so is one
  containing U+0000, which `jsonb` cannot store. A success whose compact JSON
  exceeds 1 MiB (1,048,576 bytes) completes as `failed` with
  `result_too_large`; the runner also refuses the result during execution when
  the same compact-JSON account crosses that cap (§11), so the oversized result
  is not built. One containing U+0000 completes as `failed` with
  `result_not_storable`. Problem details replace U+0000 with U+FFFD. Principal
  and lease-owner strings are 1 to 256 bytes.
- *Notifications.* Enqueue, completion, cancellation, orphan acknowledgement,
  recovery that changed a row, and cap changes each `NOTIFY
  turmeric_query_jobs` in their transaction. Runners wait on
  `query_job_listener` with a poll timeout, because notifications are not
  delivered while the listener's connection is down.
- *Late start.* The executor sends the lease deadline with the insight query
  (the start guard in §11). ClickHouse refuses to start that statement after
  the deadline, before any scan, so a query that arrives after its lease ended
  never registers. The fence then keeps the slot occupied until that deadline
  plus `ORPHAN_FENCE`, and the drain kills anything that did start. A successor
  attempt is not leased while the orphan is set. The fence also covers the
  clocks: ClickHouse must not lag Postgres by more than `ORPHAN_FENCE` minus
  the time from the guard's check to the query appearing in `system.processes`,
  and must not lead Postgres by more than the lease TTL (a leading clock
  refuses a still-valid start). The profile's `max_execution_time` of 120
  seconds still bounds a query that started while its lease was valid.
- *Executor.* The API role runs the executor, in the same process as the HTTP
  server. That process already holds the mounted project-reader factory and
  the writer client. The worker role has only the writer, so running jobs
  there would add a second credential consumer. The executor, the credential
  path, the scan cap and cancellation are specified in §11 ("Query execution").
- *Audit.* Job lifecycle is not written to `audit_log`; the API that enqueues
  and cancels decides what it audits.

## 9. Identity

- An anonymous ID is minted per device. `identify` (or identity from the edge) records the mapping; resolution happens at read time through the dictionary.
- Guards: reject placeholder IDs (`null`, `undefined`, `""`, `0`, `guest`); cap merges per person; refuse to alias an ID that is already a person.
- Groups: `$groups` on each event, one per type, up to a fixed number of group types; group properties are snapshotted.

#### Read-time identity implementation

Migration 010 stores `(project_id, distinct_id) -> person_id` in
`person_distinct_id`, with a self mapping for each identified person. Mapping
expiry follows the identifying event's timestamp plus project event retention;
expired rows are excluded even before TTL cleanup. `$identify` uses
`$anon_distinct_id`; edge normalization preserves the overwritten payload ID in
the internal `$edge_anon_distinct_id` property (client values are removed).
SDK and edge aliases are processed independently when both occur on one event.
Authenticated events and `$identify` establish a self mapping even without an
alias, with an equal alias, or when an alias is rejected; subsequent attempts
to use that person ID as an anonymous alias are refused.
There is currently no project anonymous-mode setting. Events explicitly carrying
`$process_person_profile: false` skip all person processing; ordinary anonymous
events without an identify or authenticated edge link create no mappings.

Workers batch mapping work per message: they take the project's Postgres
transaction advisory lock once, read the candidate IDs and every alias of
their people in `FINAL` queries keyed by SHA-256 hashes of the IDs and chunked
below ClickHouse's query-size limit, and evaluate the guards in memory while
walking the batch's `(anon, person)` attempts in event order. Hash matches are
a superset; a collision can only add a row the guards never look up. A mapping
is visible only while its stored expiry is in the future; visibility is checked
per attempt, so a row that expires while the batch's chunks are read cannot
block a later live attempt. An attempt whose `ts + retention` is already past
can neither block nor pre-empt a later live attempt and writes no row;
repeated attempts collapse only when the in-memory mapping already satisfies
the later attempt. Accepted live rows are written in one insert with
`insert_deduplication_token` = the batch's stream dedup token plus `:identity`
and `async_insert=0`. A pair whose current row already maps to the target and
expires no earlier than `ts + retention`, compared at the column's second
precision, is not rewritten, so redelivering a batch writes no mapping rows,
even when its attempts are already expired. Guards read current `FINAL` rows,
never the eventually refreshed dictionary. Placeholder comparisons are trimmed
and case-insensitive. `turmeric_store::identity::MAX_ALIASES` caps a person at
100 anonymous aliases, excluding its self mapping. Existing aliases cannot move,
person IDs cannot become aliases, and an alias cannot become a person. Rejected
attempts increment `turmeric.identity.rejected{reason}` with bounded reasons
`placeholder`, `already_person`, `already_aliased`, `merge_cap`; delivery retries
may increment these counters again. Stored events remain unchanged.

The admin-only `person_identity` dictionary uses `COMPLEX_KEY_HASHED` with a
two-string project/ID key. Tenant dictionaries `person_identity_<project>` filter
their source query to exactly one project and use a one-string tuple key.
Both use `LIFETIME(MIN 1 MAX 5)` (seconds); identity and expiry are therefore
eventually visible, not read-your-writes. The compiler helper
`turmeric_protocol::identity::resolution_sql` returns `dictGetOrDefault` with
the original ID as the missing-key fallback.
Its ID argument is a compiler-owned SQL expression, never untrusted raw SQL.

Dictionary lookups bypass row policies (§10/§22). On ClickHouse 26.6,
SELECT on a CLICKHOUSE dictionary's source can authorize dictionary lookups;
source-table row policies do not filter the dictionary's shared cache.
`turmeric-chaccess` excludes `person_distinct_id` from shared SELECT grants
and grants SELECT and `dictGet` only on the user's project-filtered dictionary.
The global dictionary must remain admin-only: explicitly granting `dictGet`
on it exposes all cached projects regardless of source-table privileges.
The isolation service test populates both projects' caches, checks A resolves
its own ID but not a known B-only ID, and checks authorization denies the
global dictionary, B's dictionary and the source table. Re-run project
provisioning after migration, as for every new protected table.

- **Erasure API.** `POST /api/v1/projects/{project}/erasures` takes exactly one
  of `distinct_id` or `person_id`. The caller needs `erasure:write` and role
  admin or above. The response is the request: `pending`, `running`, `done` or
  `failed`, plus `phase` (`pending`, `replay_keys`, `events`, `identity`,
  `done`), `delete_after`, `counts` and timestamps. `GET
  /api/v1/projects/{project}/erasures/{id}` reads the same document. A repeated
  POST for a subject that already has a non-terminal request returns that
  request instead of creating another. The create is audited as
  `erasure.request` (resource type `erasure`, OCSF API Activity class 6003,
  activity 99) in the same transaction as the row. The subject string itself
  is not copied into the audit details.

  Linked distinct ids are resolved from `person_distinct_id` FINAL under the
  identity writer's project lock (`hashtextextended(ch_project_id, 127)`),
  never from the dictionary. Sessions are the non-empty `session_id` values
  on `events`, `network`, `errors` and `vitals` for those ids, plus the
  `sessions` aggregate whose merged `distinct_id` is one of them. Each lookup
  binds its project and then its ids. The closure is read again under the
  identity lock when the delete window opens, and any session added since the
  first lease is shredded before the rows are deleted. Replay keys are
  destroyed on the first lease, before `delete_after`, by `shred_session`
  (tombstone, then key delete). Event, network, error and vital rows are
  removed by a project-guarded lightweight `DELETE` only once
  `now() >= delete_after`. The `sessions` aggregate and the `replay_index`
  rows for those sessions are deleted in the same phase: both keep the
  distinct id (`replay_index.distinct_id` is the token user in plaintext), and
  deleting the source rows does not retract them.
  Identity mappings are removed last, still under that project lock, by the
  same synchronous lightweight `DELETE`. Before that removal the runner
  rechecks the closure under the same lock: every id linked since the row
  deletes is added to the stored set, its sessions are shredded and its rows
  deleted, and then the recheck repeats. Only a pass that finds nothing new
  removes the mappings, while still holding the lock, so an `$identify`
  cannot slip between the recheck and the removal. An expiring insert does
  not work: the table TTL drops a row whose `expire_at` is already past when
  it is inserted, so the old version would stay. A concurrent `$identify`
  waits on the lock and then reads the deleted rows. The service test
  interleaves an identify with existing events and a replay between the row
  deletes and the finalization recheck, and asserts that both the data and
  the mapping are gone.

  `delete_after` is the next off-peak window, computed in UTC. The API role
  uses 02:00–06:00, end exclusive, unless `[api] erasure_window` in the
  deployment config sets another `HH:MM-HH:MM` window
  (`AppState.erasure_start` / `erasure_end`, minutes from midnight). A body
  may set `delete_after` explicitly; tests do, so they do not wait for the
  clock. The request is
  leased with a Postgres advisory lock and `NOTIFY turmeric_erasures`, the
  same shape as a query job (§8.3). `phase` is kept when a lease expires, so
  a restarted runner resumes there: it does not rediscover sessions and does
  not reshred a session already listed. Eight expired leases fail the request.

  **Result invalidation.** When the event phase changes observable rows, the
  runner drops persisted successful query results for that project: each
  `query_jobs` row in `succeeded` becomes `failed` with
  `urn:turmeric:query-job:result_invalidated` and a null `result`, so a later
  read cannot return the erased person's rows from a job that already
  succeeded. The drop runs on every pass, a resumed attempt included, and it
  locks the project row first; a query completion takes the same lock before
  it commits, so the two cannot miss each other's write. `counts.query_results`
  is how many were dropped, summed across passes. Item 147's result cache,
  when it lands, must consume this same hook: invalidate on the `events`
  phase of an erasure (project id, and the erasure id), including when a
  resumed erasure re-enters that phase. This item does not add another cache.
  A project with no successful query jobs records `query_results: 0` and
  still completes.

  **Status payload.** `counts` is returned only to a principal whose
  effective access is unrestricted. A restricted principal, an admin with an
  assignment included, receives `counts: null`: the counts are analytics over
  rows the worker deletes but the caller cannot read. A platform token has no
  assignable subject and sees the counts. The deletion itself is unchanged
  and covers every linked id.

## 10. Tenancy and access

- Org → members (OIDC; owner / admin / member / viewer), scoped API tokens and service accounts, SCIM.
- Project = app × environment (flat; see the open questions). Each project has ingest config, retention, quotas, definitions, scanners and an LLM policy.
- Isolation layers:
  - Ingest: project comes from the token only.
  - Query compiler: always adds the project guard.
  - ClickHouse: a per-project read-only user with a row policy, settings profile, quota, SELECT on `turmeric.*` only, and no source grants.
  - Object storage: per-project prefixes behind presigned URLs.
  - Workers: fair scheduling across projects.
- Within a tenant: property-level access (hidden columns return NULL in SQL and MCP) and data views.
- Platform: usage metering, spike detection, hard caps per tenant.

M4 implements the database-backed tenancy surface described above: orgs,
members and the four roles, project-pinned and org-wide hashed API tokens,
service accounts, project origins and settings, definitions, audit, database
edge credentials, per-project ClickHouse users and project-prefixed object
storage. The ingest route derives the project from the token only. The
composed proof is `e2e/tests/control-plane.spec.ts`: a browser on the second
Caddy site lands only under that project, the other project's token reads 404,
each read-only user sees only its own rows, rotation keeps the previous key
until it is explicitly revoked, and one project's exhausted event cap returns
429 with an `events_rejected` warning while the other project still ingests.
OIDC login is not implemented and waits for the M6 UI. SCIM is not implemented
and needs a real IdP (M6). Usage storage, the quota evaluator and ingest
enforcement are implemented (M4-09). Spike detection remains future work. Hard
caps are the four `max_*_per_day` settings enforced at ingest. The
query-compiler guard, property-level access and data views (M5), scanners and
the LLM policy (M6–M8). The query-job queue, with fair scheduling across
projects, leases and caps, is in §8.3; its HTTP API and executor are in §11.


`turmeric bootstrap clickhouse-sync` applies the ClickHouse schema and provisions
every Postgres project through `turmeric-chaccess`, including every recorded
restricted access context. Run after `turmeric migrate` with an admin ClickHouse
connection and `[control]` configured. Existing reader and restricted-surface
passwords are preserved, so onboarding a project or covering a new table does
not interrupt running reads; a newly created or explicitly rotated user's
password is shown once. Capture it directly into aether's secret store, not
application logs or Postgres. `--rotate --project <ch_project_id>` replaces
exactly one project's reader and every restricted surface of that project;
rotation is always per project. The generated password is written into the
mounted document before ClickHouse retires the old one in the same ALTER; a
failed write leaves the previous native credential untouched. The API reloads
the mount before the next read. Reads in the gap fail closed.
`--manifest PATH` reads, merges and atomically writes the versioned document
(mode 0600) instead of printing credentials. Without it, only newly created or
rotated credentials are printed as `key=value` lines. `--cutover` requires
`--manifest`, processes every project, and replaces an obsolete or unversioned
document by rotating every selected project's reader and restricted surfaces:
the old document's passwords cannot be recovered, so this is the explicit
upgrade. A routine sync that removes an authority records that descriptor,
without its password, in the document's `retired` map instead of forgetting
it. `--prune` deprovisions every retired descriptor whose surface no live
entry still uses, then removes it from `retired`; a failure leaves the entry,
so the next `--prune` retries it. In aether, publish the document first and
run `--prune` in a later invocation. Removing an entry stops the API from
selecting its credential at the next reload immediately; the native user,
policies and database remain until that prune, and a removed credential is
never silently reused.
A restricted layout or enforcement revision changes the surface name of an
authority that stays assigned, and the surface being replaced keeps its native
user and database until prune deletes them, so it holds one of the project's
eight surface slots; the routine sync then fails closed with a capacity
refusal instead of creating a ninth user. Replacing such a surface is the
staged cutover: quiesce the readers of the old credential; run
`clickhouse-sync --withdraw-stale --manifest PATH`, which unpublishes exactly
the published surfaces this provisioner no longer builds and writes that
withdrawal; publish that document into the aether-owned Secret the readers
mount, so the withdrawn credential stops being served; then run
`clickhouse-sync --prune --manifest PATH`, which deletes the withdrawn native
objects and frees their slots; run a routine sync, which provisions the new
layout and publishes it; publish that document into the same Secret; let the
API reload, and reads resume on the new credential. `--prune` never runs
before the withdrawal is published. `--withdraw-stale` provisions nothing and
conflicts with `--rotate`; restricted reads of a withdrawn authority fail
closed between the withdrawal and the replacement run.
A routine sync that changes nothing does not rewrite
the mounted file. `rotate_password`, `rotate_restricted` and
`deprovision_restricted_descriptor` are also library operations. Provisioning is
sequential; concurrent sync processes require external serialization.

`schema_revision` is the enforcement contract revision recorded in every
restricted descriptor. A change to the surface's view, policy, dictionary,
grant or column shape must also move the surface layout revision, which is
part of the derived surface name: that change is a new surface, and the old
one is retired and pruned through the path above. A provisioner change that
only tightens a sanitizer expression keeps the same surface name, view,
grants, column name and credential, but advances `schema_revision`: stored
`MATERIALIZED` values in existing parts were computed by the previous
expression, and `MODIFY COLUMN` does not recompute them. Sync re-asserts the
expression on the existing column, backfills every part and writes the ready
marker. A descriptor from any other enforcement revision never matches, so a
binary that carries such a change selects no restricted read from startup
until that backfill and republication complete. An interrupted rewrite is not
served either: ClickHouse evaluates the expression on old parts with the
restricted reader's privileges, which lack the raw JSON grant and therefore
yield an empty document, and readiness refuses the pending marker until the
backfill completes. A sync that fails or is refused before readiness leaves
the previous document entry in place, but the current binary refuses it; it
never serves unbackfilled stored values under the changed expression. Both
routine sync and `--rotate`/`--cutover` apply the in-place upgrade before they
touch a credential. Every required full-table backfill — a missing column, a
drifted kind or a changed expression — consumes the rolling materialization
budget exactly as a first provision does. An exact ready column is free, and
an interrupted pending rewrite resumes from the reservation it already made.
A capacity refusal happens before the rewrite and leaves the surface
unpublished; it never serves the old values.

Project and restricted reads never use that admin connection. Aether stores the
passwords and mounts one versioned JSON file the API validates at start and
reloads when its metadata changes:

```json
{
  "version": 2,
  "projects": {"<ch_project_id>": {"password": "<project reader password>"}},
  "restricted": {
    "<ch_project_id>": {
      "<authority id>": {
        "project_id": "<control-plane project UUID>",
        "user": "turmeric_r_<surface>",
        "authority_revision": 7,
        "restriction_digest": "<64 lowercase hex>",
        "schema_revision": 8,
        "sources": {
          "events": "turmeric_r_<surface>.events",
          "identity": "person_identity_<ch_project_id>",
          "replay": "turmeric_r_<surface>.replay_index"
        },
        "password": "<restricted reader password>"
      }
    }
  }
}
```

`version` is required and must be exactly 2. The unversioned
`{"projects":{...}}` document is retired: it is rejected with an actionable
`--cutover` message, never read as an empty restriction set. `ch_project_id` is
the authenticated project id (`^[a-z0-9_-]{1,64}$`). The project reader is
`turmeric_ro_<ch_project_id>`; a restricted surface is the user the
`RestrictedDescriptor` names. The file cannot name a URL, a filesystem path, a
request's project, or a source outside the canonical descriptor. A password is
a nonempty string of at most 4096 bytes. The document holds at most 10,000
project readers, 10,000 restricted credentials and 1 MiB, the last checked
before parsing (the Kubernetes Secret payload limit; deployments above it must
split the document outside this contract). `turmeric-chaccess::ReaderManifest`
loads and writes it; unknown fields are rejected.

`ReaderFactory::capability(project, effective_access, descriptor)` is the one
trusted selection path. `project` and `effective_access` are server-derived.
Bootstrap is the only caller of `restricted_descriptor`: it re-checks every
enforcement object, policy, dictionary and grant with its admin connection
before it publishes the nonsecret descriptor. Runtime roles never call it.
`ReaderFactory::published_descriptor` returns the descriptor the current
mount carries for that exact access context, and fails closed when it is
absent or stale. The factory accepts a manifest entry only when
every descriptor field — project, project UUID, surface/user, authority id and
revision, restriction digest, schema revision and safe sources — matches. An
`Unrestricted` context passes no descriptor and deliberately uses the project
reader; `ReaderFactory::project_capability` is that explicit no-policy entry.
A restricted context with a missing, stale or unready descriptor fails closed;
there is no fallback to the project reader or the writer. A missing file, an
invalid document, or a project removed from the file also fails closed. A
malformed replacement fails closed until repaired; it does not fall back to
stale credentials. The error text contains no password or path, and query
execution does not call provisioning functions.

An issued `ReadCapability` records a one-way fingerprint of the credential it
was issued with, not the document generation. `check(effective_access)`
re-reads a changed mount and refuses a client whose own entry was removed, whose
own password was replaced, or whose authority no longer matches; onboarding or
rotating another project leaves it usable. `check_current()` is the
project-reader path. Execution and result-delivery owners call it before
executing and before delivering a result, so an already-issued client cannot
bypass a later authority, revocation or replacement. A query that already
started keeps its client until it ends; removing the ClickHouse user is
`deprovision`'s job.

The API path comes from `clickhouse.readers` or
`TURMERIC_CLICKHOUSE_READERS`; requests cannot choose another path. Replacing,
adding, or removing a credential takes effect before that project's next read
without a process restart. The chart mounts an aether-owned Secret
(`projectReaders.existingSecret`, key `credentials.json`) at
`/etc/turmeric/readers/credentials.json` on the API role only. It creates no
Secret. Ingest, worker, and migrate keep the writer password and do not mount
the file. `Debug`, logs, API responses, and the ConfigMap omit the passwords.

The shared `turmeric_ro` profile sets readonly=1, 120-second execution, 10 GB
memory, group-by state and sorts spilling to disk past 2 GB, one billion
scanned rows, ten million result rows and overflow=throw.
The hourly quota bounds read_rows (ten billion), read_bytes (100 GB) and
query_selects (100,000) per project reader. The quota is keyed by user name, so
each project's reader has its own counters: one project's exhausted budget does
not fail another project's reads. A sync that finds the same limits but no key
rewrites the quota with the key, so a quota created before the key existed does
not stay one shared bucket. Readers of one project share that project's
budget, which is the per-tenant hard cap in the platform rules above. Project
reads run as this user, so the live UI's polling (events every 2 seconds, counts
every 10) costs about 2,160 selects per open dashboard per hour; 100,000 admits
roughly 46 such dashboards per project per hour. Aether tunes the constants in
`turmeric-chaccess`, or applies overrides after sync (the next sync reasserts
constants and re-keys an existing quota). Only SELECT
on enumerated `turmeric` tables is granted, never `person_distinct_id` or
`turmeric.*`; source privileges are explicitly revoked. Base
tables are enumerated at every provision; synchronize before exposing newly
created tables to tenant SQL. Views rely on their underlying tables' policies.

### Restricted native read surfaces (M5)

`turmeric-chaccess` turns one normalized effective access context (§11's
`turmeric-query::EffectiveAccess`) into a closed ClickHouse credential. An
`Unrestricted` context is the project reader's deliberate context, never a
fallback; `ensure_restricted` refuses it, and the project reader keeps its
unrestricted-within-project behavior. The surface name derives
from the project, the normalized restrictions and the provisioner schema
revision; no document, caller or SQL text chooses it. Subjects with identical
restrictions share one surface and credential.

Enforcement is native, split by what ClickHouse enforces:

- **Row population.** One row policy per (surface user, protected table)
  carries `project_id = '<project>'` intersected with every mandatory data-view
  predicate. Policies evaluate on the raw table columns without consulting the
  reader's column grants, so predicates over `properties` stay exact even
  though the reader never holds the raw JSON. Person predicates reuse the
  compiler's latest-nonempty-profile rule through a per-surface `person_pass`
  dictionary whose source covers mapped ids, person ids and raw distinct ids:
  a row passes iff its resolved identity satisfies the conjunction, and a
  dictionary miss inside the 60–120 s latency window fails closed (the row is
  excluded). An unmapped distinct id resolves to itself, exactly as the
  compiler's `dictGetOrDefault` does. The dictionary key includes an ungranted
  per-surface secret supplied by the row policy, so a reader with only
  `dictGet` cannot test an arbitrary identity; row visibility still reveals the
  conjunction for identities that have events. The source query reads the
  project prefix of `events`; the surface cap bounds how many such scans can
  run. Each dictionary reload scans that project prefix once per 60–120 s
  lifetime; the longer lifetime reduces recurring profile scans while bounding
  stale membership, and a miss fails closed. Predicates are always evaluated
  before any mask, never on sanitized output.
- **Hidden physical columns** are absent from the reader's column grants and
  project as typed `NULL` in the surface view, so the credential returns SQL
  NULL for them while a direct read of the raw column is refused.
- **Hidden JSON keys.** Hidden event keys sanitize `properties`, hidden person
  keys sanitize `person_properties`; each uses a fresh `MATERIALIZED` column on
  `turmeric.events`. The key names live in the private ungranted
  `turmeric_internal.hidden_key_rows` table and the `hidden_keys` dictionary,
  never in the shared column definition: the internal database is outside the
  shared role's enumeration and the project-policy targets, the reader cannot
  read it, and `system.tables.create_table_query` names only the dictionary.
  Each row is keyed by surface, namespace and key and versioned by a
  generation; re-asserting a surface writes the new keys and tombstones the
  keys it no longer hides at a higher generation before the dictionary
  reloads, and a tombstone is a higher-generation row with no hidden bit.
  Readiness compares the
  registered `(namespace, key)` set, not only a row count. The writer needs
  `dictGet ON turmeric.hidden_keys` for new inserts; it needs
  no surface `dictGet`. The expression gates the JSON input with
  `if(project_id = '<project>', <column>, '')`, so other tenants parse only the
  empty string and store `{}` for this surface; the table-wide backfill also
  writes only that empty document for their rows. An operator-created
  materialized column over a hidden key is outside the
  provisioner's control and still prints that key in table metadata; the reader
  is not granted it, so its value stays unreachable. Existing parts are
  backfilled with `MATERIALIZE COLUMN` (`mutations_sync = 2`) before the surface
  can be ready: ClickHouse otherwise evaluates the expression on read with the
  reader's privileges, which lack the raw JSON grant and would yield an empty
  document. New inserts and merges are computed by the writer. A provision
  therefore rewrites the existing parts once per missing, drifted or changed
  sanitizer expression. An interrupted pending rewrite resumes from the
  reservation it already recorded, and an exact ready column is free. Before
  hidden-key rows or sanitizer DDL, the provisioner checks the 64-column
  ceiling and a persistent rolling-one-hour ledger in
  `turmeric_internal.sanitizer_materializations`: at most four
  materializations per project and sixteen cluster-wide. The ledger survives
  deprovisioning, so policy-edit churn cannot repeatedly buy a full rewrite;
  refusal is a `Capacity` error before the surface's hidden-key rows or
  sanitizer columns are written. A failed provision removes every surface
  object it created. The
  surface view projects the sanitized column under the original name,
  preserving the compiler's single property-projection convention and the
  project-pruning invariant (the project guard remains on every leaf). Sanitized
  JSON is value-faithful on every visible key; ClickHouse's JSON parser may
  normalize number text exactly as `JSONExtract` does for the project reader.
  Raw JSON, `JSONExtract*` and key enumeration cannot recover a hidden key or
  its value. A sanitized person profile preserves only whether its raw
  document was nonempty: a profile whose every key was hidden sanitizes to an
  empty JSON object that still wins the compiler's latest-nonempty-profile
  selection, so masking cannot resurrect an older visible profile; a raw `{}`
  still falls back to the earlier nonempty profile. No hidden key, value or
  key count is kept.
- **Everything else is denied by privilege.** The reader holds column-level
  SELECT on the canonical fourteen-column event projection, full SELECT on the
  five definition mirrors under project row policies, SELECT on the surface
  `events` view and on the definer surface `replay_index` view, and `dictGet`
  on the project identity dictionary and (when the restriction has person
  predicates) the surface membership dictionary. The raw shared `replay_index`
  and the private admission state are never granted. It never receives the
  shared `turmeric_ro` role. `sessions`, `usage_daily` and the channel tables
  other than `replay_index` are denied rather than masked, because a
  precomputed aggregate over excluded rows cannot be made safe by an outer
  event predicate; allowed session analyses recompute from the surface events.
  `replay_index` is session metadata rather than an aggregate, so the definer
  view joins a per-surface admission state whose markers are written
  synchronously by materialized views as events are inserted: a session is
  eligible only when at least one of its events is inside the mandatory data
  view and no event was ever excluded. A session with no admitted rows is
  invisible, and one visible event does not authorize a mixed session's index,
  gap counts or referenced assets. The markers survive event TTL, so a session
  that becomes mixed stays denied after the excluded event expires. The view
  projects only `project_id`, `session_id`, `seq`, the trailing chunk segment
  and `asset_refs`, and masks `session_id` when the policy hides it; the
  session-bearing object key, ciphertext sizes, the key reference, the person
  identifier erasure reads and the timing columns are not in the projection, so
  an index row cannot reveal them. Materialized aliases on `turmeric.events`
  are outside the closed projection, the global and other-project dictionaries
  are unreachable, and every `system.*` table (query logs, process list, parts,
  grants), settings manipulation and `remote`/`url`/`file`/`s3`/`postgres`-class
  source remains refused.
- **Limits.** The reader binds the shared `turmeric_ro` profile. Restricted
  readers and the project reader share one per-project quota
  (`turmeric_rq_<project>`, no key, the same limits), and a surfaced project's
  reader leaves the shared role quota, so adding policy users joins one project
  bucket instead of multiplying the allowance. Moving the reader to that bucket
  resets its current counters once; the allowance is unchanged, and project and
  restricted provisioning re-assert both grantee lists from server state.

`RestrictedDescriptor` is the closed, nonsecret interface for the operational
bootstrap and the query compiler: surface and credential selector, project,
effective authority id and revision, restriction digest, provisioner schema
revision, and the canonical `<surface>.events`, `person_identity_<project>`
and `<surface>.replay_index` names. `restricted_descriptor` returns it only
after re-checking the user, the surface views, the admission markers and their
private state, sanitizer columns, row policies, loaded dictionaries and
grants, so a failed or partial DDL provision never becomes ready; `matches`
refuses a descriptor once the effective authority (binding, policy version or
restriction set) changes. Provisioning is idempotent for an existing surface,
keeps its password, re-asserts drifted views, policies and grants deliberately
(not `IF NOT EXISTS`-only), rolls back a user created by a failed first
provision, and re-provisions existing objects for a changed restriction set
rather than mutating enforcement in place. `deprovision_restricted` removes the
user, policies, dictionaries, database, the surface's admission markers and
their state rows, and the surface's sanitizer columns; the per-project quota
remains for the project reader.

Limitations, stated as behavior: each distinct restriction set adds at most two
materialized columns to `turmeric.events` and insert-time computation for them.
A hidden-key change consumes one of four per-project rolling-hour
materialization slots (sixteen cluster-wide); person predicates pay one
per-surface profile aggregation per 60–120 s reload, and that lifetime bounds
stale profiles. Replay admission costs two materialized views per surface and
one aggregate state row per session per surface, written synchronously with
each event insert and removed with the surface; a session's eligibility
therefore tracks the newest event without a reload, and an excluded event
keeps the session closed after it expires. The surface is per normalized
restriction set, so a policy edit creates a new surface that the activation
path moves readers to and the old one is deprovisioned after cutover; the
materialization ledger is deliberately retained, so repeated edits within the
window are refused rather than refunded. The service test
`crates/turmeric-chaccess/tests/restricted_readers.rs` proves the semantics
above against real ClickHouse on one serialized fixture, including native
denials for routes whose objects exist (admin-visible sentinels), so a parser
or missing-object error is never counted as a denial, and it exercises the
private registry's project-reader denial and the rolling materialization
budget's refusal before hidden-key rows.

M4 identity library and bootstrap:
- `bootstrap member add --org SLUG --user SUBJECT --email EMAIL --role owner`
  records an IdP subject; `api-token create --org SLUG --actor member:UUID
  --scopes projects:read,events:read --role member` prints the credential once.
  Actors also accept `service-account:UUID` and `platform`. Optional `--project`
  restricts a token to that project; `--expiry` is an RFC3339 timestamp.
- `bootstrap api-token revoke --org SLUG --id UUID` revokes immediately;
  `bootstrap audit list --org SLUG --format ocsf-jsonl` exports OCSF 1.1 Account
  Change / API Activity records. Project, actor and inclusive-since/exclusive-until
  filters are available. Audit details use a closed, secret-free vocabulary.
  Account changes use Create/Enable/Disable/Delete; a role change has no Account
  Change activity and exports as 99 (Other) with the new role in `unmapped.details`.
- Token `min_role` is the requested privilege ceiling, independent of scopes.
  Authentication caps it by the current member role (or member for service
  accounts). `require` checks org, scope and minimum role; viewer writes fail.
  Project routes must also call `require_project` with the resolved project's
  UUID. Every identity mutation and its audit record commit together.
- OIDC login/config consumption waits for the M6 UI. SCIM remains tracked for a
  later milestone with a real IdP; neither is implemented by bootstrap.

### Access policies (M5)

The operator access contract is implemented as library types and storage; no
HTTP or bootstrap route activates a policy yet. Read consumers move onto the
resolved context before the later public assignment API owns activation. Tests
use isolated fixture bindings; there is no allow-all mode.

`turmeric-query::PolicyDocument` is the validated, closed document, generated
as `spec/access-policy.schema.json` and version 1:

```json
{
  "version": 1,
  "hidden_columns": ["events.release"],
  "hidden_keys": ["event.email", "person.plan"],
  "data_view": [
    {"source": "event", "key": "environment", "operator": "is",
     "values": [{"type": "string", "value": "production"}]}
  ]
}
```

Selectors use explicit namespaces. `hidden_columns` accepts only
`events.<column>` over the closed set the read surfaces expose
(`uuid`, `event`, `distinct_id`, `session_id`, `ts`, `client_ts`,
`received_at`, `properties`, `groups`, `person_properties`, `release`,
`trace_id`, `span_id`); a hidden column reads as NULL. `hidden_keys` accepts
`event.<key>` and `person.<key>`, where the exact, case-sensitive key is
everything after the first dot, so dotted keys are preserved. The
`group.<group_type>.<key>` namespace is reserved for the group store that does
not exist yet and is rejected explicitly, as are `derived:<name>` keys:
policies address stored raw data, and a definition edit cannot change their
meaning. Unknown document fields, selector namespaces, columns, empty or
oversized keys, duplicate hidden selectors, unknown filter fields and
unsupported positions are rejected, never accepted and ignored.

`data_view` is a list of mandatory typed row predicates. Each entry is the
insight `PropertyFilter` type, so operators, typed values, presence and null
behaviour, including the person latest-nonempty-profile rule, are exactly the
query compiler's. `event` and `person` sources are supported; `group`
predicates are reserved and rejected. Every predicate of every assigned policy
must hold (intersection), while hidden columns and keys are unioned. An
assigned policy with no restrictions is still `Restricted` with an empty
restriction; only no assignments is `Unrestricted`.

Postgres migration `008_access_policies.sql` stores policies in
`access_policies` plus append-only `access_policy_versions`, and assignments
as append-only `access_policy_bindings` events. A policy keeps one stable UUID
and a stored version starting at 1; an update appends the next version, and a
deletion appends a tombstone version with no document. An identical update is
a no-op. No policy, version or binding row is updated or deleted; triggers
enforce that against direct SQL. Policies belong to one project; bindings name
one project, a member row or service account in that project's org, and a
policy from the same project. Composite foreign keys and a trigger enforce
those tenant relations, not only application checks. Security state is not
kept in replaceable `ProjectSettings` or eventually consistent definition
mirrors.

`Control::resolve_effective_access` runs after the route's existing scope and
role checks, takes one repeatable-read snapshot, and returns
`turmeric-query::EffectiveAccess`: the explicit `Unrestricted` or `Restricted`
scope, intersected mandatory predicates, unioned hidden selectors, the active
policy ids and versions, and an opaque `Authority { id, revision }`.
`revision` is the highest binding-event sequence for that subject in the
project (a high-water mark, not a count: the sequence is shared, so gaps are
normal); `id` is a SHA-256 over the project, subject, revision and every active
policy version, document and binding id. Changing a policy updates the
context of already-issued tokens without reminting them. Resolving another
project yields another context: no assignments is the existing project
isolation, never a global reader. Empty → bound → empty changes `revision`, so
an old authority id cannot be resurrected. Assignment and unassignment are
idempotent: a repeated identical write returns the existing event and does not
change the authority. Assignment order does not change the restriction
semantics.

Role is never consulted by the resolver, so owner, admin and member with an
assignment are restricted alike. A platform token has neither a member row nor
a service account to assign and is denied rather than treated as an implicit
data reader. A missing project, subject, policy, stored version or document,
a tombstone reached through an active binding, or a document that no longer
validates fails closed with `AccessUnavailable`; nothing falls back to
unrestricted. Deleting an assigned policy keeps the binding and fails
resolution closed. Explicit audited unassignment restores the unassigned
default, including after the policy tombstone. Removing a member keeps
historical binding events, but the deleted subject cannot resolve and its
tokens are already invalid. Every successful policy or binding mutation writes
its typed audit row in the same transaction; audit details carry only ids,
versions and subject kind, never policy literals, documents, tokens or
credentials.

### Control resource HTTP API

The API reuses the required control pool and authenticates database API tokens
once per request, attaching a `Principal`.
All paths below are relative to `/api/v1`; identifiers are UUIDs except member
`user_id` (the URL-encoded IdP subject) and signing-key `kid`.

| Path | Methods |
|---|---|
| `/orgs` | GET visible orgs; POST platform-only create (`slug`, `name`) |
| `/orgs/{org}` | GET; PUT `slug`, `name`, `managed_by`; PATCH `slug`, `name`, `managed_by` (owner) |
| `/orgs/{org}/members` | GET; POST `user_id`, `email`, `role` |
| `/orgs/{org}/members/{member}` | GET; PUT `user_id`, `email`, `role`, `managed_by`; PATCH `role`; DELETE remove |
| `/orgs/{org}/service-accounts` | GET; POST `name` |
| `/orgs/{org}/service-accounts/{account}` | GET; PUT `name`, `disabled`, `managed_by`; PATCH `disabled` |
| `/orgs/{org}/api-tokens` | GET metadata; POST token issuance |
| `/orgs/{org}/api-tokens/{id}` | GET metadata; PUT issuance under that id; DELETE revoke immediately |
| `/orgs/{org}/projects` | GET scoped projects; POST project |
| `/orgs/{org}/projects/{project}` | GET; PUT project document |
| `/projects/{project}` | GET details; PATCH project |
| `/projects/{project}/signing-keys` | GET metadata only |
| `/projects/{project}/signing-keys/{kid}` | GET metadata; PUT creates the key active (201) or reconciles it (200); PATCH `managed_by` |
| `/projects/{project}/signing-keys:rotate` | POST new active key metadata; optional `managed_by` |
| `/projects/{project}/signing-keys/{kid}/revoke` | POST remove inactive key |
| `/projects/{project}/edge-credentials` | GET metadata; POST `name` |
| `/projects/{project}/edge-credentials/{id}` | GET metadata; PUT `name`, `managed_by`; DELETE revoke immediately |
| `/projects/{project}/usage` | GET daily usage (`metering:read`) |
| `/orgs/{org}/audit` | GET JSON array or `format=ocsf` JSONL |
| `/projects/{project}/queries` | POST insight (`query:read`): 202 with the job, or the 400 insight problem |
| `/projects/{project}/queries/{id}` | GET state, result, or the failed job's problem (`query:read`); DELETE cancels (`query:write`) |
| `/projects/{project}/erasures` | POST erasure request (`erasure:write`, admin): 202 new or 200 the live request |
| `/projects/{project}/erasures/{id}` | GET request state, phase, counts and timestamps (`erasure:write`, admin) |
| `/projects/{project}/sql` | POST `{"sql"}` (`sql:read`, viewer+): columns and rows as the project's ClickHouse reader, or an RFC 9457 problem for a profile or quota limit |

Lists are JSON arrays. Creates return 201 with `Location`; updates return 200
with the representation; revocations and deletes return 204. Project GET, PUT,
PATCH and create return `project`, `origins`, `settings`, `signing_key`
metadata. Project creation accepts `slug`, `name`, globally unique
`ch_project_id`, optional `origins` and `settings`.
PATCH accepts `slug`, `name`, `origins`, `settings`, `remote_config` and/or
`managed_by`;
origins and settings replace their documents, omitted fields remain unchanged.
Settings documents default omitted keys, except `test_account_filters`: a
document that omits that key keeps the stored rules, and one that names the
key replaces them, including an explicit `[]`. `null` is not a list and is a
400. A `PUT` replaces the whole document, so an omitted `settings` takes its
defaults, an empty list, and a PUT without the key clears the rules. A
top-level `remote_config`
with no settings document is applied inside the project lock onto the stored
settings, so it cannot rewrite rules from a snapshot read before the lock.
Remote-config version is server-owned.
Top-level `remote_config` overrides the settings document's remote config.
`settings.timezone` is an IANA timezone name validated against chrono-tz, default
`UTC` for new and migrated projects. Creation and audited PATCH accept it in
the settings document (for example `{"settings":{"timezone":"Europe/Berlin"}}`);
GET exposes it in `settings`; query submission and the query runner read the
project's settings row directly when they bucket query time, not the ingest
project cache. Unknown zones return a 400 RFC 9457 problem response. The
`project.update` audit details record the supplied timezone. This setting does
not change quota or usage days, which remain UTC (§7).

Token issuance accepts `actor: {type, id}` (`member`, `service_account`, or
platform with id `bootstrap`), `scopes`, `min_role`, optional `project` and
RFC3339 `expires_at`. It cannot broaden the issuer's role/scopes/project.
Only create responses contain token `plaintext` or edge credential `secret`.
Signing keys never expose key bytes on this surface; `spec/edge.md` is unchanged.

Org/project reads use `projects:read`; writes require admin and
`projects:write`. Identity administration uses admin plus `members:write`;
owner membership changes require owner. Tokens use admin plus `tokens:write`;
audit uses admin plus `audit:read`. Edge credential listing requires admin.
Project-pinned tokens cannot administer org identity or create orgs/projects;
project/token/audit lists respect the pin. Platform tokens can list all orgs.
Audit filters: `project`, `actor=type:id`, inclusive RFC3339 `since`, exclusive
`until`; project pins always constrain export. OCSF uses
`application/x-ndjson`. Errors and extractor rejections are RFC9457 problems;
invalid/revoked authentication is 401, insufficient privilege 403, tenant or
project-pin mismatch 404, last-owner removal/demotion 409.

Existing read routes use the same principal:
`/events` and `/events/counts` need `events:read`, replay read/stream/asset
need `replay:read`, `DELETE` replay needs `replay:shred`, and sourcemap
list/put/delete need `sourcemaps:write`. A pinned token binds its project and
an org-wide token supplies `?project=<ch_project_id>` for events/counts; the
replay and sourcemap `{project}` path segment remains `ch_project_id`. Missing
role or scope is 403, cross-org or pinned mismatch is 404. Replay shred and
sourcemap put/delete commit their audit rows in the mutation's transaction; a
failed external mutation leaves no audit row. There is no static bearer
fallback.

`GET /projects/{project}/usage` reads that project's ClickHouse usage. `{project}`
is the database UUID, resolved with viewer and `metering:read` through the same
`resolve_project` path as other project routes (cross-tenant and pin mismatches
are 404, missing scope is 403). Query `from` and `to` are required UTC calendar
dates `YYYY-MM-DD`. The range is half-open: `from` inclusive, `to` exclusive,
and `from` must be before `to`. Timestamps, date-times and inverted or equal
bounds are 400. The body is `{from, to, days}`. Each day object has `day`,
`events`, `network_records`, `network_body_bytes`, `errors`, `console_records`,
`vitals`, `replay_bytes_stored` and `sessions`. Days with no channel counters
and no sessions are omitted, in ascending UTC day order. Channel counters are
sums of `usage_daily` (correct before or after merges). `sessions` is the exact
count from `usage_session_daily`: a session belongs to the UTC day of its
earliest observed timestamp, so a late event can move it off a later day.
`usage_daily.sessions` is not returned. `replay_bytes_stored` is ciphertext
plus assets first stored for that chunk, not wire `bytes`. ClickHouse failures
map to the same RFC 9457 internal problem as other reads.

Quota limits stay on the existing project document. `PATCH /projects/{project}`
with `projects:write` replaces `settings`, including all four
`max_events_per_day`, `max_replay_bytes_per_day`,
`max_network_body_bytes_per_day` and `max_console_records_per_day` fields.
`null` is unlimited; a negative value is 400. The patch and its secret-free
`project.update` audit row commit in the same transaction. There is no
parallel quota route.

`deploy/acceptance/api.sh` is the full HTTP acceptance for this surface:
bootstrap, org/project/member/edge-credential creation, edge-config and signing
rotation, the two-org isolation matrix, viewer 403, revoked 401, replay
`DELETE` 403 versus 204, and audit coverage. Each project it creates gets its
reader provisioned by `clickhouse-sync --manifest`; the CLI atomically updates
`TURMERIC_READERS`, the versioned mounted document the API loads, before the
first project read. The API must already be running with that file present;
`{"version":2,"projects":{},"restricted":{}}` is valid.

`TURMERIC_REQUIRE_SERVICES=1 bun run e2e/data-path.ts` composes the M4 data
path against real Postgres, JetStream and ClickHouse. It launches API, ingest
and worker with `[control]`, creates two projects over HTTP with distinct
origins, keys and event/network retention, obtains edge signing configuration
and mints session-bound bootstrap tokens. A cross-signed batch receives 401;
valid batches reach each project's `ch_project_id`. Queries authenticated as
each project's ClickHouse read-only user verify own rows, foreign-row exclusion
and exact `expire_at - ts` offsets for events and network records. A virtual
event created through the shipped PUT definition route is mirrored by the live
worker within the 60-second poll interval (plus five seconds scheduling/query
allowance), visible to A and absent for B. The CI e2e job runs this before the
unchanged static browser suite; key rotation/revocation and cache refresh remain
covered by `project_services`, retention refresh by the store `dedup` suite.

`TURMERIC_REQUIRE_SERVICES=1 bun run e2e/quota-path.ts` is the original quota
acceptance against those same three processes plus `[object_storage]` and a
fixture replay KEK. One project is capped at ten events, one replay byte, four
network body bytes and zero console records. Ten events land; the eleventh is
429 with `events_rejected` and exactly ten event rows. Network bodies are
stripped, console records are dropped while exceptions remain, and replay over
its own cap stores nothing. Each warning is on the HTTP response and in
`ingestion_warnings`. An event on the previous UTC day is still accepted.
`GET /projects/{id}/usage` returns those exact daily sums after OPTIMIZE,
including the session on its earliest day.

Control resource library prerequisites:
- Org/project creation and PATCH, signing-key changes and edge-credential
  changes now require an audit actor; each mutation and its secret-free audit
  row commit in the same Postgres transaction, as identity mutations do.
- `ProjectPatch` replaces supplied origins/settings and preserves omitted
  fields. Origins must be canonical browser origins. Settings validate all
  fourteen remote-config keys; the library owns the version and increments it
  only when the remote-config document changes, under the project row lock.
  `test_account_filters` is a list of insight `PropertyFilter`s, validated by
  the same operator, value, key and `group_type` rules, and defaults to `[]`.
  Group-sourced rules, person-position `derived:<name>` keys, `date_time`
  values that do not parse as RFC 3339, and `regex` or `not_regex` patterns
  that do not compile are refused at save time, because no
  query can apply them. An event-source `derived:<name>` rule resolves the
  project's stored definition as an insight filter does, and a name with no
  definition fails the submit as an unknown definition. An invalid list is
  `application/problem+json` with status 400. The rules are stored in their own
  table, not in `project_settings`, because a patch replaces the settings row
  and a version that predates the rules would reset a column there during a
  rolling upgrade; a project with no row has none. Creating a project records
  its timezone and filter count in the `project.create` audit details, and
  patching settings records them in `project.update`. The compiler reads the
  stored list from the authenticated project; the insight document never
  supplies it.
- `resolve_project` and `resolve_ch_project` conceal cross-tenant and pinned
  project mismatches as not-found, then apply `require` for role/scope checks.
  Platform actors can list all orgs and cross org boundaries, but cannot bypass
  scope or role checks. Other resource reads/mutations require route-level
  authorization before calling the library.
- HTTP token creation uses `issue_api_token`: scopes, role ceiling and project
  pin cannot exceed the issuer's, and tenant actors cannot mint platform tokens.
  Actor-only `create_api_token` is the trusted bootstrap primitive. Composite
  foreign keys keep token subjects and project pins inside the token's org.
  Token lists include actor, org, project, scopes, role ceiling, expiry and
  revocation timestamps, never hashes or plaintext. The last-used time is not
  exposed: authentication records it best-effort outside mutation transactions,
  and it changes with no version bump, so no representation may carry it.

### IaC rules for control resources

These rules apply to every control resource above (§11, "API rules for IaC").
There is one convention and no parallel routes.

- **Identifiers.** A path segment names a resource by stable UUID or natural
  key: org by UUID or slug; project by UUID (under `/orgs/{org}/projects/` also
  by slug); member by UUID or `user_id`, where `user_id` is the IdP subject and
  may itself be UUID-shaped; service account by UUID or name;
  signing key by `kid`; token and credential by UUID; definition by name, and
  its UUID resolves for GET, PUT and DELETE, while creating needs the name form.
  A natural key may not be a UUID, so ids and natural keys are separate
  namespaces and a reference is never ambiguous; a member's `user_id` is exempt,
  being an external subject, and a member row is always created with a minted
  id. Responses carry the stable `id`. `GET` by that ID returns the
  representation the create returned, so an import by ID round-trips.
  Migration 010 refuses to apply while any stored natural key (org or project
  slug, service-account or definition name, member `user_id`) resolves to another
  row's id in its scope; such a row is repaired before the upgrade, and new
  writes refuse such keys.
- **Idempotent PUT.** `PUT` creates the resource its path names, or replaces
  its document. A UUID segment creates under that UUID; a natural-key segment
  creates under that key, and a body key, when given, must equal it. Creation
  returns 201 with `Location`; replacement returns 200. A replay that changes
  nothing returns 200 with the unchanged version and writes no audit row.
  An API token is created once: its document (actor, scopes, role ceiling,
  project pin, expiry) is fixed at creation, so a PUT that changes it, or that
  names a revoked token, is 409 with the revocation advice; revoke and create
  another.
- **ETags.** Every single-resource response (GET, POST, PUT, PATCH) carries a
  strong `ETag` naming the resource identity and its version. A first insert
  starts at 1 and every value only increases in the same transaction as every
  change to that resource's representation, including
  child state it embeds. The representation includes `version` and
  `managed_by`. Lists carry no ETag. A representation holds only state that
  changes through a versioned mutation; reads never change a body an ETag names.
  A write-only field (a token's `plaintext`, a credential's `secret`) is not part
  of the representation an ETag names: it appears only in the response that
  creates the resource, and the tag names the stored representation without it.
  A service account created under a natural key takes one more than the highest
  version in its org, so a tag read from an earlier row that held that name never
  names the new row.
  A project's `version` also advances on every change to its origins, settings or active
  signing key: migration 009 triggers do that for every writer, in the same transaction.
- **If-Match.** Updating, deleting or revoking an existing resource requires
  `If-Match`; a missing header is 428. `*` alone matches any existing version, and
  `*` inside a list is malformed; a comma-separated list of strong tags matches
  any listed representation. A tag's payload is the resource identity and its
  version (`"<id>:<version>"`, or `"<project id>/<kid>:<version>"` for a signing
  key), so a version-one tag read from a row that a rename freed never authorizes
  a later resource that reused the natural key. A weak or malformed tag matches
  nothing. A stale tag, or any precondition on an absent resource, is 412.
  Authorization runs first, so a forbidden request is 403 or 404 whatever its
  `If-Match`. Signing-key rotation creates a key and needs no precondition. The
  428 rule is strict on purpose: a writer always sends the ETag it read, and an
  unconditional update cannot silently overwrite a change.
- **Ownership (`managed_by`).** `managed_by` is a nullable owner tag matching
  `^[a-z0-9_-]{1,64}$`. A PUT or PATCH body sets it; `null` releases it; an
  absent key keeps it. While an owner is set, every mutation must present it as
  `X-Turmeric-Managed-By: <owner>`. The marker must equal every owner that is
  set among the stored owner and the requested owner, so a managed resource
  rejects an unmarked or mismatched mutation, including a no-op, with 409
  `urn:turmeric:problem:managed-by`. Claiming needs the new owner's marker;
  releasing needs the current owner's marker; moving from one owner to another
  is refused, so release first. Reads need no marker.
  A create never replaces a row. A POST under a taken natural key is 409 and
  writes nothing, with or without the marker; PUT is the only replace path. A
  managed member's DELETE leaves a tombstone, and the subject is free afterwards.
  Re-adding it creates a new member with a new id at version 1; the tombstone
  keeps the old id, so access-policy bindings made to the removed member stay
  inert and never resolve through the newcomer. A revoked signing key keeps its
  row too: the kid is never reused, and a PUT naming it is 409. Org, project and
  service-account rows have no delete route, so their keys stay taken.
  A member whose live tokens are managed may be deleted only by a request that
  presents those tokens' owners' markers. An already revoked token is inert and
  does not block removal. The database refuses the delete (and so the foreign-key
  cascade) otherwise, including from a replica from before this rule.
  A signing key is a resource of its own: its owner governs rotation, update and
  revocation, and the project's owner is not consulted. A key and its project may
  therefore be claimed by different tools.
  The OpenTofu provider (§16) claims with `managed_by: "opentofu"` and
  `X-Turmeric-Managed-By: opentofu`, sends that marker on every later write to
  the resource, and releases with `managed_by: null` and the marker.
- **Secrets.** An API token's `plaintext` and an edge credential's `secret`
  appear only in the response that creates it (POST, or the PUT that creates).
  They are absent from GET, list, PATCH and replay responses, and are never
  stored in plaintext.
  A token whose member is tombstoned never authenticates; removal revokes every
  token of the member, and both the writer and the database refuse a new token for
  a member that is not live.
- **Errors.** Problems are RFC 9457 documents. `type` is `about:blank` except
  for the three IaC failures: `urn:turmeric:problem:precondition-failed` (412),
  `urn:turmeric:problem:precondition-required` (428) and
  `urn:turmeric:problem:managed-by` (409).
  A unique-key violation is 409 and its `detail` is one fixed sentence; it never
  quotes the database message and never names a constraint, table or stored value.
- **Migrations.** Control migrations are forward-only, and each migration commits
  in its own transaction. `011_iac.sql` adds `version` and `managed_by`, the
  tombstones and the guards; `012_validate_iac.sql` runs the legacy-key
  preflights and validates the checks without holding a DDL lock. The
  pre-upgrade hook runs while old replicas serve, so `011_iac.sql` takes every
  table it alters in one `NOWAIT` lock statement before any schema change: a
  conflicting transaction fails the attempt instead of queueing readers behind
  exclusive requests, the migrator rolls the attempt back and retries a bounded
  number of times with nothing held, and a lock held for the whole window fails
  the deploy rather than stalling ingest. The DDL after the lock is metadata-only
  (fast defaults, `NOT VALID` checks and triggers), so readers wait only for that
  short section. Those preflights refuse any stored org or project slug,
  service-account or live definition name that parses as a UUID; a deleted
  definition is a tombstone and does not fail the upgrade. A member subject is
  refused only when it equals another member's id. `013_member_identity.sql`
  replaces the token guard with one that locks the member row, so an insert
  racing a removal re-reads the committed tombstone and is refused; it advances
  a member's version for an old replica's role or email change; and it limits
  subject uniqueness to live members, so a re-added subject is a new row. An
  applied migration is never edited.

## 11. Query compiler and API

### Retroactive definition documents

All document objects reject unknown fields, including raw SQL fields. Action is a UI alias for a virtual event, not a separate kind or API route. The formats live in `turmeric-query`; regenerate the checked-in schema with `UPDATE_SPEC=1 cargo test -p turmeric-query definition_schema_is_current`.

- Virtual event: `{"matchers":[{"event":"click","filters":[]}]}`. A nonempty OR of matchers; each matcher ANDs exact raw event name with its filters. Filters reuse insight `PropertyFilter` and operator/value semantic validation. Empty filters match all occurrences of that event. Matchers cannot reference other virtual events. Group filters require a nonempty `group_type`; event/person filters must omit it.
- Property rule: `{"expression":{"op":"lower","value":{"op":"property","property":{"source":"event","key":"email"},"value_type":"string"}}}`. Closed expressions are `literal` with a typed insight filter `value`, `property` with a raw source property and declared `value_type`, `lower` with one string `value`, and `add` with number `left` and `right`. Output type follows the expression. Raw property type mismatch or absence yields null; null propagates through operations. No casts or SQL strings are expressions.
- Lookup table: `{"source":{"source":"event","key":"country"},"value_type":"string"}` with rows such as `{"US":{"type":"string","value":"United States"}}`. Source properties use `source` (`event`, `person`, `group`), `key`, and `group_type` only for groups. Exact string keys map through `lookup_rows`; absent/null/non-string sources and missing keys yield null. Every row must use the declared `value_type` (`string`, `number`, `bool`, `date_time`), with the same tagged value representation as insight filters.

Property-rule and lookup-table names are derived event-property names, referenced by `derived:<name>` in event-source insight filters, breakdowns and numeric/unique math keys. Raw keys remain unprefixed, including `$` reserved properties. Names are exact, case-sensitive, nonempty strings; the prefix is stripped exactly once. A name shared by a rule and lookup is ambiguous and must be rejected by compilation, not resolved by precedence. Derived references in person/group positions are invalid. Definition expression sources and virtual-event filters accept only raw properties, so derived dependencies and cycles are not permitted. Virtual events and actions are referenced by `virtual_event` and `action` series sources naming the definition; matcher event names remain raw, and a raw `event` series whose name starts with the reserved `virtual:` prefix is rejected with a typed error rather than counted as a raw event. Unknown, deleted, or ambiguous references are compiler errors, never silently treated as raw events/properties or null; deleting a definition does not rewrite saved insights. PUT permits forward/unknown consumers because it validates documents, not saved queries.

**Query-time definition resolution.** `turmeric-query` collects every definition an insight names in one place (`References::of_insight`, covering filters, series, breakdowns and math keys), reads them from the ClickHouse mirrors with `resolve`, and compiles with `compile_with_capability`; `compile_resolved` composes both against one trusted `ReadCapability`. The explicit project-reader entry points (`compile`, `compile_with`, `mirror_reads`) use the no-policy mapping; every request path selects the capability from the effective access context and keeps it for resolution, compilation and execution. Every insight kind compiled later MUST add its walkers to `References` and call this path rather than resolving definitions on its own. Each mirror read (`virtual_events`, `property_rules`, `lookup_tables`, `lookup_rows` inside derived-property expansion, and `endpoint_patterns` for Paths) selects the latest version per key with `FINAL`, excludes tombstones (`deleted = 0`) only after that selection, and carries the authenticated project's `project_id = {project:String}` guard on its own leaf; the compiler refuses unguarded mirror sources. Definition names, keys and values are bound parameters; only the closed expression grammar is expanded into compiler-owned SQL text. Resolution is retroactive: a definition version applies to all stored events in the queried range, and mirror reads are eventually consistent (§8.3), not read-your-writes. Failures are typed: `unknown-definition` (no mirror row), `deleted-definition` (latest version is a tombstone), `ambiguous-definition` (a derived name live as both rule and lookup), `invalid-definition` (a mirrored document that fails its kind's validation), `invalid-derived-reference` (person/group position or empty name) and `reserved-event-name`. Derived properties are materialized per event as a `derived_properties` JSON object and read exactly as `properties` is, so they work in filters, breakdowns and math; a null derived value is absent. Number values, including fractional ones, are read as numbers whether ClickHouse types the stored JSON number as `Int64`, `UInt64` or `Double`.

Test-account rules (§10) join the same collection. When an insight sets `filter_test_accounts`, `References::of_insight` also walks the project's stored `test_account_filters`, so an event-source `derived:<name>` rule resolves through the same mirrors as an insight filter. Unapplied rules add no references, so a rule that names a deleted definition does not fail an unrelated query.

Real-service acceptance for this path lives in `crates/turmeric-api/tests/definition_trends_services.rs`. Definitions are PUT through the authenticated API, the mirror worker's poll reconciles them, and the capability selected for that project compiles and executes Trends. It asserts exact results over events stored before the definitions, for virtual, action, rule and lookup filters and breakdowns, derived math, typed numeric lookups, the `unknown-definition`, `deleted-definition` and `ambiguous-definition` errors, hostile names and values, invalid documents as problem+json, a cross-project token's 404, and project B's same-named definitions never applying to A. `crates/turmeric-api/tests/restricted_insights.rs` is the focused secured-insight target: it provisions real restricted surfaces and runs resolution, compilation and execution of every landed kind through the same capability, including the API submit and runner path.

**Effective access context.** A data-read route applies the §10 access context
before it compiles or executes anything. After its existing scope/role check
and project authorization, it calls `Control::resolve_effective_access` with
the authenticated `Principal` and project. An `Unrestricted` context adds no
subject restriction; the project guard still isolates the read. A `Restricted`
context contributes every mandatory data-view predicate as an additional
filter on the same guarded event source, with the existing typed, bound, null
and person-latest-profile semantics, and hides every unioned column or JSON
key from the result (NULL/omitted, never passed through). User-supplied filters
may narrow the result further but cannot remove a mandatory predicate or
reveal a hidden selector. The opaque authority id and revision are the cache
and capability key: a context is not reused after any binding or active policy
version changes. This boundary is shared by the API, MCP and other read paths;
the compiler and route migrations consume it, and no read path may construct
its own policy lookup or an unassigned fallback.
`turmeric-chaccess` implements the same context natively as the restricted
ClickHouse credential of §10 ("Restricted native read surfaces"): its
`RestrictedDescriptor` carries the canonical event source and identity
dictionary names, and the enforcement there is authoritative. A native
descriptor never weakens or widens the result-level contract.
The trusted capability is the same object for resolution, compilation and
execution. `resolve`, `compile_with_capability` and `compile_resolved` consume
one `turmeric_query::ReadCapability`; its event source is `turmeric.events`
for the project reader and `<surface>.events` for a restricted credential, and
its identity dictionary is the canonical project dictionary. Every compiled
kind stores that binding. `Compiled::execute` and `execute_measured` refuse a
capability whose project, event source, identity dictionary or stored-column
projection differs, before sending SQL: a restricted compilation cannot be
paired with the project reader (which would bypass the mandatory population),
and a project compilation cannot be paired with a surface whose columns it
does not name. Hidden JSON keys are removed by the surface sanitizer, so
property reads keep the documented missing/null/type semantics through
filters, presence and negative comparisons, breakdown/top-N, formulas,
derived rules and lookup inputs, virtual-event and action matchers, held
values and sampling. Person profiles keep the latest-nonempty-profile rule:
sanitizing preserves only whether the raw document was empty, so a newest
profile whose keys were all hidden still wins and a raw empty newest profile
still falls back to the earlier nonempty one. A hidden physical column is
absent from the surface
projection; when the requested analysis needs one (including
`events.properties`, `events.person_properties` or a structural column such as
`events.ts`, `events.event`, `events.uuid`, `events.distinct_id` or
`events.session_id`), compilation returns a typed `restricted-input` error
naming the selector and feature instead of coercing the mask to an empty value
or reading raw storage. Analyses that do not need that column still compile
and run on the same capability.

- **Insight spec** (`spec/insight.schema.json`, versioned): the contract for every chart type. The UI edits specs, OpenTofu stores them, MCP agents fill them in, alerts and scouts evaluate them. v1 lives in `turmeric-query` as a tagged `insight.kind` of `trends`, `funnels`, `retention`, `paths`, `stickiness` or `lifecycle` (the §12 chart kinds; correlation and the other rows are not this document). Common fields are `version` (1), `date_range` (`absolute` or `relative`), `interval`, typed `filters` (operator plus typed values; the values are data and are never SQL), `filter_test_accounts`, `bots` (`include`, `exclude`, `only`), optional `sampling.factor` in `(0, 1]`, and optional top-N `limit` whose remainder bucket is the literal `other`. `validate` rejects a document that cannot mean a query: unknown version, a range that does not move forward or is empty, an interval finer than 1000 buckets, a formula that names a missing series letter or is not arithmetic over the series, a funnel with fewer than two steps or an exclusion outside them, retention brackets that are not strictly ascending, a path with no anchor for its direction, and a path-cleaning alias whose `\1`..`\9` names a group the pattern does not define. Failures are [`InsightError`](../crates/turmeric-query/src/error.rs), mapped to an RFC 9457 problem (`urn:turmeric:insight:<code>`, status 400) whose schema is `$defs/InsightProblem` in the same file. `spec/examples/insight-*.json` is one valid document per kind. The schema is generated from the types and fails CI when stale (`UPDATE_SPEC=1 cargo test -p turmeric-query insight_schema_is_current` rewrites it). This crate does not compile SQL.
  Trend formulas accept series letters (`A` through `Z`), decimal literals (`12`, `1.25`, `.25`), binary `+ - * /`, unary signs and nonempty parenthesized expressions. Whitespace separates tokens; implicit multiplication, exponent notation and trailing decimal points are not accepted. Validation checks complete operand/operator syntax without evaluating the expression.
- **`turmeric-query`** compiles a spec to ClickHouse SQL. It adds the project guard, resolves identity via `dictGet`, expands virtual events, property rules and lookup tables, applies the bot taxonomy, buckets in the project's timezone, compiles ordered funnels from per-level windows over distinct occurrences and strict funnels from a per-row contiguous chain walk, rather than native `windowFunnel`, applies top-N with "other", substitutes materialized columns, and applies opt-in sampling with extrapolation (labelled in the UI). Compilation is not part of the spec contract above.
  Materialized substitution is one compiler-owned convention. An exact raw
  event read of `$current_url`, `$pathname`, `$host` or `$event_type` uses
  the matching `prop_*` column (§8.1) for the string extraction. Presence,
  JSON type and every non-string comparison still read `properties`, so a
  missing key, an explicit null, an empty string and a wrong JSON type stay
  distinct: the stored `''` is not presence. Arbitrary keys stay
  `JSONExtract`. Person snapshots and `derived:<name>` read their own JSON
  even when the key text matches an allowlisted event key, so they never see
  the physical column. A person filter's snapshot is aliased to `properties`,
  so the accessor follows the filter source and substitutes only an event read.
  A request cannot name a column or supply SQL.
  The guarded events leaf projects the four columns explicitly. A sampled
  wrapper's `SELECT *` and a derived `base.*` keep only columns the inner
  select projected. The accessor is capability-owned: `PropertyAccess::
  StoredColumns` for the project reader and `JsonOnly` for a restricted
  surface. A restricted surface does not contain the columns, so its compiled
  SQL reads the surface view's sanitized `properties` and `person_properties`
  and never names a physical alias, including one that would bypass a hidden
  logical key. The same choice reaches every property expression: filters and
  presence/negative comparisons, breakdown/top-N, unique-property and numeric
  math, derived rule and lookup inputs, virtual-event matchers, held values
  and formulas. Row policies on `turmeric.events` may use the stored column,
  because that table carries it and the policy is evaluated before the surface
  mask. `ReadPlan` validates the capability's event and identity sources and
  requires the identity dictionary to be the project's canonical
  `person_identity_<project>` (a foreign, stale or project-wide name is a
  compile-context refusal), and `Compiled` stores the resulting binding;
  execution refuses a capability whose project, event source, identity
  dictionary or property projection differs.

  Sampling is opt-in and lives on the shared guarded event source, so every
  compiled kind uses it. Absence and
  `sampling.factor = 1` are exact: no predicate and no sampling metadata.
  An explicit factor in `(0, 1)` keeps an actor, and therefore all of that
  actor's events, when `cityHash64(project_id, actor) % 1000000` is below
  `round(factor × 1000000)`. The actor is the resolved identity: the distinct id
  until an identity merge, so a merged person is one actor across every device
  that resolves to it. Events with no distinct id share the empty identity, which
  every person-based count already treats as one person, so that anonymous
  traffic is kept or dropped as one unit.
  Group keys are not the sample unit; group aggregation and group breakdowns
  have no store yet. Sampling whole actors keeps a funnel conversion, a
  retention return and a lifecycle transition together. Independently sampled
  event rows would not.
  Additive counts are extrapolated by `1000000 / kept_slots`, where
  `p = kept_slots / 1000000` is the effective factor. Each actor is kept with
  probability `p` over the hash, so an additive count `C = Σ c_a` over actors is
  estimated by `C_S / p`, whose expectation is `C` over the hash salt; a fixed
  project and factor select one deterministic sample. The additive counts are
  event totals, distinct persons, sums (fractional and negative sums are scaled
  too), and the actor counts of funnels, retention, stickiness and lifecycle,
  including cohort size and the negative dormant count. Trends scales them in
  SQL, so a formula or a cumulative total reads the estimates; funnel,
  retention, stickiness and lifecycle integer counts are scaled in Rust and
  rounded to the nearest integer, halves up. Distinct sessions and distinct
  property values are not additive over actors (a session can span actors; a
  value can be held by several), so their sample counts are unscaled and are
  lower bounds. Paths counts sessions, which are not additive over actors either,
  so a sampled path keeps a session only when every actor in it is kept and
  reports that session count unscaled: dividing it by `p`, or dropping one
  actor's events and closing the sequence across the gap, would invent an edge.
  Averages, extrema, quantiles, funnel conversion rates and
  conversion times are computed on the kept actors and are not multiplied.
  A formula is evaluated over its inputs as the query returns them: an additive
  input is already scaled and an unscaled input is its sample count. So `A + B`
  and `A × 100` over totals are scaled by `1 / p`, a ratio of two additive
  inputs keeps the sample ratio since `p` cancels, and `Total / UniqueSessions`
  is `(C_A / p) / sessions_S`.
  A sampled result carries `sampling`: `requested_factor`, `effective_factor`
  (`kept_slots / 1000000`, the rate the counts were scaled by), `kept_slots`
  and `method: "actor"`. An exact result omits it. The UI and MCP label an
  estimate from that object.
  The public `compile(&Insight, CompileContext) -> Result<Compiled, InsightError>`
  boundary revalidates the document and dispatches by insight kind. Currently
  `Compiled::Trends(CompiledTrends)` supports event Trends counts, exact unique
  persons/sessions, numeric sum/avg/min/max/median/percentile and exact unique
  property values, `Compiled::Funnels(CompiledFunnels)` supports Funnels with
  event, virtual-event and action steps, exclusions, a held property,
  event/person breakdowns and conversion timing,
  `Compiled::Retention`/`Compiled::Stickiness`/`Compiled::Lifecycle` support
  those three charts for event, virtual-event and action actors, and
  `Compiled::Paths(CompiledPaths)` supports Paths (below).
  Context validation, typed parameter binding and absolute/relative date-window
  expressions are shared; each compiled kind owns its SQL and result decoder.
  Unsupported features return `InsightError::Unsupported`, never partial
  results. Context carries the authenticated `ch_project_id`, stored IANA
  timezone, the project's stored `test_account_filters`, the events leaf (the
  base table, or the restricted reader's surface view) and one deterministic
  UTC clock instant; it is not document input.
  Every table leaf is a project-guarded structural source, including nested
  sources. All values use typed named HTTP query parameters. Only compiler
  expressions and the validated identity dictionary name enter SQL text.
  Absolute RFC3339 bounds are `[since, until)` instants at millisecond precision.
  Relative N-unit windows start at the current local calendar unit boundary
  minus N-1 units and end at the supplied clock instant (Monday-start weeks).
  Buckets use `toStartOfInterval` in the project timezone, preserving DST days.
  Week and month keys are the project-timezone midnight of the bucket start: a
  Date is zoned, not read as UTC midnight.
  `Compiled::execute(reader)` takes the authenticated `ReadCapability`'s
  ClickHouse client and returns the result only. It sends the statement
  unguarded, with the reader's own settings.
  `Compiled::execute_measured(reader, query_id, max_execution_time,
  lease_not_after, budget)` is the same call and also returns the insight
  query's `read_rows`. `query_id` is the attempt's stable ClickHouse id, or
  absent for a direct execution; `max_execution_time` is the server-side cap
  in seconds, or absent to leave the reader profile's own cap. Both are client
  settings, applied before the kind-specific query, so a caller does not
  match on kind to set them. `lease_not_after` is the attempt's lease
  deadline: set, it wraps the statement in the start guard (§11, "Query
  execution") and subtracts the guard's own row from the count; absent, the
  statement is sent as `execute` sends it. `budget`, when set, is the compact
  JSON cap of the `QueryResult`. Every kind charges that JSON as it appends a
  series, step, cohort, bucket or interval, including the sampling object and
  counts scaled after the read, and drops the piece that does not fit. A
  trends series and a retention cohort are reserved as their compact JSON
  before the series, cohort or next bucket or value is stored, and that
  reservation is replaced by the finished element's charge. The read stops,
  so the tree never holds the oversized piece. A dimension repeated on every
  input row is stored once, inside the series or step, and is reserved with
  that piece. `None` is the direct compiler path and adds no limit. The API
  runner passes the 1 MiB job cap (`ResultBudget::job`).
  A local refusal is `is_result_too_large` and the runner records
  `result_too_large` (HTTP 422). It is not matched from ClickHouse's error
  text. The completion call still refuses a stored success over 1 MiB or
  containing U+0000. The runner uses `execute_measured` and passes the
  deadline. A `readonly = 1` reader refuses a `max_execution_time` that
  differs from its profile, so the runner passes none. The budget is not a
  per-query setting.
  Execution does not provision credentials, cache, or create async jobs.
  It returns `QueryResult::Trends(TrendsResult)` for Trends. The result boundary
  serializes without an envelope or kind tag, preserving the Trends wire shape.
  `TrendsResult` returns input-ordered series with zero-based index, original
  event label and ascending `{start_ms, value}` buckets (UTC epoch milliseconds).
  A formula replaces those series with one series at index 0 whose label is the
  original formula text. Values are JSON numbers (integer counts or fractional
  math); undefined math is null. Numeric math excludes missing, null and
  nonnumeric JSON values; sum explicitly coalesces an all-null aggregate to
  zero. Median and percentiles use exact inclusive interpolation. Unique
  property counts exclude missing/null and retain JSON type distinctions.
  Property keys, comparison values, percentile levels and formula constants
  are named parameters, not SQL fragments. Formula text never enters SQL: the
  compiler parses the validation grammar into a tree of series references,
  bound Float64 constants, unary signs and binary `+ - * /`. `*` and `/` bind
  tighter than `+` and `-`, and both associate left to right. Parentheses and
  unary signs accepted by validation compile unchanged.
  Transformations apply in a fixed order. Each input series is aggregated per
  window first. A formula then aligns inside each window independently: the
  union of that window's buckets, and with a breakdown the union of its
  dimensions. `cumulative` then replaces each window's values with a running
  total. `compare_previous` aligns last.
  Formula alignment is the union of buckets, and with a breakdown the union of
  dimensions, ordered as the breakdown contract orders dimensions and then by
  ascending bucket. A bucket present for any input series is present for the
  formula. An omitted count, unique or sum is zero; an omitted avg, min, max
  or quantile stays null, and null propagates through every operator. Division
  by zero or by null is null, not infinity and not a query error. A bucket
  whose formula is null is omitted. A breakdown dimension that is null in
  every aligned bucket of both windows is omitted, so disjoint categories
  across event series do not invent empty series. Different events with
  disjoint buckets still align: the missing count side is zero.
  A running total restarts for every output series, breakdown dimension and
  window. It sums the values of that window in ascending bucket order,
  including buckets that later alignment drops. Null stays null and does not
  add; the next number continues from the last defined total, so a gap does
  not reset the total. Integer inputs remain JSON integers until a fractional
  value appears.
  `compare_previous` adds `previous` to each series: the same aggregation,
  formula and running total over the immediately preceding window of equal
  length. Without it, `previous` is omitted. The previous window is half-open
  and adjacent. For both absolute and relative ranges, duration is the exact
  elapsed time from the selected start to the selected end (captured `now` for
  relative ranges). Previous bounds are `[start - duration, start)`. Relative
  starts still use the project-timezone calendar rule, including partial current
  units and DST; the previous window must not substitute N complete units for
  that exposure. Bucket boundaries remain project-timezone calendar boundaries.
  Each previous bucket is shifted forward by the exact duration and kept only when the
  shifted instant equals a current bucket of the same series and breakdown.
  A previous-only bucket, and a previous bucket shifted onto a missing current
  bucket, are omitted. Current buckets stay at their own instants and are not
  dropped because the previous side is empty. Alignment happens after the
  running total, so omitting an unaligned bucket does not change the totals of
  the buckets that remain.
  Event and person property breakdowns return one series per observed dimension,
  retaining the input series index and event label. A formula keeps one series
  per aligned dimension and the formula label. Each has `breakdown` tagged
  by `kind`: `missing`, `value` (with the original JSON `value`, including null),
  or synthetic `other`. `breakdown_label` is `(missing)`, the JSON serialization
  of the property value, or literal `other`, respectively. Thus the string
  property `other` has label `"other"` and is never the folded remainder.
  Without a breakdown these fields are omitted. Dimensions sort missing first,
  then synthetic other, then lexicographically by raw JSON bytes; buckets within
  each dimension ascend by UTC instant, current window before previous. Person
  breakdowns use the same latest identity-resolved nonempty snapshots as person
  filters; absent snapshots are missing. Top-N is per input series and per
  window across that window, ranked by that series' math descending (undefined
  last), ties by dimension bytes. The UInt32 limit and property keys are bound
  parameters. Remaining raw rows fold into synthetic other before bucket
  aggregation: distincts, averages and quantiles are recomputed, not summed
  from group aggregates. No remainder is emitted when every dimension is
  retained. A formula then aligns those folded series inside the window.
  A limit without a breakdown, and group and cohort breakdowns, remain
  unsupported.
  Event filters read `properties`; person filters read the latest nonempty
  `person_properties` snapshot by `(ts, uuid)` across guarded events grouped by
  resolved identity, independent of the chart window. There is no separate
  profile table yet: the event writer stores an `$identify` event's properties,
  minus `$anon_distinct_id` and `$edge_anon_distinct_id`, as that row's
  `person_properties`, and every other row keeps the empty default. People
  without snapshots match `is_not_set` only.
  Filters combine with AND; values within a filter combine with OR. Negative
  operators negate that combined match, excluding missing/null properties.
  Types do not coerce (numeric strings and booleans are not numbers); date-time
  comparisons parse RFC3339 strings as UTC instants at millisecond precision.
  Presence means an existing non-null JSON value. Group filters remain
  explicit unsupported errors; a group's test-account filter is refused on save.
  A regex rule's pattern is verified by the engine that will run it: the
  settings write probes ClickHouse `match` with the stored value, refuses a
  pattern the engine cannot compile with a 400 and stores nothing, and
  refuses the write (503) when the engine cannot be reached rather than
  storing an unverified project-wide rule.
  `bots` applies the bot taxonomy at the same guarded event read, for every
  compiled kind. Ingest decides each new row from server-owned inputs: it drops
  any client `$bot`, `$device_type` or `$raw_user_agent`, writes `$bot` as a
  boolean (true when the User-Agent matches the closed list in
  `turmeric_protocol::bots::SIGNATURES`, or woothee reports the crawler
  category), and writes `$device_type` from the User-Agent category alone
  (`bot` for a crawler). The User-Agent is classified and then discarded: it is
  client text, no query reads it, and storing it would copy a credential or an
  arbitrary secret into every event of the batch. A client `$raw_user_agent` is
  dropped. At query time an event is automated when `$bot` is a boolean true,
  or when `$device_type` is `bot`. Ingest writes both from the same
  server-owned User-Agent facts for every new row, so a signature match that
  woothee reported as desktop is still automated. Rows stored before `$bot`
  existed carry no server flag: their `$device_type` still marks woothee
  crawlers, and a headless browser woothee reported as desktop has no
  remaining evidence and stays a human row. Ingest did not overwrite a client
  `$bot` or `$device_type` before this change, so a pre-change row that a
  client marked cannot be told apart from a server verdict; a client `$bot`
  counts as one. `include` adds no predicate, `exclude` keeps the rows that
  are not automated, and `only` keeps the rows that are. A missing property is
  not a bot.
  `filter_test_accounts` ANDs the negation of the project's stored
  `test_account_filters`, which combine with OR. Person filters use the same
  identity-resolved snapshot as other person filters; event filters read the
  row. An empty list matches nobody, so the flag excludes nothing until the
  project sets its own rules. One project's filters never apply to another.
  Sampling is the opt-in actor sample described above. `bots` and
  `filter_test_accounts` are applied on that same sampled leaf, including the
  person snapshot a test-account rule reads, so turning either off never
  widens the sample and turning either on never reads an unsampled snapshot.
  Factor `1` and a missing factor stay exact.
  Definition series and derived properties are
  resolved and expanded as specified under "Query-time definition resolution".
  An outer query orders the entire
  series union. Empty buckets are omitted; display is presentation-only.
  Row policies and reader resource limits remain mandatory defense in depth.
  Real-service acceptance lives in `crates/turmeric-query/tests/{compile,breakdown,formula,compare}.rs`:
  deterministic event fixtures exercise `Compiled::execute` with provisioned
  project reader credentials, including every math variant, typed event/person
  filters, identity dictionary reloads, Berlin DST, project isolation and hostile
  parameter keys/values. Ranking cases check total conservation and recomputation
  of non-additive math; the combined top-N/formula/cumulative/comparison case
  checks transformation order. Golden SQL and the unguarded-source negative test
  complement those consumer-visible results. With the required service URLs set,
  run `TURMERIC_REQUIRE_SERVICES=1 cargo test -p turmeric-query` to prohibit skips.
- **Funnels**: steps are event, virtual event or action definitions, resolved
  and expanded through the shared definition path; derived event properties
  work in filters, `hold_constant` and event breakdowns. Steps group by the
  identity dictionary's resolved person. `ordered` allows intervening events
  and repeated occurrences. Each entry can start an attempt and the farthest
  reached level wins per person; a later entry does not discard a chain that
  is still inside its conversion window. One physical occurrence fills at
  most one sequential position, including when a repeated label, the same
  definition, or an overlapping virtual event or action could match several
  steps. A repeated step therefore needs a later distinct occurrence. Rows
  are ordered by whole second, then earliest matching step index, then UUID,
  and that stored identity is the equal-time order.
  A plain ordered funnel and one with exclusions, a held property, a
  breakdown or conversion timing use the same occurrence assignment, so an
  option does not change which occurrences match; `hold_constant` and an
  exclusion then cut the winning attempt as described below, and a breakdown
  or conversion timing only attributes or times the same attempt. The
  assignment is one running chain per level: each step takes the latest
  earlier occurrence that extends the previous step inside that chain's own
  conversion window.
  An occurrence fills every position it can extend, each from the chains as
  they stood before the occurrence, and it also starts its own entry when it
  matches the first step. One occurrence still occupies one position of each
  chain, because the chain it extends cannot already contain it.
  Among chains that reach the same level, the earliest completion wins. Both
  the plain and the optioned ordered funnel compute one window per step over
  the person's canonical occurrence order: each level takes the latest prior
  completion of the previous level and applies that chain's own conversion
  window. A plain funnel keeps only the current entry, match flag and
  farthest level, so its retained state is linear in the history and the
  step count. An optioned funnel also retains, for each occurrence and level
  it completed, the ordinal of the previous level's completion; a bounded
  recursive walk of at most `steps` pointer rows per person reconstructs the
  winning chain. Work is linear in the person's events times the number of
  steps (at most 26), and candidate histories are never copied per entry. A
  20,000-event identity and a 26-step identity execute this shared
  assignment; there is no per-event fold and no join that pairs or fans out
  entry histories.
  On the CI ClickHouse build a one-million-event, three-step plain funnel
  ran in 1.4 s under a 512 MiB per-query limit; the 26-step plain form ran
  in 6.8 s under 2 GiB. For the plain form, EXPLAIN PIPELINE shows one
  scan, then a sort and window per step and one aggregation, with no join,
  array fold or per-entry history. The 20,000-event real-service test
  bounds `read_rows` below 800,000; a 200,000-event 26-step optioned funnel
  ran in 23.8 s under 2 GiB.
  `strict` matches a contiguous run of each person's canonical history
  (whole second, then the lowest matching step index, then UUID). Level `k`
  is reached at a row when that row matches step `k`, each of the `k - 1`
  rows immediately before it matches steps `1..=k-1` in order, and the row's
  whole second is inside the first of those rows' entry window
  `[entry, entry + W)`. An event fills one position of an attempt: the next
  step of the same attempt is the following row, never the same one, so a
  repeated label or an overlapping virtual or action predicate still consumes
  a distinct occurrence. A row that matches step 1 is also a new level-1
  entry, including when it continues an attempt opened earlier. A row that
  matches no continuation ends every attempt that reached the row before it;
  exact contiguity means a later event cannot follow that attempt through
  the gap.
  The person keeps the farthest attempt and, on a tie, the attempt with the
  earliest entry in canonical order. A repeated label is a step like any
  other. `[A, B, A, C]` against `[A, B, A, C]` converts on its four events:
  the second A fills step 3 and is also a new entry that C does not
  continue. `[A, A, B]` against `[A, A, B]` converts on the first three
  events: the second A continues the first attempt to step 2 and is a second
  entry, and B continues the first attempt to step 3 while the second entry,
  whose next step is A, ends. `[A, A, A, A, B]` against `[A, A, A, B]`
  converts on events 2 through 5: the second A opens the attempt the third
  and fourth A continue. `[A, B, A, B, A, B, C]` against `[A, B, A, B, C]`
  converts on events 3 through 7: each later entry starts the attempt that
  the following pair continues. `[A, B, C, B, D]` against `[A, B, C, D]`
  stays at `C`: the repeated B is not the next step, so the attempt that
  ended on C stops and D does not follow.
  Virtual-event and action steps use the same predicates, so two steps that
  can match one raw event still take two occurrences; no event fills two
  positions of one attempt.

  The strict walk keeps one chain flag per level on each canonical row, read
  from the rows immediately before it, so its matching state is bounded by the
  step count. The option path's per-person aggregate keeps only the winning row
  and the preceding `count - 1` rows, one fixed-width value per step; it never
  buffers a person's event history.

  With options, ordered mode keeps the same per-level occurrence assignment as
  the plain path. Strict mode uses the chain walk above for both the plain and
  the option path, so adding an option never changes which persons converted.
  Both modes use one canonical row order, whole second then step index then
  UUID, both for the level and for locating each matched step; same-second
  steps convert in step order without increasing timestamps, and an
  equal-second unrelated event sorts before the step matches and so only
  interrupts a strict chain that was already live. Neither mode changes
  reader settings. `unordered` ignores
  order: a person reaches the largest prefix whose steps occur within one
  window, and per-person running latest timestamps determine the prefix at
  each event. Repeated unordered step definitions can share an occurrence. All
  modes truncate fractional seconds. Every mode compares an exclusive upper
  bound at whole seconds, so the documented window is half-open:
  `[entry, entry + W)` with `W = count × unit`. Units are elapsed seconds
  (minute/hour/day/week); `month` is an explicit Unsupported
  calendar-arithmetic error, as is a zero-length window. Concretely, a 1-minute
  window converts a step at `entry + 59s` and not one at `entry + 60s`.

  An exclusion names a step and a 1-based `after_step`: a matching event
  strictly after the winning attempt's matched timestamp of `after_step` and
  strictly before that of `after_step + 1`, compared at whole seconds, drops
  the conversion to `after_step`. It applies only when both steps were
  reached, so a matching event at either boundary, before the winning entry,
  after the last reached step, in an abandoned attempt or outside the gaps
  changes nothing. Several exclusions on one gap combine with OR and the
  earliest failing gap wins. An exclusion is Unsupported unless each of its
  matchers is provably disjoint from every funnel step on the same raw event.
  Two matchers are provably disjoint, and then allowed, when their ANDed
  filters cannot both hold for one value: the same key with disjoint `is`
  sets, an `is` set outside an ordered range, disjoint ordered ranges, an `is`
  set wholly covered by an `is_not` over the same key, or a presence
  contradiction: `is_not_set` against `is_set` or against any value filter
  over the same key. `is_set` proves no other disjointness, two `is_not_set`
  filters overlap, and a filter with no values proves nothing.
  Text, booleans and numbers never share a stored
  value, numbers compare as Float64 and instants at whole milliseconds. Text
  against an instant is not decided, so it counts as overlapping.

  `hold_constant` is an event or derived event property. Every matched step of
  the winning attempt must carry one equal typed JSON value. JSON numbers
  compare by value: `1`, `1.0` and `1e3` are one value. An integral Double
  below 2^64 holds its exact integer, so `1.152921504606847e18` equals the
  integer `1152921504606846976`, while integers a Float64 cannot tell apart
  (`9007199254740992` and `9007199254740993`) stay distinct. Other doubles
  compare by the text ClickHouse's reader formats for them, one text per
  distinct double. Strings, booleans and nulls do not coerce, and a missing
  or JSON-null value never holds; an integer beyond UInt64 reads as JSON null
  in ClickHouse's reader and so never holds either.
  The first step with a different value ends the chain at the previous step;
  a missing or null value on the entry step means the person did not convert.
  For an unordered funnel the chronological entry is the earliest matched
  occurrence, ordered by whole second and then UUID, and every matched step,
  including input step 1, is compared with that occurrence's value, so a
  mismatch at step 1 ends the chain before it starts. Person and group
  property references are Unsupported.

  `breakdown` is an event or person property. Ordered and strict funnels
  attribute the entrant by the winning attempt's entry event value; an
  unordered funnel uses its earliest matched occurrence, ordered by whole
  second and then UUID, and takes the dimension from that same row. A person
  breakdown reads the latest nonempty `person_properties` snapshot by `(ts,
  uuid)` per resolved identity, independent of the chart window, exactly as
  Trends does.
  Dimensions keep the typed JSON value, distinguish missing from a JSON null,
  and serialize as `breakdown` plus `breakdown_label` (`(missing)`, `other`, or
  the rendered value). A top-N `limit` ranks dimensions by entrant persons
  descending and then by dimension ascending; every other dimension folds into
  the literal `other`, so per-step persons across dimensions always conserve.
  Group and cohort breakdowns remain Unsupported. A funnel result holds at most
  100,000 step entries, dimensions times steps. ClickHouse returns no more rows
  than that, and an unlimited breakdown beyond it fails with a query error
  before expansion; a top-N `limit` bounds a large breakdown.

  `time_to_convert` adds, per step, `average_time_seconds` (mean) and
  `median_time_seconds` (`quantileExactInclusive(0.5)`; an even count averages
  the two central observations) of whole elapsed seconds from the winning
  attempt's entry to that step, over the persons who reached it. Ordered
  funnels take the person's farthest chain from the occurrence assignment.
  Each position is that chain's distinct occurrence, so the entry, the held
  values, the breakdown and the exclusion gaps all describe the same events.
  A stale entry that never completes supplies neither a timestamp nor a gap
  boundary.
  Strict funnels time the chain the contiguous walk keeps: the farthest level
  and, on a tie, the earliest entry second. That chain's level, step
  timestamps, held values, dimension and exclusion mask all come from the
  consecutive rows that produced it. A repeated label, including a repeated
  entry and an overlapping virtual or action predicate, is an ordinary
  predicate match and still consumes a distinct occurrence.
  Unordered funnels take the earliest event reaching the maximum prefix and,
  inside its half-open window, the earliest occurrence of each step, ordered
  by whole second and then UUID. Ordered and strict funnels measure from
  matched step 1, so their entry step is zero; an unordered funnel measures
  from its earliest matched occurrence. Same-second steps share one timestamp,
  so their step delay is zero. When requested, both timing fields are present
  for every step: an unreached step is an explicit null, while a plain funnel
  without `time_to_convert` omits them.

  The result is `QueryResult::Funnels(FunnelsResult)`, serialized without an
  envelope or kind tag as `{"steps": [...]}`. Each entry of `steps` has the
  zero-based input step `index`, the original event or definition `label`,
  `persons` that reached every step up to it, `conversion_rate` relative to the
  entry step of the same breakdown (`persons / entry persons`, null when
  nobody entered) and `drop_off` from the previous step (zero for the entry
  step). Steps nobody reached are present with zero persons. With zero
  entrants every count is zero, every rate is null and every drop-off is zero;
  an empty result set is therefore indistinguishable from a funnel that
  matched nothing, and the decoder emits all zero steps instead of omitting
  them. A zero-entry breakdown result omits the breakdown fields, and zero
  persons leave timing null. Persons without any event in the range do not
  enter. Sampling applies to the entrant population, so a kept actor's steps and
  conversion timing stay together and its counts are estimates as described
  above. Bot handling and test-account exclusion compile through the shared
  guarded event read described above. Group filters, group/cohort breakdowns,
  person/group hold constants, top-N without a breakdown and repeated
  ordered steps remain explicit Unsupported errors rather than ignored
  options. Strict repeated and overlapping steps are matched by the chain
  walk. Funnel SQL reuses the Trends filters,
  person snapshots, guarded sources and typed named parameters; no event name,

  above. Bot filtering, test-account filtering, group filters, group/cohort
  breakdowns, person/group hold constants, top-N without a breakdown and
  calendar-month conversion windows remain explicit Unsupported errors rather
  than ignored options. Repeated or overlapping steps are matched in every
  order mode: ordered assigns each position a distinct occurrence and strict
  keeps a contiguous chain whose positions are distinct rows. Funnel SQL
  reuses the Trends filters, person snapshots, guarded sources and typed named
  parameters; no event name,
  property key, dimension or filter value enters SQL text. Real-service
  acceptance lives in `crates/turmeric-query/tests/funnels.rs`, covering all
  order modes, the exact window boundary, exclusions at both gap boundaries,
  typed and missing held values, event and person top-N with `other`, per-step
  mean and median timing, virtual-event/action steps with derived properties,
  identity merge after a dictionary reload, project isolation, zero entrants,
  guarded physical sources, and hostile event names, keys and filter values.

- **Paths** (M5-10). `Paths` (`kind: paths`) is a session-scoped path: each session
  is one sequence, so no person resolution is involved and no identity dictionary
  is read. Its steps are the session's guarded events in `(ts, uuid)` order. A
  `$pageview` with a string `$pathname` is that path, and any other event is its
  name, including the SDK's own `$` events. A pageview without a path is not a
  step. Consecutive equal labels form one run, so repeated rows of one page
  collapse. The first endpoint pattern whose segments match the raw path names
  the pageview (`*` or `:name` matches one non-empty segment, other segments
  match literally; more literal segments win over fewer, then the pattern text),
  and the cleaning rules then run over that label in order: each replaces every
  match of its RE2 pattern with its alias, on page paths and on endpoint labels
  alike. Patterns and aliases are bound parameters, and `\1`..`\9` name capturing
  groups the pattern defines. A rule's growth factor is what its replacement can
  multiply a label by, counted as ClickHouse's replacement emitter writes it:
  `\\` is an escaped backslash that writes both bytes, while `\1`..`\9` names a
  capture whose copy costs a full input length per match; the group-validity
  scan reads `\\1` as group 1 regardless, so validity and output size are
  counted separately, and `\\0` is three literal bytes with no reference.
  Literal alias bytes cost one output byte per match. A pattern whose matches
  need at least m bytes makes at most len/m matches in a label of len bytes, so
  its factor is the literal bytes divided by m (rounded up), plus the
  references, plus one; a pattern that can match the empty string instead
  emits its literal output at each of the label's len+1 gaps, so its factor is
  twice its literal bytes plus its references plus one. (An empty label is
  one empty match, so an accepted empty-capable rule writes at most its literal
  bytes there.)
  That minimum length is RE2's, not the regex
  crate's: `\d`, `\w` and `\s` are ASCII there, so a class Rust's Unicode `\s`
  would call a four-byte match is one byte, and the factor uses the larger
  number. A zero-width assertion (`^`, `$`, `\b`, `\B`) consumes nothing, so a
  run of them before one byte still matches one byte. The product of the rules'
  factors must be at most 64, or the insight is refused as `path-expansion`
  before any query runs.
  At query time every Paths statement reads at most 1024 bytes of each event's
  `$pathname`, not only a pageview's: the page scan caps the extracted path at
  that bound and matches the endpoint patterns against the capped prefix for
  every event, then projects the label the window stages keep, so the raw path,
  the substituted base and the event name never ride a window and an over-long
  stored path costs no more matching than a capped one.
  The path is `JSONExtractString` of the bound `$pathname` key, not the stored
  `prop_pathname` column: a restricted reader is granted no `prop_*` alias, so
  the statement never names one, and a surface granted the raw JSON column runs
  the same statement. Admitted rows read the same text either way, because a
  pageview is a step only when the JSON value is a string and the stored `''`
  is not presence.
  A path or an event name longer than 1024 bytes is not a label: the scan
  replaces it with an empty one and keeps a flag, so no window stage holds the
  raw value. The flag travels to the step the label would have been, and the
  query fails only when the requested path actually carries that step — a step
  past `max_steps`, a session the anchor never reaches, and every other
  analysis are unaffected. An endpoint pattern that substitutes a short label
  for a long raw path does not escape the cap. Nothing is dropped silently.
  A session with more
  than 1000 steps in the window fails the query: the scan feeds a streaming
  rank and the cap, every window above the cap holds at most 1000 rows of a
  session, and any event sender can fill a session id of its choosing, so an
  uncapped session would hold the query's memory. In a sampled path the cap
  applies before the completeness decision, so a dropped actor's steps still
  count toward it and a session past the cap fails loudly instead of being
  discarded by that decision.
  The label budget is a running total over the grouped rows, streamed, so a query
  fails as soon as the result passes it, before any row is returned.
  Validation (`validate`, before any query) refuses an empty pattern and any pattern
  outside the RE2 subset in `crates/turmeric-query/src/re2.rs`: the `x`, `u` and `R`
  flags; `\u` and `\U` escapes; `\<` and `\>`, which RE2 reads as literal `<` and `>`;
  `\b{..}` and `\B{..}` bounds; Unicode property classes (`\p`, `\P`); class set
  operators, and a class nested in a class, which RE2 reads as literals; a counted
  repetition that is not canonical decimal (`{1, 6}`, `{01}`), which RE2 reads as
  literal text; a capture name outside ASCII letters, digits and `_`; a repetition
  of a repetition; a count above 1000; and nested counts whose product exceeds 1000.
  It also refuses a backslash other than `\0`..`\9` or `\\` in an alias — a
  trailing backslash, or a pair before anything but a digit, included — an alias
  group the pattern does not define (groups are counted in the parsed pattern,
  named groups included), `max_steps` outside 1..=20, and more than 32 cleaning
  rules or endpoint patterns. A group reference is found the way the engine
  scans a replacement: every byte, so a backslash before a digit names that
  group even after another backslash (`\\1` names group 1, `\\0` the whole
  match). The pattern must also parse as Rust regex syntax, so the accepted
  set is narrower than RE2's (for example `\Q..\E` is refused). Matching is RE2's
  (`\d`, `\w`, `\s` and `\b` are ASCII there). The check is syntactic: RE2's
  compiled-size cap is not modelled, so a very large pattern can still fail the
  query. The live test in `tests/paths.rs` compiles every accepted pattern in
  ClickHouse.
  Anchors: a forward path starts at the first run matching `start`; a reverse path
  starts at the last run matching `end` and reads backwards. The anchor matches the
  raw path or event name, not the cleaned label. A `PathPoint::Event` names the
  raw event, so a stored name beginning with `virtual:` anchors a path; the
  prefix is reserved only where a point type can name a virtual event, and a
  path point has no such variant. A URL or event point longer than 1024 bytes
  is `path-point-label`: no step can carry a longer label, so the point would
  match nothing. The optional opposite point stops
  the path inclusively at its nearest match after the anchor in path direction; a
  session that never reaches it runs to its end. A session with no anchor match
  contributes nothing. Positions are relative to the anchor run, which is position
  zero, and run to `max_steps`. An endpoint point names a saved definition, read
  from `turmeric.endpoint_patterns` FINAL, guarded by the project, through the
  shared `References` / `resolve` path; a tombstoned anchor is `deleted-definition`
  and an unknown one is `unknown-definition`. The statement never names the table.
  Definitions: the statement applies every live pattern the project saved, read
  from the same mirror (latest version with `FINAL`, tombstones excluded, project
  guarded), whether or not the insight lists it. A project keeps at most 32 live
  saved patterns (§8); a project over that is refused with `saved-pattern-limit`,
  and its mirror read returns at most one row past the limit. Each entry of
  `endpoint_patterns` is also read: a tombstoned latest version retires the name
  and applies nothing; a name with no row at all is its own pattern text and
  applies as written. A saved name applies as its own text whether or not it
  starts with `/`. A name the insight lists, or an endpoint anchor, must be an
  absolute path, and any other name is `invalid-definition`.
  Filters, the date range, the project timezone and the structural guard are the
  shared helpers. A derived event filter reads the shared derived source, and
  sampling marks that source rather than replacing it, so the filter's column
  is still there. A person filter's profile is the unsampled leaf: sampling it
  would drop one actor's events before the completeness check saw them. The
  page scan itself is read once. It carries each row's sampling decision, its
  insight-filter match and its audience match (`bots`, `filter_test_accounts`)
  as data; the completeness window runs over the scan's unfiltered step rows
  and flags a session any dropped actor touches, and only after that decision
  are those matches applied, so a person, derived or audience predicate
  cannot remove a dropped actor's rows before the window has seen them. A
  path is one sequence per session,
  so the sample keeps a session only when every actor in it is kept: dropping
  one actor's events would remove an intermediate step and invent the edge
  across it. Session counts are not additive over actors, so the node, edge
  and drop-off counts stay the sample's own counts and are not divided by the
  factor; the result still carries the sampling estimate so the UI can label
  them as a lower bound. Absence and `factor = 1` are exact and omit it.
  Top-N is Unsupported; `bots` and `filter_test_accounts` compile as the same
  guarded predicates as every other kind.
  Result: `QueryResult::Paths(PathsResult)`, serialized without an envelope as
  `{"nodes": [...], "edges": [...]}`. A node is `{index, label, sessions, drop_off}`:
  `sessions` is the sessions whose path includes that position, and `drop_off` is
  those whose path ends there (no next position). A session that continues past
  `max_steps` is in neither count. An edge is `{source: {index, label}, target:
  {index, label}, sessions}`, one per (source position, source label, next label)
  with at least one session, emitted only from positions below `max_steps`. Nodes
  sort by position then label; edges by source position, source label, then target
  label. Below `max_steps` the statement returns one row per (position, label,
  next label); at `max_steps` it returns a label's drop-offs and continuations
  as two counted rows, never one row per continuation, so a wide tail cannot
  grow the result and every session that reached the position is counted. The
  edge counts and drop-offs are computed in ClickHouse and Rust only folds
  them; a result above 100,000 rows fails with a query error, as funnels do. A
  result above 256 KiB of decoded labels fails with a query error too: the
  statement totals the labels of the whole result and names the budget in its
  error, so no rows are returned. Real-service acceptance is
  `crates/turmeric-query/tests/paths.rs`: golden forward and reverse SQL, exact
  nodes and edges for forward, reverse, end and start stops, cleaning that
  merges two user URLs, a live saved pattern applied whether listed or not, a
  tombstoned one ignored beside an inline pattern with no saved row, a saved
  endpoint anchor, cleaning of an endpoint label, `max_steps` truncation counting
  every session that reached the last position, duplicate collapse, a hostile path
  value, an empty anchor, the label-budget refusal, project B isolation including its
  endpoint rows, guard inspection, and validation of hostile regexes and aliases.

- **Query execution** (M5-13b). The API role's `turmeric api` process runs the
  executor beside the HTTP server. A separate role was rejected: the worker
  has the writer client only, and project reads must use the mounted
  `ReaderFactory` the API already loads (`[clickhouse] readers`, spec §10,
  §19). With no manifest the API still serves, and it claims no jobs.
  Credentials are not stored in Postgres and are not rotated per job. Each
  attempt resolves the recorded principal's effective access: an unrestricted
  context uses the explicit project reader, while a restricted context needs
  the descriptor bootstrap published for that authority. The runner reads it
  from the mounted document; it does not re-verify private ClickHouse objects
  with the writer. A missing, stale or unpublished restricted context fails
  that job with `reader_unavailable` and never
  falls back to the project reader or the writer. Before execution and again
  before delivering a result the runner calls `ReadCapability::check` (or
  `check_current` for the operator path), so a replaced document, revoked
  entry or changed authority is observed by an already-issued client.
  Each attempt is `compile_resolved(capability, insight, CompileContext)` then
  `Compiled::execute_measured(capability, ...)`, both with the capability the
  mounted descriptor selected; the compiled binding refuses any other.
  `CompileContext` carries the project's `ch_project_id`,
  its stored IANA timezone and one UTC instant captured for that attempt.
  The runner does not match on insight kind, so a kind compiled later is
  executed by this same path. Kinds that are still `Unsupported` fail the job
  through that path, with the insight problem's code. Definition versions
  stay inside resolution: each mirror read uses `FINAL` and the latest
  version. The stored `result` is the `QueryResult` JSON only, so a later
  cache keys off the same compiler rather than a version copied here.
  The attempt's `ch_query_id` (`turmeric-` plus the lease token's 32 hex
  digits) is sent as ClickHouse `query_id`, with `wait_end_of_query=1` so the
  response summary is final. The attempt sends no `max_execution_time`: the
  `turmeric_ro` profile's 120 seconds is the time limit for a query that
  started while its lease was valid. A `readonly = 1` reader refuses any
  per-query value that differs from its profile (ClickHouse code 164, checked
  on 26.6), so the runner sends none. The profile also sets
  `max_rows_to_read` to 1,000,000,000. That is the scan cap. The profile is
  `readonly = 1`, so an attempt cannot raise or lower it, and the executor
  does not change the shared profile per job. A scan violation fails the job
  with problem code `scan_limit` (HTTP 422); exceeding the time limit fails
  it with `execution_time`. Neither problem quotes the insight or the SQL.
  The start guard is the lease deadline the holder holds when it sends the
  query (`lease.expires_at`). `Compiled::execute_measured` wraps the statement
  as `WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > <deadline ms>,
  'lease expired')) AS lease_guard SELECT * FROM (<sql>) WHERE lease_guard = 0`.
  The check is a scalar subquery, which ClickHouse evaluates during analysis,
  before any scan, so a start after the deadline fails in milliseconds with
  code 395 and never appears in `system.processes`. A bare `WITH throwIf(...)`
  without the scalar subquery does not: on an aggregated scan it is not
  evaluated up front (observed to run for more than 90 seconds on 26.6). The
  outer `WHERE` references the alias, because an unreferenced `WITH` alias is
  never evaluated. The wrapper keeps the inner columns, rows and order. The
  scalar subquery has no `FROM`, which ClickHouse counts as one row of
  `system.one`; the reported `read_rows` subtracts that one row, so a guarded
  run counts the same rows as the same statement unguarded. A refused start
  ends the attempt as lost only when the error is a ClickHouse `BadResponse`
  whose body begins `Code: 395. DB::Exception: lease expired: while executing
  'FUNCTION throwIf(` (ClickHouse 26.6). The match is anchored to the start of
  the body because a value is bound into the statement, and an analysis error
  echoes the substituted statement anywhere in its text. A substring match
  would let an insight value that carries the guard's words, or that carries
  the whole refusal line inside a different error, end a live attempt as lost.
  The real error would then be discarded and the job retried until it failed
  as `lease_expired`. The lease is gone, so the attempt records nothing
  further.
  The deadline is the value copied before the query, so a renewal during the
  query does not move it.
  The lease TTL is 30 seconds (inside the 1 to 3600 second grant range). The
  holder renews at half that interval. One missed renewal still leaves the
  lease valid; a second misses it and the next claim recovers the attempt.
  The claim loop itself waits on `query_job_listener`, not on a timer: an
  enqueue, a completion, a cancellation, an orphan acknowledgement, a recovery
  and a cap change each wake it at once, so a freed slot is refilled and an
  idle job starts immediately. `POLL_INTERVAL` (2 seconds) is only the wait
  timeout: the listener is reconnected whenever its connection is lost, and
  while it cannot connect the timeout alone bounds the wait, so the loop
  degrades to polling and never stalls. Before every claim the executor
  drains `next_orphan_query`, which lists an orphan only once
  `orphan_not_before` has passed (§8.3). It runs
  `KILL QUERY WHERE query_id = '<orphan>' SYNC` on the writer client (a
  reader cannot, because `readonly = 1`), then reads `system.processes`. Only
  an empty read acknowledges the orphan with `acknowledge_orphan_query`. The
  kill is retried until that read is empty. A denied kill, an unreadable list
  or a query still listed after the retries leaves the orphan in place: its
  job stays unleasable, and the drain stops there and retries it on the next
  pass. An acknowledgement before the fence changes nothing. An id that is
  not `turmeric-` plus 32 hex digits is never killed and never acknowledged.
  The writer therefore needs `KILL QUERY ON *.*` and
  `SELECT ON system.processes`, granted by aether (§19). Checked on 26.6: a
  user without `KILL QUERY` gets `ACCESS_DENIED` and the query keeps running;
  with `KILL QUERY` the statement reports `finished` and the query leaves the
  list. Without `KILL QUERY` an orphan is acknowledged only after its own
  query ends, which the profile bounds at 120 seconds.
  The writer also needs `dictGet ON turmeric.hidden_keys`, granted by aether
  (§19), so materialized sanitizer columns can evaluate `dictGet` on insert; no
  surface `dictGet` is required.
  Cancellation of a running attempt drops the lease, sets `orphan_query_id`
  and sets `orphan_not_before` to `greatest(lease_expires_at, now())` plus
  the 10 second fence, because the holder may still start a query until that
  deadline. The holder's next renewal returns `LeaseLost`; it kills the query
  and records nothing further, and the orphan drain acknowledges the kill
  once the fence has passed. A cancel that wins before the insight query is
  sent never sends it: the executor renews immediately before
  `Compiled::execute_measured`, and a lost lease returns without contacting
  ClickHouse. A query that does get sent carries the deadline, so one that
  arrives after it is refused before it registers. Completion that loses the
  race gets `LeaseLost`, discards the result and kills the query id.
  Shutdown stops claiming, kills every query id the process still has in
  flight, and does not complete those leases. The next claim's expiry
  recovery requeues them, or fails them at `attempts = 3` with
  `lease_expired`, and the orphan drain kills anything still running once
  the fence has passed.
  A result over 1 MiB or containing U+0000 is stored as the failure
  `result_too_large` or `result_not_storable`, by the completion call. The
  runner also refuses before that call: `execute_measured` is given the same
  1 MiB compact-JSON cap. Every kind charges it as the result is assembled,
  after scaling, and drops the piece that would pass it. A trends series and a
  retention cohort are reserved before each bucket or value is stored, so the
  piece that crosses the cap is not kept and the read stops. A dimension
  repeated on every bucket row is stored once and reserved with its series.
  That refusal is the same
  `result_too_large` problem. The completion check remains, so a result that
  fits the decode account and then fails to store still fails the job. Direct
  `Compiled::execute` passes no budget. The funnel step-entry cap of 100,000
  is unchanged for that direct path and is not this byte cap. One funnel step
  is larger than the job cap divided by 100,000, so a job that would hit the
  entry cap has already been refused on the byte cap.
  Lifecycle telemetry, through `turmeric-telemetry`, is
  `turmeric.query.job.queued_duration` and `turmeric.query.job.run_duration`
  (histograms, seconds, label `outcome` of `succeeded`, `failed`,
  `cancelled` or `lease_lost`), `turmeric.query.job.rows_read` (counter: the
  insight query's `read_rows` from its `X-ClickHouse-Summary`, counted for
  succeeded attempts only, because the client cannot read an error response's
  headers; resolution's mirror reads are not counted, and a guarded run does
  not count the guard's own row; `system.query_log` is not
  read, since it can be disabled and flushes asynchronously) and
  `turmeric.query.job.cancelled`
  (counter). The cancellation counter is incremented once, when an orphan is
  acknowledged, not when the holder observes the lost lease, so two runners
  draining the same orphan count it once. A shutdown that abandons a lease
  records `lease_lost` and is counted as cancelled only when recovery's drain
  later acknowledges its orphan. A span `query.job` records the same outcome
  and nothing else. It instruments the attempt future, so it is current only
  while that future runs and it closes when the future finishes, including
  when the task resumes on another worker. A span entered for the duration of
  the attempt would stay entered across its awaits. No label or span field
  carries the project, the principal, the insight or the query id. The result
  cache is specified under "Query result cache" below.

- **Query-job HTTP API** (M5-13c). Three routes under `/api/v1/projects/{project}`,
  where `{project}` is the database UUID resolved like the other project routes:
  `POST /queries`, `GET /queries/{id}` and `DELETE /queries/{id}`. Scopes are
  `query:read` (viewer) for submit and read, and `query:write` (member) for
  cancel, both added by `007_query_scopes.sql`. A missing scope is 403; a
  cross-tenant or pin mismatch is 404, and so is a job of another project, as for
  definitions.
  - Submit takes the body as an insight, parses it with `turmeric_query::parse` and
    compiles it with `compile_resolved` against the read capability selected from
    the principal's effective access context (the project reader for an
    `Unrestricted` context, the provisioned restricted surface otherwise), stored
    timezone and one UTC instant. A malformed document, a version or validation
    failure, an unsupported kind, an unknown definition or a typed
    `restricted-input` refusal is 400 with the insight problem
    (`type` `urn:turmeric:insight:<code>`), and nothing is queued. A project with
    no mounted reader, or a definition mirror that cannot be read, is 500; a
    restricted context without a ready published descriptor is 503
    `reader_unavailable`. Otherwise the job is queued and the 202
    carries its `Location` and the envelope `{id, state, created_at, started_at,
    finished_at}`, where `state` is `queued`.
  - GET answers 200 with that envelope while the job is queued or running. A
    succeeded job adds `result`, the `QueryResult` JSON unchanged. A cancelled job
    has no result. A failed job answers with its stored RFC 9457 problem as the
    body, under the problem's own status: `scan_limit` and `execution_time` are 422,
    `lease_expired` is 500, and the content type is `application/problem+json`.
  - DELETE cancels a queued or running job and returns 204. Cancelling a cancelled
    job changes nothing. A succeeded or failed job is 409. When the job still has
    an orphan, the request runs `KILL QUERY` for that id through the writer at
    once (`runner::kill_on`), so the query stops without waiting for its holder's
    next heartbeat. The orphan drain still acknowledges the kill after the fence,
    so the slot is released only once the kill is confirmed.
  - Execution stays in the runner of the same API process. The routes dispatch on
    nothing but `compile_resolved`, so an insight kind compiled later is accepted
    and run without change.
  - Real-service acceptance is `crates/turmeric-api/tests/queries_services.rs`. It
    starts `turmeric_api::serve` on a TCP port and checks each response above:
    submit against the library result, the 400 problems with no job row, a
    cancelled ClickHouse query that leaves `system.processes` and stays cancelled,
    the per-project cap with another project served, a crashed lease recovered
    after expiry, cross-project 404s, a scan-limit failed problem, and scope
    gating.

- **Query result cache** (M5-14). A repeated insight is answered from the
  API process's in-process cache when the canonical key matches, and that
  answer does not compile and does not contact ClickHouse. A miss still runs
  through the query job. The canonical key is `turmeric_query::cache_key`:
  SHA-256 of the compact JSON of compiler version (`COMPILER_VERSION`,
  currently 1), the control-plane project id, the project timezone, the
  access context, the committed data marks, the validated insight, the
  versions of the definitions the insight names, and, for a relative date
  range only, the exact UTC instant the attempt compiled with.
  The ClickHouse query cache is required here for cross-process reuse and is
  not available on the shipped deployment as it stands. With
  `turmeric_ro` at `readonly = 1`, declaring only `use_query_cache` and
  `query_cache_tag` `CHANGEABLE_IN_READONLY` in the profile, every insight
  statement that carried `use_query_cache = 1` and a tag failed at execution
  on the CI ClickHouse 26.6, including a plain `SELECT`, so no result was
  produced; without the settings the same statements succeed. The
  requirement is not narrowed: the cache stays in-process until the pinned
  server combination is shown to support the tagged statement, and the
  finding is filed for that decision.
  The insight is the validated document, so `sampling.factor` is the
  requested factor: two factors that round to the same `kept_slots` do not
  share an entry, because their `SamplingEstimate.requested_factor` differs.
  Object keys are sorted by `serde_json`. The access field is the
  server-resolved `Authority` of the actor who asked: its `id` and
  `revision`, from `Control::resolve_effective_access`. The id changes when
  that actor's bindings, an active policy version or an active document
  changes, and the revision is monotonic across empty, bound and empty
  again, so an entry admitted under a broader authority does not match
  after a restriction. A lookup resolves the caller again before it can
  hit, and a client cannot supply the value. Two actors in one project do
  not share an entry, including when neither has an assignment.
  Definition versions come from Postgres (`definitions.version`), including
  a tombstone, and only for names the insight references. An unused
  definition does not change the key. Virtual events and actions share the
  `virtual-events` version; a derived name carries both its property-rule
  and lookup-table version when both exist.
  The data mark is `project_data_marks`: monotonic generations `events`,
  `identity` and `settings`, absent meaning zero. All four, `definitions`
  included, are fields of the canonical key, so an advanced generation
  changes both caches' keys. `definitions` is otherwise reserved and stays
  zero: a definition's own version is already in the key. `identity`
  advances after a person-mapping row is written and before that ingest
  message is acked. `events` advances for every stored events batch,
  including one older than every event already stored and one that writes
  no mapping. Both commits happen before the ack: the ack is the
  linearization boundary. A crash or a failed commit before it leaves the
  NATS message unacked, redelivery retries the advance, and the ClickHouse
  insert is deduped. This is a control-plane write in the writer, not on the
  ingest HTTP response the runtime budget measures.
  `settings` advances when project settings are replaced, timezone included.
  Each advance notifies `turmeric_data_marks` with the project id; the
  process drops that project's entries. A lost notification is still safe:
  the next lookup builds its key from the generations it reads, so an entry
  admitted under an older one cannot match. Erasure of events or identity
  (item 132) advances the same mark through `Control::advance_data_mark`;
  there is no second invalidation path.
  The in-process map retains at most 1 MiB of compact result JSON, the same
  cap as one stored result (`MAX_RESULT_BYTES`), and evicts the least
  recently used entry, at most eight per admission. An entry is served for
  60 seconds: event retention and identity expiry have no write of their
  own, and a definition mirror can lag its Postgres version by a poll, so
  this is how long a result of either can be served. A result is admitted
  only when the project's data mark is still the one captured before the
  scan, so a write during the scan is not labelled onto the result. A
  larger result is not admitted. Entries do not cross projects. A hit is
  HTTP 200
  `{"state":"succeeded","cache":"hit","result":...}` with no job id. A
  completed job's envelope carries `"cache":"miss"`. Telemetry is
  `turmeric.query.cache` with label `result` of `hit` or `miss`.

- **Retention**: cohorts are recurring, not first-time. Each start occurrence
  inside the selected window opens the cohort of the project-timezone unit it
  falls in (`day`, `week` or `month`; weeks start Monday), so one person can
  belong to several cohorts. The anchor is that person's earliest start in the
  unit. The returning event is counted at an exact `dateDiff` of the retention unit from that anchor. ClickHouse 26.6 rejects `retention()` with an array of conditions (`NUMBER_OF_ARGUMENTS_DOESNT_MATCH`), so each offset is tested with `has` over the return offsets collected per actor, which is the same predicate `retention()` would apply. A returning event
  before the anchor does not count, including one earlier in the same unit.
  Bracket 0 is the start unit and counts every anchored actor. Empty `brackets`
  reports every later unit up to the cohort's horizon, so a cohort near the end
  of the window has fewer brackets than an earlier one. Counts exist only for
  offsets through 63, so empty brackets over a window longer than 63 units are
  an explicit Unsupported error, and the executor refuses a horizon past 63
  rather than return a truncated matrix. Custom
  brackets are the validated strictly ascending offsets of at least 1, reported
  after bracket 0 and measured from the cohort unit rather than from the first
  custom offset; an offset nobody returned on is present with zero persons.
  Offsets beyond 63 units are an explicit Unsupported error because the SQL
  builds a fixed 64-entry offset array per person (`range(0, 64)`), and that
  width is the cap. A window spans at most 1000 retention units, counted as the
  interval cap counts them (a month is 28 days); a longer window is a
  `retention-window` validation error, since each unit is one cohort row. A
  partial trailing unit is a
  real cohort when a start falls in it. DST changes the unit's elapsed length
  and not its calendar boundary. `Aggregation::Person` resolves the actor with
  `turmeric_protocol::identity::resolution_sql`. `Aggregation::Group` is an
  explicit Unsupported error: there is no group store yet.

  The result is `QueryResult::Retention(RetentionResult)`, serialized without an
  envelope or kind tag as `{"cohorts":[...]}`. Cohorts ascend by `start_ms`,
  the UTC epoch milliseconds of the unit start. Each has `size` (anchored
  actors) and `values` of `{bracket, persons}` in bracket order. An empty
  window has an empty `cohorts` list.

- **Stickiness**: the histogram counts persons by how many distinct intervals
  inside the selected window contained the event. The interval is the insight's
  `interval` (minute through month), bucketed with `toStartOfInterval` in the
  project timezone, not a separate stickiness unit. `intervals` is how many
  such intervals begin before `until`, including a partial current interval, so
  a relative window that ends mid-interval still counts that interval.
  A person active in none of them is omitted: there is no `0 of N` bucket, and
  a period count of zero persons is omitted. The same identity resolution and
  group-aggregation error apply as for retention.

  The result is `QueryResult::Stickiness(StickinessResult)`, serialized without
  an envelope as `{"intervals": N, "buckets":[{"periods": k, "persons": n}]}`.
  Buckets ascend by `periods`. An empty window has `intervals` from the same
  calendar count and an empty `buckets` list; a window with no events still
  reports that interval count.

- **Lifecycle**: each actor has exactly one status in each interval that begins
  inside the selected window. The interval is the insight's `interval`. `new`
  means the person's first matching event in the whole project, not merely the
  chart window, falls in that interval: lookback is unbounded. `returning`
  means the person is active in this interval and in the immediately previous
  one. `resurrecting` means the person is active now, was seen before the
  previous interval, and was absent then. `dormant` means the person was active
  in the previous interval and is absent now; its count is stored negative, so
  the four signed counts of an interval sum to the net change. The interval
  before the window is read so the first displayed interval can be dormant or
  returning; activity only before that classifies a later appearance as
  resurrecting rather than new. When `since` is not an interval boundary, the
  interval holding it begins before the window: it is never displayed, and its
  events, including those before `since`, are the previous interval of the first
  displayed one. A partial trailing interval is included. An
  interval nobody occupied is present with every count zero. Identity and the
  group-aggregation error match retention. Buckets are the Trends keys: an hour
  is an elapsed hour across DST, and a day, week or month is a project-timezone
  calendar unit, so a DST gap at local midnight does not shift a day.

  The result is `QueryResult::Lifecycle(LifecycleResult)`, serialized without an
  envelope as `{"intervals":[{"start_ms", "new", "returning", "resurrecting",
  "dormant"}]}`, ordered by `start_ms`. `dormant` is zero or negative.

  All three reuse the Trends filters, date windows, timezone buckets, guarded
  sources and typed named parameters. Virtual events and actions on
  `Retention.start`, `Retention.returning`, `Stickiness.event` and
  `Lifecycle.event` expand through the shared definition path; derived event
  properties in the common filters follow the same typed rules. Sampling keeps
  the same actors across retention, stickiness and lifecycle, and their counts
  are estimates as described above. Bot handling and test-account exclusion
  apply at the shared guarded event read, as for Trends and Funnels. A top-N
  limit and group aggregation are explicit Unsupported errors. No event name,
  property key or filter value
  enters SQL text. Real-service acceptance lives in
  `crates/turmeric-query/tests/retention.rs`: Berlin DST week cohorts, custom
  brackets, identity merge after a dictionary reload, the stickiness histogram,
  all four lifecycle statuses, Berlin Monday-midnight and Los Angeles day
  cohort offsets, DST and lookback lifecycle, stickiness bounds, project
  isolation, virtual and action actors, guarded physical sources and bound
  hostile values.

- **Execution**: async jobs that can be cancelled (`KILL QUERY`); results cached by spec hash, project and data watermark (ClickHouse query cache plus in-process); per-tenant concurrency and scan limits.
- **API rules for IaC**: every UI action is an API resource; stable IDs plus slugs; idempotent `PUT`; `If-Match` ETags; import by ID; write-only secrets; `managed_by` (resources owned by IaC are read-only in the UI); OpenAPI generated with `utoipa` into `spec/openapi.json`; RFC 9457 errors.
- **Raw SQL** (editor, Grafana datasource): `POST /api/v1/projects/{project UUID}/sql`
  with `{"sql":"<one statement>"}`, scope `sql:read` (viewer and above, added by
  `015_sql_scope.sql`). It runs as that project's ClickHouse user from the same
  mounted `ReaderFactory` as every other project read, never the writer, and it
  does not mint, store or rotate a password. Read-only is the `turmeric_ro`
  profile's `readonly = 1`. An `ALTER` or `SETTINGS` change is ClickHouse code
  164, and an `INSERT` the reader was never granted is code 497. Both come back
  as a 400 problem with code `readonly`.
  The route itself only rejects an empty body and more than one statement. The
  profile's limits surface as RFC 9457 problems: `timeout` (159, or 160 when
  `sleep` exceeds ClickHouse's own 3-second cap, 422),
  `too_many_rows` (158 or 396, 422), `memory_limit` (241, 422) and `quota`
  (201, 429). The route copies at most 10,000 rows and 8 MiB of the response;
  past either it is a 422 problem titled `Query result too large`, which is
  this route's cap and not the profile's ten million `max_result_rows`.
  At most 16 statements run in one API process; another is 429 and is not
  queued. The reader role has no SELECT on materialized views: a view's row
  policy is the view's, not its target's, so the grant would read the target
  without the project policy. The target table stays granted and policy-bound.
  Any other ClickHouse refusal is `query_failed` (400). The problem
  detail and `turmeric.sql.duration` (label `outcome` only) carry neither the
  statement nor the exception text, so a literal in the SQL is not logged.
  `SELECT * FROM turmeric.events` also returns the four stored §8.1 columns
  `prop_current_url`, `prop_pathname`, `prop_host` and `prop_event_type`. Each
  is the decoded string of the matching `properties` key (what
  `JSONExtractString` returns, not the raw JSON text), or `''` when the key is
  missing, null or not a string. They are a stored copy, not a second source:
  the `properties` JSON still carries the same key.
  A missing reader manifest fails closed. Property-level restrictions and
  mandatory row views are not enforced on this route yet: the revision-bound
  mounted restricted-reader capability, which carries a principal's effective
  assignment and its ready native surface, has not landed. This route does not
  rewrite SQL to imitate it. A member or service account with any effective
  assignment gets a 503 problem titled `Restricted SQL unavailable` instead of
  the general project reader, and the check runs per request so a token issued
  before the assignment is covered. The route consumes that capability instead
  once it exists. Grafana has no Turmeric datasource plugin: add a
  datasource whose user is `turmeric_ro_<ch_project_id>`, whose password is the
  value aether mounted for that project, and whose database is `turmeric`. That
  is the same user and the same profile; the HTTP route is not required.

## 12. Exploration UI (v1)

| Area | Must-haves |
|---|---|
| Trends | Formulas, breakdowns (including cohorts and groups), compare to previous period, cumulative, number/bar/line |
| Funnels | Ordered and unordered, conversion window, exclusion steps, hold a property constant, breakdowns, time to convert, drop-off → sessions → replay |
| Retention | Start and return events, custom brackets, by person or group |
| Paths | Forward and reverse, path cleaning, endpoint/URL patterns |
| Stickiness and lifecycle | Lifecycle: exactly one state per user per interval (new, returning, resurrecting, dormant) |
| Correlation | Event and property drivers of funnel conversion |
| Cohorts and groups | Behavioral cohorts; account analytics; cohorts created from scanner results |
| People and sessions | Profile timeline across devices; session list with frustration, notability, verdicts, **in-progress (live) flag** |
| Replay player | Inline network, console, errors and backend traces; multi-tab; comments; share to GitLab; repro bundle export |
| Heatmaps | Click, rage and scroll maps drawn over the stored rrweb DOM |
| Web analytics | Channels, UTM, referrer, entry/exit, bounce, vitals, AI-agent traffic |
| Errors | Fingerprint issues, release-aware reopen, spikes with a cold-start baseline, linked to replay and trace |
| Data management | Visual element picker over replays for virtual events and property rules; event and property definitions; tracking-plan inference (what went missing) with block/omit/quarantine; live event debugger; ingestion warnings; health checks |
| SQL editor | Tenant ClickHouse user |
| Dashboards | Grid, global filters, sharing within the org, **auto-annotations** (deploys, alerts, IaC changes) |
| Alerts | Thresholds and detectors on insights, with simulation on history |
| AI | Scanner results, "what to watch" feed, investigator chat with cited answers |

## 13. Derived analyses (core)

| Feature | Mechanism |
|---|---|
| Click-to-root-cause | Frustrated or slow click → its request → `otel.otel_traces` via trace ID → slowest span |
| Release guard (detection) | `release_deployed` → before/after comparison of frustration, errors, vitals and verdicts → a regression report (acting on it is a consumer's job) |
| Unused UI detector `[INFERENCE]` | Element exposure in DOM snapshots versus interactions |
| Third-party script tax | Per-route INP and LoAF share by script source |
| Accessibility audit `[INFERENCE]` | axe-core run offline over stored DOM snapshots, ranked by sessions affected; where AI agents stall |
| AI-agent traffic analytics | Edge access logs plus operator/purpose classification and query-time bot taxonomy |
| Visual drift `[INFERENCE]` | DOM and layout comparison of the same route across releases from real sessions |
| Auto-annotations | Release events, Turmeric audit, and alert data on charts |
| Form analytics | Field-level drop-off, time per field, corrections, validation errors |
| Hydration diffs | SSR mismatch → DOM/HTML diff from the replay tape |
| Release health | Crash-free sessions and adoption from the unsampled session row |
| **Repro bundle** | A documented export: actions (rrweb), HAR from the captured network, environment, error, trace. Consumed by Colony, daimyo, local coding agents or people. |

## 14. AI layer

- **Scanners** (monitor, classifier, scorer, summarizer) over a session **dossier**: a compact text timeline with citeable timestamps, optionally plus keyframes rendered in an isolated job.
  - Output: `$scanner_result` events with verdict/tags/score/summary, confidence, key moment, citations and notability; idempotency key `(scanner, version, session)`.
  - Safety: PII gate on answers (one rewrite, then refuse); eligibility rules; run after 35 min of quiet; budget reservation; backfill frozen with a cost ceiling.
  - Calibration: ratings distilled into weighted encourage/avoid rules.
- **Scouts**: scheduled agents with memory, dry-run, and write grants off by default. **Signals → reports → inbox**, so one root cause produces one report. A versioned skills store served over MCP.
- **Executor backends**:
  - `direct`: an OpenAI-compatible endpoint (e.g. LiteLLM).
  - `daimyo`: declarative harness agents, `model` grants with budgets, schedules and `map` workflows for batches, webhook triggers, MCP grant with task tokens (`aud=turmeric`), Kata isolation for frame rendering.
- **Built-in scanners**: breakage, frustration, summary, and funnel-step usability (system failure / slow / confused).

## 15. MCP (`/mcp`, served by `turmeric api`, `rmcp`)

1. **Generated**: every OpenAPI operation, behind `discover_tools` / `get_more_tools` (progressive disclosure).
2. **Curated agent tools**: `query_insight`, `describe_schema`, `find_sessions`, `session_dossier`, `root_cause`, `error_issue`, `patterns` (Drain3 over console and network), `compare_windows`, `recent_changes`, `repro_bundle`, skills.
3. **Safety**: read-only by default; write grants per object type per token; propose-then-confirm for definitions and metrics; row policies and property-level access apply; dry-run on writes.
4. **Auth**: OIDC user tokens, API tokens, or daimyo task tokens.
5. **Audit and measurement**: MCP-originated actions are flagged in the audit log; `$mcp_tool_call` events go into Turmeric's own project.
6. **Effective access**: every data tool resolves the §10/§11 access context
   for the authenticated subject. Mandatory data-view predicates, hidden
   columns and JSON keys, and fail-closed resolution apply exactly as on the
   HTTP path; a tool cannot construct its own policy lookup or fall back to an
   unassigned reader. MCP is a read consumer and never activates or edits a
   policy.

## 16. IaC (OpenTofu provider `turmeric`)

| Resources | Data sources |
|---|---|
| `turmeric_project`, `turmeric_member`, `turmeric_api_token`, `turmeric_signing_key`, `turmeric_edge_credential`, `turmeric_allowed_origin`, `turmeric_retention_policy`, `turmeric_quota`, `turmeric_sdk_config` (remote config), `turmeric_consent_policy`, `turmeric_redaction_rule`, `turmeric_virtual_event`, `turmeric_property_rule`, `turmeric_lookup_table`, `turmeric_endpoint_pattern`, `turmeric_ingestion_filter`, `turmeric_cohort`, `turmeric_insight`, `turmeric_dashboard`, `turmeric_alert`, `turmeric_scanner`, `turmeric_scout`, `turmeric_llm_policy`, `turmeric_sql_credential` | `turmeric_project`, `turmeric_event_schema` |

Ownership rule: the provider manages only resources tagged as its own, never deletes resources created in the UI without an explicit prune, and resources it owns are read-only in the UI. The first org and admin are created with `turmeric bootstrap`; after that, tofu uses an org admin token from OpenBao.

## 17. Privacy and compliance

- Per-channel PII redaction before egress (URL, DOM, error message, API URL, body): emails, JWTs, OAuth params, Luhn-valid cards and long digit runs become stable tokens.
- A header denylist floor that can't be overridden: Authorization, Cookie, Set-Cookie, Proxy-Authorization, X-Api-Key, and any name containing token, secret or session (case-insensitive). Values become `[REDACTED:header]`; names are retained. Every other header value masks its JSON credential fields first, then takes the userinfo and OAuth scans as one conservative union over that same masked value: each scan records its spans independently, and where they overlap the whole span becomes `[REDACTED:oauth]`, so an OAuth-looking key inside a URL password cannot hide the userinfo from the strip and a password containing `&key=` cannot survive as authority text. The authority scan covers the whole value so a later URL is stripped too, ending the authority at `/`, whitespace, `?`, `#` or a quote; an OAuth value ends at `&`, `#` or an unescaped quote so a later JSON field survives. Non-overlapping userinfo is deleted with the host kept. Ambiguous userinfo/form text may be over-redacted rather than leak. An empty OAuth value is redacted too, and the redaction ends at the separator rather than consuming the rest of the input. A non-JSON URL's OAuth value still runs through `&` or `#`, spaces, raw quotes and JSON-looking text included, while a value that is itself JSON ends at the JSON string's unescaped closing quote or the next JSON field, so a later field is not consumed. Text mode keeps its whitespace bound. The text floor carries the one encoded-email pass per language, which URL, text and header values all reach, so no second scan runs in the URL floor: a percent-encoded email (`%40`, or a raw `@` whose domain contains an encoded byte such as `%2E`) is redacted even when punctuation follows it, and that punctuation stays; an encoded delimiter such as `%2F` ends the local part, and a percent-encoded percent (`%25`) stays inside it unless it directly precedes the delimiter, where it ends the local part, so the URL's structure stays. The scan is linear in both languages. The value then takes the text floor's rules — emails, including the linear percent-encoded scan, JWTs, Luhn-valid cards and long digit runs — so a header is redacted like the same string in a URL or body; a JSON value skips the text floor's OAuth rescan only, because that scan has no quote bound and would consume the rest of the value. Card digits and boundaries are ASCII in both languages, so a card after a non-ASCII letter still redacts; long digit runs are Unicode decimal digits in both, so a non-ASCII digit run is redacted too. Network bodies use the text redaction floor, including OAuth credentials in form parameters and JSON string fields (also nested or escaped field names); null bodies remain null. The language-neutral cases live in `spec/redaction-vectors.json`. Keyword body redaction; replacing it with a custom mask function is a documented full override.
- Input masking by default; text masking is an open decision (§21).
- Consent categories enforced at the edge; cookieless mode; data stays in the tenant's region (self-hosted).
- Per-session replay keys (deleting the key is an immediate delete); optional client-side encryption to a tenant-held public key for marked elements.
- Erasure API; OCSF audit export; property-level access.

## 18. Turmeric's own telemetry

The `turmeric-telemetry` crate follows daimyo's `daimyo-telemetry` (`tracing` + `tracing-opentelemetry` + OTLP) and reports to aether's collector. Metrics include ingest acceptance and rejection by reason, NATS consumer lag, ClickHouse insert latency and errors, query job latency, scanner spend, and MCP tool calls.
Replay records `turmeric.replay.bytes_raw`, `turmeric.replay.bytes_stored` and
`turmeric.replay.bytes_deduped` (spec/replay.md). `bytes_stored` includes newly
written chunk ciphertext and asset bytes; dedupe savings and retries do not
inflate it.

Ingest reports `turmeric.ingest.quota_retained_bytes`, the accounted bytes its
process-wide quota budget currently retains; the `[ingest]
quota_retention_bytes` bound applies to the same accounting.

## 19. Deployment on aether (argos/daimyo pattern)

| Turmeric repo provides | Aether owns |
|---|---|
| Image (by digest), Helm chart (Turmeric + NATS subchart), `schema/001_initial.sql`, Caddy module (module path or a source tarball pinned by SHA), Cloudflare helper, Grafana dashboards for Turmeric operations | `tofu/home/kubernetes/turmeric.tf` (namespace contract, `helm_release`, CiliumNetworkPolicies, HTTPRoute), the CNPG `Cluster` and its connection secret, the schema copy as `monitoring_stack/clickhouse/21-turmeric-schema.sql` with its checksum, ClickHouse writer/worker roles, the project-reader Secret (`credentials.json`, the manifest in §10), the `--with` line in the home Caddy build, the `t.shdr.ch` site block and AppSec exemption, OpenBao secrets (HMAC keys, ClickHouse, RGW, NATS), the Keycloak client, the Turmeric provider configuration |

The chart renders no `Secret`, `Cluster` or other PostgreSQL resource and has
no CNPG subchart. Its required `control.existingSecret` holds the key
`TURMERIC_DATABASE_URL`, a `postgres://` URL for database `turmeric` on the
aether-owned CNPG Cluster's read-write service
(`turmeric-db-rw.<namespace>.svc.cluster.local:5432`); every runtime role
receives that key as its environment. `objectStorage.existingSecret` follows
the same rule for RGW credentials. Project identity, signing keys and edge
credentials come from Postgres, never from the chart's ConfigMap. The API
role requires `projectReaders.existingSecret` (key `credentials.json`) and
mounts it; the chart does not render that Secret.
`turmeric.nats.existingSecret` follows the same convention for NATS: one
aether-owned Secret holds a connection URL per role under
`turmeric.nats.keys.ingest`, `.worker` and `.api`, and each runtime role
receives its own URL as `TURMERIC_NATS_URL`. The chart creates no credential
Secret and has no password default. Neither the application nor the migration
ConfigMap renders a credential-bearing NATS URL or that Secret reference, so
an operator-supplied credential-bearing URL never reaches a ConfigMap. Both
keep a nonsecret fallback for pre-upgrade pods, and `turmeric.nats.cutover`
must name it: `in-chart` keeps the in-chart service URL, which is where an
unset `turmeric.nats.url` already pointed, and `external` requires
`turmeric.nats.cutoverUrl`, that broker's credential-free URL. Rendering fails
when the choice is missing or an external cutover has no URL, so a restarted
old pod cannot silently publish to the in-chart cluster while workers still
consume the external one. `cutoverUrl` rejects userinfo, path, query and
fragment, and is rejected unless the cutover is external. When the old broker
requires credentials, the nonsecret fallback cannot carry them, and the old
replicas are stopped before the cutover.
`turmeric.nats.url` is rejected at render time. A malformed URL fails config
loading, and an unreachable endpoint fails the role's startup. The client
parses URL userinfo into NATS authentication and retains only the
credential-free endpoint, so diagnostics name the host and nonsecret failure
cause without a password or token. The telemetry filter pins the NATS client's
CONNECT trace below trace, so `RUST_LOG` cannot print the frame. This chart
wiring only supplies connection
credentials: it does not enable broker authentication, authorization or
TLS, and the production trust boundary remains the Turmeric-only NATS account
with OpenBao-provisioned credentials and the Cilium TCP 4222 restriction
(§8.2).

`deploy/dev/seed.sh` (also `task dev:seed`) applies migrations, seeds the dev
org, project, credentials and ClickHouse reader, and merges the dev project's
entry into the gitignored `deploy/dev/readers.json` manifest the dev API loads,
keeping every other project's entry. A second run is a no-op
for identity and reader passwords; a running dev API reloads a changed file
before its next project read.

## 20. Repository layout

```
turmeric/
├── Cargo.toml · rust-toolchain.toml · flake.nix · Taskfile.yml · .gitlab-ci.yml · Dockerfile
├── spec/            # openapi.json · insight.schema.json · wire.schema.json · token.md · token-vectors.json · repro-bundle.schema.json
├── schema/001_initial.sql
├── crates/          # built: turmeric-{protocol,token,ingest,store,objects,symbolicate,api,control,chaccess,telemetry,query}
│                    # planned: turmeric-{identity,derive,scanners,authz,mcp}
├── bins/turmeric/
├── sdk/browser/
├── ui/
├── edge/{caddy,cloudflare}/
├── terraform-provider-turmeric/   # planned (M7)
├── deploy/{helm/turmeric,ci,acceptance,dev}/   # Grafana dashboards planned
├── e2e/
└── docs/{spec.md,decisions.md,research/}
```

Contracts shared across languages, each with a CI drift check: the wire schema (Rust → TS), token vectors (Rust, Go, TS), OpenAPI (Rust → Go provider), insight spec (Rust → TS), and e2e payload fixtures. Versions are lockstep, with `edge/caddy/vX.Y.Z` tags for the Go module.

## 21. Open questions

1. **Default text masking in replays**: mask all text (Sentry) or inputs only (PostHog, Amplitude).
2. **Network bodies default**: planned on for same-origin with the redaction floor. Confirm.
3. **Environments**: flat project = app × env (current), or environments nested inside a project.
4. **Retention-by-interest defaults**: how many days full replays stay hot; which flags extend it.
5. **Cold tier**: whether `monitoring-stack` and Ceph offer a cheaper volume or pool.

## 22. Unverified items

- LiteLLM model availability (especially vision models) at `litellm.home.shdr.ch`.
- ClickHouse isolation: `turmeric-chaccess/tests/isolation.rs`, required with `TURMERIC_REQUIRE_SERVICES=1`, proves project-only reads after OPTIMIZE FINAL on events/sessions/network/errors/vitals/replay_index, aggregate FINAL paths, wrong-project/empty equivalence, settings bypass rejection, table-function and write rejection, quota exhaustion, rotation, re-provision and deprovision. ClickHouse 26.6 exposes filtered `system.columns`/INFORMATION_SCHEMA metadata for granted turmeric tables without an explicit system grant; the suite checks no other database metadata escapes. Complete denial of those metadata reads remains environment-limited. Plain session_frustration view reads are checked for tenant-only results or denial. Future schemas/views/dictionaries require renewed isolation coverage; this is not a proof for arbitrary future read paths.
  Dictionary isolation is checked against an existing dictionary outside `turmeric`: the admin reads its known String value, while the project user must receive `ACCESS_DENIED` (not a missing-object or result-decoding error).
- That daimyo's `map` workflows suit batch scanning, and the tool-permission defaults (`ask`) for unattended scans.
- Ceph RGW capacity and buckets; NATS PVC storage class.
- Whether Cloudflare WAF/Bot Fight Mode or CrowdSec scenarios interfere with beacons.
- Production asset savings and storage depend on workload; the synthetic real-service baseline is recorded in §23.

## 23. Budgets and benchmark

| Budget | Target, verified in e2e |
|---|---|
| Idle memory per role | ingest / api / worker each under ~100 MiB RSS |
| Ingest | events/s per core at a p99 latency target, with R3 `PubAck` |
| SDK | Gzipped core size cap in CI (recorder lazy-loaded) |
| Storage | Bytes per 1,000 sessions at defaults (events, network, replay, before and after asset dedupe) |
| Query | p95 per insight type on a reference dataset |

Worker symbolication output is also capped: one errors batch retains at most
512 KiB of source and function strings (`MAX_SYMBOLICATED_BYTES_PER_BATCH` in
`turmeric-symbolicate`), counted across the `Original` strings and their
escaped row copies. A frame that does not fit, and every later frame of the
batch, stays raw with `budget_exhausted`. This is a fixed cap, not a target;
it does not raise the ~100 MiB per-role RSS budget or any map cap in §8.2.

Worker symbolication work is capped the same way: one errors batch fetches at
most 8 map bodies and parses at most 8 (`MAX_MAP_FETCHES_PER_BATCH` and
`MAX_MAP_PARSES_PER_BATCH`), each body at most 16 MiB. A frame that would need
more work stays raw with `work_exhausted`. §8.2 records the caps and the
measured worst-case batch time of 1.34 s against the errors lane's 30 s
`ACK_WAIT`. These are fixed caps, not targets, and they do not raise the RSS
budget or any map cap.

Benchmark against PostHog Cloud on the same app with seeded bugs (dead button, slow query, third-party long task, hydration mismatch). Measure setup steps and app code lines, signal coverage per session, time to root cause, funnel/retention/lifecycle agreement (including offline and multi-device sessions), footprint, and query p95.

### M3 synthetic storage baseline

`e2e/tests/storage-budget.spec.ts` reuses the deployed `/capture` fixture through
Caddy, the injected SDK at configured defaults, ingest, worker and authenticated
replay/asset API. `e2e/budgets.json` centralizes the ten-session workload and
1,000-session normalization. Storage and throughput targets remain unspecified
(`null`); these measurements are not a new numeric acceptance target.

Observed via `ci_exec` at `78c79f82defef9a0690bbe095ee564499fd2e98a`, run
`4d9b0171fbff4077b173b1528f80748e`, with real single-replica NATS, ClickHouse
and MinIO, Chromium and Caddy:

| Measured bytes | 10 sessions | Normalized per 1,000 sessions |
|---|---:|---:|
| Replay raw decompressed upload JSON | 92,550 | 9,255,000 |
| Replay ciphertext plus newly stored assets | 50,651 | 5,065,100 |
| Existing extracted asset bytes avoided | 35,379 | 3,537,900 |
| Events ClickHouse bytes on disk | 6,801 | 680,100 |
| Network ClickHouse bytes on disk | 7,726 | 772,600 |

Each session loads shared stylesheet, image and synthetic font data-URI bytes
(the font payload exercises storage extraction, not font rendering), clicks the
fixture API button, waits for its network row, and flushes capture. Each of the
three content-addressed assets is present once across all ten sessions, verified
by object listing and authenticated asset retrieval with SHA-256 checks.
The 50,651 stored bytes comprise 46,720 ciphertext bytes and 3,931 new asset
bytes; do not add assets again to `bytes_stored`. Session key envelopes add a
separately reported 640 bytes, outside that telemetry counter. Reposting all ten
chunks with fresh session-bound credentials leaves all three byte counters and
object listings unchanged.

Events/network storage is measured by copying only the run's session rows into
temporary tables with the production schema and reading active `system.parts`
compressed/uncompressed/on-disk sizes, then dropping those tables. This run has
50 event rows and 40 network rows. Disk bytes include part metadata; normalization
multiplies this small workload by 100, not a prediction of compression for a
single 1,000-session insert. Replay raw includes the upload envelope; ciphertext
contains redacted, asset-referenced events, so raw-minus-stored is not solely
asset savings. Neither NATS retention nor replicated backend overhead is included.
Timing-dependent rows and part sizes can vary. JSON evidence is retained under
`e2e/benchmark-results/` and attached to Playwright on success and failure.
This benchmark does not close overall M3 acceptance.

### M3 synthetic runtime baseline

`e2e/runtime-budget.ts` runs release ingest/worker/api against existing real
ClickHouse/MinIO and an isolated three-process, file-backed JetStream R3 cluster.
The `runtime-budget` CI job retains JSON, role/node logs, configuration and
JetStream stores under `e2e/benchmark-results/runtime` on success and failure.
It runs in a separate stage after check/test jobs, with the inherited DAG
`needs` cleared, so parallel e2e and compilation do not compete with its latency
measurement. This does not isolate it from other pipelines or host workloads.
The job requests and limits three CPUs. It gives the measured request path
(load generator, three JetStream nodes, ingest/worker/api and the stall probe)
CPUs `0-2`, and the `.services` servers (Postgres, shared NATS, ClickHouse,
MinIO) CPU `2`. The union is the same three CPUs as the quota; no process sees
more. The Kubernetes pod still reports the host's 16 CPUs and cannot read the
parent quota files. An attribution run measured why the earlier envelope
failed: with only the benchmark tree pinned to `0-3`, the services kept sizing
pools from the host's CPUs, four visible CPUs could use a fourth core until
the kernel throttled the cgroup for the rest of a 100 ms CFS period, and
request latency formed 60-120 ms and 180-240 ms bands. With the quota held,
ClickHouse's inserts and background work still used ~1.3 CPU-seconds of each
measured burst and competed with ingest and the R3 nodes; requests tailed at
50-80 ms with zero `nr_throttled` and no probe overshoot. Isolating the
storage servers on CPU `2` cut that to 0.67-0.91 CPU-seconds and left CPUs
`0-2` to the measured path. The pin changes neither the quota nor the workload
or target. Each mode's `report.json` `burst` records the job cgroup's
`cpu.stat` before/after/delta (or the attempted paths and their errors),
per-process affinity, CPU seconds per role, JetStream node and service, an
independent 1 ms probe's overshoots of at least 50 ms with timestamps, the
ingest prepare/publish stage timings, and every request of at least 50 ms with
a timestamp-overlap or stage attribution, otherwise `unexplained`.

The centralized workload is 200 batches of 100 synthetic events plus one mapped
exception each, four closed-loop concurrent HTTP requests, after four warmup
batches. Its explicit p99 target is **250 ms**, not a throughput floor. The
throughput/storage floors remain `null`. Latency runs from HTTP send through
response-body completion, including ingest validation and both channel PubAck
waits; p99 uses nearest rank over all 200 requests. There is no latency retry or
automatic rebaseline. Payload generation happens outside each request timer but
inside total elapsed time. This short closed-loop workload is not a saturation
curve or a production capacity claim.

Each mode restarts all roles with every OTLP endpoint override removed; on sets
the generic endpoint to a local OTLP/protobuf receiver. Metrics export every
100 ms (more aggressively than the production default). The receiver decodes
resource identities and worker cache hit/miss counters; it observes real metrics
from every role and worker traces, not mock exporters. Ingest/API currently emit
no trace spans on this path. Off must emit nothing. A real sourcemap upload and
repeated errors must yield non-null original frames in ClickHouse before timing;
on additionally proves cache misses and hits. The small fixture warms a parsed
map, not a full 8 MiB cache. After worker inserts complete, ten `/proc` RSS samples
at 500 ms intervals gate each role's maximum at under 100 MiB. This measures
warmed idle, not peak RSS or a long-running soak.

Both error-row counts — the mapped-frame check before timing and the row count
after both channels are PubAcked — wait up to `drainTimeoutMs` (180s). The error
consumer symbolicates on its own pull, and a failed insert is redelivered with
`nak_delay` starting at 1s and doubling through 2, 4, 8, 16, 32 and 60s, so the
30s `pollTimeoutMs` used for the other readiness and exporter polls can expire
while the backlog is still landing. `ACK_WAIT` is 30s; that is not the first
NAK. Neither wait is part of the latency measurement, and neither changes the
p99 target, the RSS cap or the workload.

Observed passing `ci_exec` head `36dfa52409cb0d3f0e35bd39fe4a634484c0012e`:

| Mode | Ingest / worker / API RSS MiB | Events/s | Events/ingest CPU-second | p99 ms |
|---|---|---:|---:|---:|
| OTLP off | 11.24 / 17.87 / 6.10 | 24,824 | 111,111 | 41.37 |
| OTLP on | 14.92 / 19.96 / 9.21 | 25,355 | 95,238 | 42.14 |

Linux 6.18.35, AMD Ryzen 7 3700X, four visible logical CPUs, cgroup quota three
cores (`cpu.max=300000 100000`), NATS 2.11.17. On exported 203 cache hits and one
miss. Per-core efficiency divides accepted event count by ingest user+system CPU
seconds from `/proc/<pid>/stat` and `getconf CLK_TCK`; measured CPU intervals were
0.18/0.21 seconds and elapsed intervals 0.806/0.789 seconds. This excludes NATS,
worker, storage and load-generator CPU, and tick quantization is material.
CPU quota metadata records v2 `cpu.max` and v1 CPU quota/period files when
visible; absent mount files are `null`, not an unlimited-core claim. CPU-second
normalization does not depend on cgroup metadata. Pipeline 8329 exposed an
absent v2 mount; optional metadata must not prevent benchmark/report creation.
All nodes share one host and storage substrate: R3 here proves replication
semantics, not independent fault domains, network delay or power-loss fsync.

The report captures stream configuration, named leader and two current peers,
two retained messages per acknowledged batch, each channel's `Nats-Msg-Id`, and
successful reads of those sequences after SIGKILL of the stream leader and a new
election. HTTP acceptance alone is not used as durability evidence. Retained
messages are synthetic only; no credentials from the runtime environment are
written to reports. A preliminary run at `be8d411` measured 304.15 ms p99 (off)
and failed the same 250 ms target; shared-host variability is not hidden by
raising the target. Query budgets and overall M3 acceptance remain separate.

### M3 final acceptance evidence

Final M3 head `211e93e77fdff14455dca5127de177c05cccc630` (main merge of MR!50;
its tree is byte-identical to MR head `0047595666de6605818fe1c1709695343e82d55a`).
Two same-run executions of the full acceptance exist at this exact head; these
are not a collage of earlier runs:

- **Main pipeline 8360** (push to main): all thirteen jobs success at
  2026-10-25T21:43Z, including e2e job 39035 (all 39 Chromium scenarios,
  storage benchmark run `228752218c8942f4a734a4cbdc11fb58`) and runtime-budget
  job 39036. Retained archives hold both JSON reports, the SDK graph report
  and the deployed measured bytes.
  <https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/8360>
- **ci_exec sandbox** at the same head: the goal acceptance command (fmt,
  clippy, workspace tests against real services, SDK/UI checks, Go checks,
  Helm), the full-harness `tsc --noEmit`, all 39 Chromium scenarios and
  `bun run runtime-budget.ts` passed; storage benchmark run
  `d91c43c699dd49689206b82fe2599d6d`.

MR pipeline 8357 at the MR head was already success (twelve jobs, e2e job
38995, runtime-budget job 38996); it is MR evidence, not main evidence.
<https://gitlab.home.shdr.ch/so/turmeric/-/pipelines/8357>

SDK graph, byte-identical in both executions (deterministic build). Caps are
unchanged (18,357 / 18,706 / 75,000 gzip bytes) and the 16,688 / 17,005
baselines stay as historical labels in `sdk/browser/size-cap.json`:

| Graph | Startup gzip | Lazy performance gzip | Recorder + worker gzip |
|---|---:|---:|---:|
| Classic (`7257411eb1c43cf4.js`) | 17,151 | 16,422 | 64,985 |
| ESM (`turmeric.js` static closure) | 18,313 | 12,088 | 64,442 |

Storage benchmark at the final head, ten sessions, normalization ×100; the
storage target remains `null` and the baseline table above is not rebaselined:

| Measured bytes | Main run `22875221…` | Sandbox run `d91c43c6…` |
|---|---:|---:|
| Replay raw upload JSON | 92,551 | 92,552 |
| Replay ciphertext plus newly stored assets | 51,064 | 50,675 |
| Existing extracted asset bytes avoided | 38,331 | 35,379 |
| Events ClickHouse disk bytes | 6,580 | 6,719 |
| Network ClickHouse disk bytes | 7,640 | 7,677 |

Per 1,000 sessions in the main run: raw 9,255,100; stored 5,106,400; avoided
3,833,100; events 658,000; network 764,000. Both runs reposted all ten chunks
with fresh session-bound credentials and observed zero counter and
object-listing deltas; three content-addressed assets were stored once across
ten sessions. Stored/avoided bytes vary run to run with asset payload encoding;
each row above is one same-run measurement, and the workload, timing and
normalization limits of the baseline section apply unchanged.

Runtime benchmark at the final head (200 batches × 100 events, concurrency 4,
four warmup batches; p99 target 250 ms, RSS cap 100 MiB, throughput floor
`null`):

| Run | Mode | Ingest / worker / API RSS MiB | Events/s | Events/ingest CPU-second | p99 ms |
|---|---|---|---:|---:|---:|
| Main job 39036 | OTLP off | 16.42 / 21.98 / 12.65 | 35,245 | 200,000 | 94.18 |
| Main job 39036 | OTLP on | 18.92 / 25.15 / 14.70 | 39,512 | 200,000 | 96.95 |
| Sandbox | OTLP off | 11.40 / 17.81 / 6.20 | 24,622 | 111,111 | 47.38 |
| Sandbox | OTLP on | 15.28 / 20.63 / 9.19 | 24,732 | 100,000 | 39.96 |

Main job environment: Linux 6.18.54-talos, AMD Ryzen 9 9950X, 32 logical CPUs,
no visible cgroup CPU quota (recorded as `null`, not an unlimited-core claim).
Sandbox environment: Linux 6.18.35, AMD Ryzen 7 3700X, four logical CPUs,
cgroup quota three cores. Telemetry-on exported real metrics from every role
plus worker traces (203 cache hits, one miss, in both runs); telemetry-off
exported nothing. Both runs proved the R3 stream (three file-backed nodes on
one host), a named leader with two current peers, per-batch `Nats-Msg-Id`
channel proofs, and successful reads of acknowledged sequences after SIGKILL
of the stream leader and a new election. The baseline limits apply unchanged:
warmed-idle RSS, a closed-loop non-saturation workload, shared-host R3, and
material CPU tick quantization (main run measured 0.1 ingest CPU-seconds).

This evidence closes the M3 gate on main. §22 unverified items and query
budgets remain open for later milestones; no cap was raised and no target was
rebaselined to produce these rows.

### M4 composed acceptance evidence

Sandbox measurements on `cc6f31f3590a062bda97d2fcacc8130f50c8e2b5`
(2026-10-28): all 40 Chromium scenarios passed against real
Postgres/NATS/ClickHouse/MinIO/Caddy, including project B browser injection,
event placement, scoped events/replay API reads, direct read-only user
isolation, signing-key rotation/retention/revocation, quota 429 plus durable
warning, unaffected project A ingest, and the session pageview aggregate.
B's replay read consumes the complete stream and requires a full snapshot
without missing sequences. M4 has no sessions listing/detail API; its
session-scoped read is replay. The aggregate is checked directly in ClickHouse.
This does not expand the isolation claim in §22: filtered system.columns and
INFORMATION_SCHEMA metadata for granted turmeric tables remains visible;
outside-database dictionary denial is evidence from item 90, not a new browser
assertion here.

The sandbox goal acceptance components passed at this head: Rust
fmt/clippy/workspace tests with required real services, SDK typecheck/529
tests/build/wire/size, UI check/22 tests/build, Go format/vet/tests, Helm
render/lint, and all 13 e2e CI-config tests. Harness TypeScript also passed.
Rust service tests used a fresh single-node JetStream on port 4422 after a
run against the reused sandbox stream failed five HTTP quota row-count
assertions; no runtime code or test assertions were changed to obtain a pass.
These are sandbox results, not a claim that the M4 main-pipeline gate has
closed. The merge-request pipeline remains the gate.

Two unchanged storage benchmark executions, ten sessions each, normalization
×100 (first focused run, then full suite):

| Measured bytes | Run `9065ad51…` | Run `3224b4f5…` |
|---|---:|---:|
| Replay raw upload JSON | 92,551 | 92,550 |
| Replay ciphertext plus newly stored assets | 50,658 | 50,833 |
| Existing extracted asset bytes avoided | 35,379 | 36,486 |
| Events ClickHouse disk bytes | 6,711 | 6,820 |
| Network ClickHouse disk bytes | 7,774 | 7,761 |

Per 1,000 sessions in the second run: raw 9,255,000; stored 5,083,300;
avoided 3,648,600; events 682,000; network 776,100. Both runs prove one copy
of each of three shared assets across ten sessions and zero raw/stored/avoided
counter deltas on retry. The M3 sandbox comparison is raw 92,552; stored
50,675; avoided 35,379; events 6,719; network 7,677 bytes. Variation in
payload encoding and ClickHouse parts remains workload-dependent; the storage
target stays `null`, and historical baselines are unchanged.

Two unchanged release runtime benchmark executions with Postgres connected
to all roles; 200 batches × 100 events, concurrency 4, four warmup batches,
ten warmed-idle samples per role:

| Run | Mode | Ingest / worker / API RSS MiB | Events/s | Events/ingest CPU-second | p99 ms |
|---|---|---|---:|---:|---:|
| M4 sandbox 1 | OTLP off | 47.40 / 20.50 / 8.66 | 5,523 | 8,658 | 150.47 |
| M4 sandbox 1 | OTLP on | 50.95 / 23.48 / 11.89 | 5,465 | 8,850 | 176.14 |
| M4 sandbox 2 | OTLP off | 47.32 / 21.04 / 8.78 | 6,514 | 9,950 | 113.98 |
| M4 sandbox 2 | OTLP on | 51.09 / 23.42 / 11.49 | 4,620 | 8,264 | 244.43 |

Environment: Linux 6.18.35, AMD Ryzen 7 3700X, four logical CPUs, cgroup
CPU quota three cores; three local file-backed R3 nodes share host/storage.
All RSS values remain below 100 MiB and p99 below 250 ms, without raised caps.
Compared with the M3 sandbox off/on rows (11.40/15.28 MiB ingest,
6.20/9.19 MiB API, 47.38/39.96 ms p99), these runs measure the database-backed
M4 path, not an attribution of the entire difference to Postgres. The
throughput floor remains `null`; this closed-loop, non-saturating shared-host
workload does not establish capacity. Ingest CPU time was 2.31/2.26 seconds
in run 1 and 2.01/2.42 in run 2 (off/on).
Both runs exported no telemetry when disabled and real role metrics plus
worker traces when enabled (203 hits/one miss, then 202 hits/two misses).
Both proved current R3 peers, channel-specific `Nats-Msg-Id`, and readable
acknowledged messages after leader SIGKILL and a new election. The SDK graph
remains the M3 final graph above, with unchanged caps and measured bytes.

### Runtime-budget CPU attribution evidence

Head `f35310b` measured the earlier envelopes on the four-logical-CPU,
three-core-quota sandbox; the final split envelope was measured by three
`ci_exec` runs at head `c84f8df` (the worst run is tabulated) and by MR
`runtime-budget` jobs 53055 (pipeline 13645, head `6c145f7`) and 53086
(pipeline 13648, head `478f3cb`) on the 16-logical-CPU i9-13900H runner. Each
row is one mode of its report.json; the workload, p99 target and RSS cap are
unchanged.

| Envelope | Mode | p90 ms | p99 ms | `nr_throttled` | `throttled_usec` | Requests >=50 ms | Unexplained | Probe stalls >=50 ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Benchmark `0-3`, services unpinned | OTLP off | 68.65 | 84.26 | 1 | 1,898 | 42 | 42 | 0 |
| Benchmark `0-3`, services unpinned | OTLP on | 46.86 | 85.66 | 5 | 103,297 | 14 | 14 | 0 |
| All job processes `0-2` | OTLP off | 29.31 | 40.34 | 0 | 0 | 0 | 0 | 0 |
| All job processes `0-2` | OTLP on | 28.30 | 59.61 | 0 | 0 | 3 | 3 | 0 |
| Request path `0-2`, services `2` | OTLP off | 29.80 | 49.40 | 0 | 0 | 0 | 0 | 0 |
| Request path `0-2`, services `2` | OTLP on | 29.01 | 48.35 | 0 | 0 | 1 | 0 | 0 |
| Request path `0-2`, services `2` (MR 53055) | OTLP off | 19.63 | 26.59 | 0 | 0 | 0 | 0 | 0 |
| Request path `0-2`, services `2` (MR 53055) | OTLP on | 15.40 | 20.99 | 0 | 0 | 0 | 0 | 0 |
| Request path `0-2`, services `2` (MR 53086) | OTLP off | 17.36 | 22.94 | 0 | 0 | 0 | 0 | 0 |
| Request path `0-2`, services `2` (MR 53086) | OTLP on | 15.70 | 32.11 | 0 | 0 | 0 | 0 | 0 |

All six `c84f8df` mode runs stayed at p90 21.6-34.3 ms and p99 29.3-49.4 ms
with zero `nr_throttled`, zero `throttled_usec` and no probe overshoot. Two
requests reached 50.2 ms and 56.8 ms; both carry server stage timings (publish
35.8 ms; prepare 44.6 ms including 40.1 ms waiting for the per-project
prepare lock) and neither is `unexplained`. The earlier pinned-CPU tail was
the request path and serial NATS PubAcks, not a descheduled cgroup; the final
table separates that path from the CPU-contention tail. The 250 ms p99,
100 MiB RSS cap, workload, telemetry modes and failure semantics are
unchanged.

MR jobs 53055 and 53086 ran on the same 16-logical-CPU i9-13900H runner with
`cgroupCpuMax: null`, the derived job-cgroup `cpu.stat` path, and affinity
`0-2` for every role, NATS node, load generator and probe. Job 53055 measured
p90 19.63/15.40 ms, p99 26.59/20.99 ms and ClickHouse 0.63/0.42
CPU-seconds; job 53086 measured p90 17.36/15.70 ms, p99 22.94/32.11 ms and
ClickHouse 0.55/0.52 CPU-seconds. Both jobs had zero requests >=50 ms, zero
probe stalls, zero unexplained and zero throttling in both modes. Earlier
jobs 53040/53027 at head `57c2a2b` on the same runner (all processes on `0-2`)
measured p90 21.3/23.9 and 23.1/26.6 ms with 1/4 requests >=50 ms and
ClickHouse ~1.3 CPU-seconds; those are the tail the split removes. The 250 ms
p99, 100 MiB RSS cap, workload, telemetry modes and failure semantics are
unchanged.

