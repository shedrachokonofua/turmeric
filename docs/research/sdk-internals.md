# Deep zero-touch browser instrumentation, from source

How the deepest zero-touch capture is actually built, read from the current trees of posthog-js, rrweb, the OpenReplay tracker, the Highlight SDK, Grafana Faro, Sentry replay, and Google web-vitals. Every claim cites a file I opened. Unverified cells are `?`.

Sources were cloned under `/tmp/sdk-src` and read from disk. Canonical URLs point at the default branch; line numbers drift.

## 1. Autocapture

**Best: posthog-js.** One document-level listener in the capture phase, not a listener per element.

`packages/browser/src/autocapture.ts` registers `submit`, `change`, and `click` with `{ capture: true }`, plus an extra type list, and `copy`/`cut`/`paste` the same way (around lines 511–530). Capture-phase delegation sees the event before the page's own handler can `stopPropagation`, and it survives a re-rendered SPA without rebinding.

Element identity is a chain, not a single CSS selector. `packages/browser-common/src/utils/autocapture-utils.ts` builds each node with `nth-child`, `attr__id`, `attr__class`, `attr__href` truncated to 2048 chars, and every other `attr__*` key (around lines 821–864). Direct text only: `getSafeText` walks child text nodes and refuses `textContent`, because a child can hold a secret the parent does not show (comment at lines 69–73). A sensitive-looking value is scrubbed before it is stored (line 56).

What is dropped, fail-closed:

- Ancestor walk stops at `body`. Depth past `MAX_DOM_ANCESTOR_DEPTH` or a cycle returns false (`shouldCaptureElement`, lines 520–534).
- `ph-sensitive` or `ph-no-capture` anywhere in the chain drops the event (line 532). `ph-include` forces it back in (line 538).
- `input[type=hidden]` and `input[type=password]` are never captured (lines 545–549).
- Name/id matching `/^cc|cardnum|ccnum|creditcard|csc|cvc|cvv|exp|pass|pwd|routing|seccode|securitycode|securitynum|socialsec|socsec|ssn/i` is dropped (lines 555–560).
- Default ignore list is `.ph-no-autocapture` and `[data-ph-no-autocapture]` (line 173).
- URL allow/ignore lists and a DOM-event allow list sit in `shouldCaptureDomEvent` (lines 430+).

Rage clicks are a separate, opt-in cluster on the heatmap path (`packages/browser/src/heatmaps.ts` lines 262–267), not a property of every click. See section 2.

**What the others do instead.** rrweb does not emit analytics events; it records the DOM. OpenReplay emits `MouseClick` with a label and a selector from `modules/mouse.ts`, then classifies rage/dead later in a worker (section 2). Sentry replay records a click as a breadcrumb and only promotes a *slow* click (`packages/replay-internal/src/coreHandlers/handleClick.ts`). Faro and web-vitals do not autocapture clicks.

## 2. Rage, dead, and error clicks

Three different heuristics, none of them the same thing.

**Rage, posthog-js** (`packages/browser/src/extensions/rageclick.ts`). A click joins the previous one if Manhattan distance is under `threshold_px` (default 30) and the gap is under `timeout_ms` (default 1000). The third click in that cluster returns true (`DEFAULT_CLICK_COUNT = 3`). A miss resets the buffer to the new click. The config object itself is date-gated: `defaults >= '2026-05-30'` adds a content ignore list and `ignore_text_selection: true` (`posthog-core.ts` around lines 291–296), so a drag-select no longer looks like rage.

**Rage, OpenReplay** (`tracker/src/webworker/detectors/clickRage.ts`). Same element (label + selector), `MAX_TIME_DIFF = 300` ms, `MIN_CLICKS_IN_A_ROW = 3`. A `SetPageLocation` cuts the row so an SPA navigation cannot weld two pages into one rage. Empty label ends the row. This runs in the web worker over the message stream, which is the right place: the main thread only records clicks.

**Dead click, posthog-js** (`packages/browser/src/entrypoints/dead-clicks-autocapture.ts`, comment block at lines 97–130). A click or swipe is `$dead_click` / `$dead_swipe` only if *no* liveness signal fires inside its window:

- DOM mutation under `mutation_threshold_ms` (default 2500)
- scroll under `scroll_threshold_ms` (default 100)
- selection change under `selection_change_threshold_ms` (default 100), either side of the click
- `visibilitychange` or window focus/blur under `LIVENESS_SUPPRESSION_MS` either side — these only suppress, they never mark a click dead
- absolute backstop: nothing at all within `mutation_threshold_ms * 1.1`

Anchors are not candidates (a navigation is a real activation). The mutation observer is per root and stored in a `WeakSet`, so shadow roots can be observed without leaking.

**Dead click, OpenReplay** (`tracker/src/webworker/detectors/deadClick.ts`). Port of the old Go handler. `CLICK_RELATION_TIME = 1234` ms. Any of a long list of DOM-mutation message types (`CreateElementNode`, `SetNodeData`, `SetNodeAttributeURLBased`, adopted-stylesheet ops, …) counts as a reaction. Explicitly excluded: `NodeAnimationResult` (a spinner finishing would hide a real dead click) and `CanvasNode` (fires on scroll via IntersectionObserver). Clicks on known inputs are ignored, and the input-id set survives mutations — the Go version cleared it and then false-flagged the next input click. `flush()` advances `lastTimestamp` to session end so an unload is not read as an instant reaction.

**Slow click, Sentry** (`packages/replay-internal/src/constants.ts` and `coreHandlers/handleClick.ts`). `SLOW_CLICK_THRESHOLD = 3000` ms, `SLOW_CLICK_SCROLL_TIMEOUT = 300` ms. A `window.open` is treated as a mutation. Emits breadcrumb category `ui.slowClickDetected`. This is "the click handler was slow", not "the click did nothing".

**Mouse thrash, OpenReplay only** (`tracker/src/main/modules/mouse.ts`). Every 225 ms it computes acceleration of pointer travel. More than 4 direction changes and acceleration above `0.008` emits `MouseThrashing`. Not a click heuristic; a frustration signal the others do not have.

**Error click.** None of these SDKs join a click to a thrown exception inside the click handler. The closest is Sentry, which already has the exception and the click breadcrumb in one replay, so the join can be done at query time. `?` for a first-class error-click event in any of them.

## 3. Session replay

**Best recording engine: rrweb (MIT).** posthog-js, Sentry, and Highlight all drive it rather than replace it.

Full snapshot plus incremental mutations. `packages/rrweb/src/record/index.ts` takes a checkout when `incrementalSnapshotCount >= checkoutEveryNth` or `timestamp - lastFullSnapshot > checkoutEveryNms` (lines 228–231). Between checkouts the mutation observer emits attribute, text, and child-list changes (`docs/observer.md`).

Shadow DOM: `packages/rrweb/src/record/shadow-dom-manager.ts` patches `attachShadow`, keeps a set of native shadow roots, and observes each one (lines 48–64). Open shadow only; closed roots are not visible to script.

Iframes: `packages/rrweb/src/record/iframe-manager.ts` records same-origin frames from `contentDocument`. `recordCrossOriginIframes` switches to a postMessage bridge so a child frame running rrweb can ship its own events (lines 27–80). OpenReplay's `iframe_observer.ts` only reads `iframe.contentDocument` (line 7), so cross-origin frames are out unless the child page loads the tracker itself.

Canvas: `packages/rrweb/src/record/observers/canvas/canvas-manager.ts`. `sampling: 'all'` records every mutation; a numeric `sampling` is frames per second and snapshots on a `1000 / fps` timer (lines 66–159). The documented image-snapshot ceiling is 15 fps (`docs/recipes/canvas.md`). WebGL is the same path only if the page draws through the 2D or a captured context; a raw WebGL canvas needs the mutation hook, not the bitmap sampler. `?` for a WebGL-specific shader/call capture in this tree.

Stylesheets and fonts: `inlineStylesheet` defaults true, `collectFonts` defaults false (`record/index.ts` lines 79, 97). Inlining is what makes a replay survive a CSS URL that 404s later. Fonts stay off because they dominate payload.

Masking defaults in rrweb itself: `maskAllInputs: true` expands to every input type including password and textarea; otherwise only `password` is masked (`record/index.ts` lines 140–165). `blockClass` defaults to `rr-block`, `ignoreClass` to `rr-ignore` (lines 73–75).

**Who drives it.**

- posthog-js does not bundle the recorder in the default snippet. `extensions/replay/session-recording.ts` `_lazyLoadAndStart` (lines 178–220) fetches `lazy-recorder` through `loadExternalDependency` only after remote config says recording is on. A blocked script is flagged on the session (`SDK_DEBUG_RECORDING_SCRIPT_NOT_LOADED`) instead of failing silently. Masking passed into rrweb: `maskAllInputs` defaults true when any masking key is set (`lazy-loaded-session-recorder.ts` lines 693–710).
- Sentry replay (`packages/replay-internal`) buffers 60 s (`BUFFER_CHECKOUT_TIME`) and only uploads if an error happens, unless `replaysSessionSampleRate` samples the session. Flush window is 5 s to 5.5 s. A segment over `REPLAY_MAX_EVENT_BUFFER_SIZE` (20 MB) stops the replay. Session expires after 15 min idle, pauses at 5 min (`constants.ts`).
- Highlight imports `record` from rrweb directly (`sdk/highlight-run/src/client/index.tsx` lines 1–6) and tags block class `highlight-block` (line 766). Privacy setting defaults to `'default'` (line 373); `'strict'` is sent as `enable_strict_privacy`.

**OpenReplay does not use rrweb.** It has its own mutation encoder and a web worker. `tracker/src/webworker/BatchWriter.ts` writes protobuf-ish batches; `QueueSender.ts` gzip-compresses with `CompressionStream` once a batch passes `DEFAULT_COMPRESSION_THRESHOLD` (24 000 bytes), and only one batch is compressed or in flight at a time so ingest order holds (comment at lines 16–42, the #4836 bug). On unload it sends uncompressed rather than spend the gzip. Canvas is a first-class message (`app/canvas.ts`), not a bitmap bolted on.

## 4. Network capture

Patch `fetch` and `XMLHttpRequest`, keep the SDK's own traffic out, cap bodies, deny hosts.

**posthog-js** (`packages/browser/src/extensions/replay/external/network-plugin.ts`, `denylist.ts`). `recordBody` and `recordHeaders` default off. Bodies of binary/asset content types are never recorded even when `recordBody` is on (lines 195–250). `payloadHostDenyList` matches hostnames (`denylist.ts` lines 19–31). The SDK's own XHRs are marked in a `WeakMap` (`request.ts` `posthogXHRs`) because IE11 has no `WeakSet`, and observers skip them. Its `fetch` is the one captured at load, so a later page wrapper never sees the SDK's calls.

**Sentry** (`packages/replay-internal/src/coreHandlers/util/networkUtils.ts`, `constants.ts`). Body cap `NETWORK_BODY_MAX_SIZE = 150_000`; over that, `body.slice(0, NETWORK_BODY_MAX_SIZE)`. Console args cap at 5 000 (`CONSOLE_ARG_MAX_SIZE`).

**OpenReplay** (`tracker/src/main/modules/network.ts`). `capturePayload` defaults false (line 71). In private mode, or when capture is off, request and response bodies are deleted before send (lines 104–108). A sanitizer callback can parse JSON and rewrite the pair. `sessionTokenHeader: true` injects `X-OpenReplay-SessionToken` (lines 80–96) — a correlation token, not a W3C traceparent. `useProxy` is the migration path onto their proxy ingest.

**Trace context, best: Faro.** `packages/web-tracing/src/instrumentation.ts` registers a `W3CTraceContextPropagator` wrapped in `FaroPausablePropagator`, which stops injecting when Faro is paused or the session is unsampled (lines 140–175). Propagation is limited to `propagateTraceHeaderCorsUrls`, and the collector's own URLs are ignored so the SDK does not trace itself. This is the only one of the seven that emits a real `traceparent` a backend can join on.

**posthog-js tracing headers** (`extensions/tracing-headers.ts`) are a separate lazy script, loaded only when `tracing_headers` (or the deprecated `addTracingHeaders`) names hostnames. The patch list is mutated in place so a failed reload cannot keep sending headers to stale hosts (lines 49–68). It passes `get_distinct_id()` and the session manager into the patch, not a W3C trace id.

**Highlight** records headers and body only when `networkRecording.recordHeadersAndBody` is set, can restrict to `destinationDomains`, and redacts by `bodyKeysToRedact` (`listeners/network-listener/network-listener.ts`). Default off.

Performance resource timing is a different channel and carries no headers or bodies. Faro observes `resource` entries and rebuilds DNS, TLS, TTFB (`instrumentations/performance/performanceUtils.ts` `createFaroResourceTiming`). OpenReplay and posthog-js use the same observer for timing only.

## 5. Console and errors

**Console.** posthog-js wraps each level, records `log.source: console.${level}`, and guards against re-entrancy so a log line that itself logs does not recurse (`packages/browser-common/src/console-logs.ts` lines 358–422). The original method is always called; capture must not break the page. Faro does the same once, globally: `monitorConsole` (`instrumentations/_internal/monitors/consoleMonitor.ts`) patches a single time and fans out to subscribers, keeping `defaultUnpatchedConsole` so the patch can still print. Sentry truncates each arg at 5 000 chars. Highlight serializes args in a worker and caps a property at `PROPERTY_MAX_LENGTH = 2000` (`workers/constants.ts`, `highlight-client-worker.ts` lines 79–81).

**Errors.** All four hook `window.onerror` and `unhandledrejection`.

- Highlight (`listeners/error-listener.tsx`) saves the previous handlers, parses with `error-stack-parser`, strips its own frame, and reports `type: 'window.onerror'` plus an optional `exception.cause`.
- OpenReplay (`modules/exception.ts`) prefers `error-stack-parser-es` and falls back to the `ErrorEvent`'s `filename`/`lineno`/`colno` when parse throws.
- Faro (`instrumentations/errors/getErrorDetails.ts`) builds frames via `getStackFramesFromError` / `parseStacktrace`, with a Safari-extension cleanup in `stackFrames/`.
- Sentry's browser SDK takes a `stackParser` argument (`packages/browser/src/eventbuilder.ts`) and does the parse client-side; symbolication is server-side. None of these SDKs fetch source maps in the browser. `?` for a client-side source-map consumer in any of them — the client sends file, line, column, and the server applies maps uploaded at build time.

## 6. Performance

**Best: web-vitals, consumed with attribution by Faro.** `web-vitals/src/index.ts` exports `onCLS`, `onFCP`, `onINP`, `onLCP`, `onTTFB`. The attribution build (`src/attribution/`) adds the why:

- INP (`attribution/onINP.ts`): `inputDelay`, `processingDuration`, `presentationDelay`, `interactionTarget`, and the longest script whose timing intersects the interaction. LoAF entries (`long-animation-frame`) are buffered because they arrive out of order; the observer is `observe(['long-animation-frame'], handleLoAFEntries)` (line 487). Script subpart is `script.startTime` against `interactionTime + inputDelay + processingDuration` (lines 315–366).
- LCP (`attribution/onLCP.ts`): `timeToFirstByte`, `resourceLoadDelay`, `elementRenderDelay`, the element selector, and the resource URL (lines 88–183).
- CLS (`attribution/onCLS.ts`): `largestShiftTarget`, `largestShiftValue`, `loadState` (lines 95–100).

Faro maps those fields onto measurements one for one (`instrumentations/webVitals/webVitalsWithAttribution.ts` lines 74–171): `input_delay`, `processing_duration`, `presentation_delay`, `longest_script_intersecting_duration`, `longest_script_invoker_type`, plus TTFB's `dnsDuration`, `connectionDuration`, `requestDuration`, `waitingDuration`, `cacheDuration`.

**Long frames as their own signal.** OpenReplay `modules/longAnimationTask.ts` observes `long-animation-frame` directly and ships `blockingDuration`, `firstUIEventTimestamp`, and `JSON.stringify(entry.scripts)` — invoker, source URL, function name, `forcedStyleAndLayoutDuration`. Gated by `opts.longTasks`. Highlight's `jank-listener.ts` does not use LoAF; it times from click/keydown to the next animation frame against a measured RAF interval (30 samples, default 1000/60) and reports `jankAmount` plus a selector. LoAF is the better source where the browser has it; the RAF delta still works where it does not.

## 7. Session and identity

**posthog-js** (`packages/browser/src/sessionid.ts`). Idle timeout defaults to 30 minutes (`DEFAULT_SESSION_IDLE_TIMEOUT_SECONDS = 30 * 60`), hard cap 24 h (`SESSION_LENGTH_LIMIT_MILLISECONDS`). A new event past the idle gap rotates the id (line 385). `cookie_expiration` defaults to 365 days (`posthog-core.ts` line 334). `cross_subdomain_cookie` is derived from the current host (`isCrossDomainCookie`) and stored beside the distinct id (`posthog-persistence.ts` around 1415–1789); changing the flag rewrites the cookie so a parent domain and a subdomain do not diverge silently. Distinct id is a UUID minted at first load. `identify(new_distinct_id)` (`posthog-core.ts` line 3298) keeps the previous id as `$device_id` on first identify, registers `$user_id`, and emits the identity change so feature flags reload. `alias()` refuses to alias the people distinct id (that duplicates the person) and emits `$create_alias` (line 4219). Cookieless mode holds a sentinel distinct id until consent, then a real id is minted (core comments around lines 641–679).

**Faro** (`instrumentations/session/sessionManager/sessionConstants.ts`). `SESSION_EXPIRATION_TIME = 4 h`, `SESSION_INACTIVITY_TIME = 15 min`, storage key `com.grafana.faro.session`. `persistent: false` by default, so sessionStorage; persistent mode uses localStorage. No cross-subdomain cookie. User id is an API call, not an automatic merge.

**Sentry replay** (`packages/replay-internal/src/constants.ts`, `session/fetchSession.ts`). Idle pause 5 min, idle expire 15 min, max replay 60 min, stored in `sessionStorage` under `sentryReplaySession`. Sampling is decided up front: `getSessionSampleType` returns `'session'`, `'buffer'`, or false (`session/createSession.ts`). Buffer mode keeps 60 s and only uploads on error. `Sentry.setUser` is the identify equivalent; the replay session id does not by itself merge anonymous history into a person.

**OpenReplay** (`app/session.ts`, `app/index.ts`). Session token and page number live in sessionStorage. `bfcacheRestartThreshold` defaults to 30 min: a page restored from the back-forward cache resumes the session if the freeze was shorter, otherwise starts fresh (index.ts lines 147–152). `setUserID` writes metadata; it does not re-key the session. Anonymous-to-identified merge of the PostHog kind is not in the tracker. `?` for a person-merge on the OpenReplay server.

## 8. Delivery

**posthog-js** (`packages/browser/src/request.ts`, `request-queue.ts`). Flush every `DEFAULT_FLUSH_INTERVAL_MS` (3 s). Compression defaults to `'best-available'` (`posthog-core.ts` lines 386, 2030): `fflate` `gzipSync` with `mtime: 0` so the bytes are stable, sent as the body. `sendBeacon` cannot set a content type on an `ArrayBuffer`, so the body is wrapped in a `Blob` (lines 500–530). The page's keepalive quota is 64 KiB shared, not per request; the SDK stays under 80% (`KEEP_ALIVE_THRESHOLD`) and tracks its own in-flight bytes, knowing other vendors still consume the rest. A rejected beacon above `BEACON_SPLIT_FLOOR_BYTES` (16 KiB) is halved and retried; below that floor a rejection means the quota is exhausted, so it falls back to `fetch` with keepalive *disabled* (a keepalive fetch would fail for the same reason) or XHR. Unload hooks `pagehide` where it exists, else `unload` (`posthog-core.ts` lines 1088–1091), because `beforeunload` is dropped for bfcache. Beacon bodies that cannot be gzipped fall back to base64 with the compression flag in the query string.

**Faro** (`packages/web-sdk/src/transports/fetch/transport.ts`, `deliveryQueue.ts`, `core/src/transports/batchExecutor.ts`). `visibilitychange` flushes. On unload, `keepalive: true`; a failed keepalive is retried once with keepalive off (lines 267–322). `deliveryQueue.ts` is a bounded queue: a reservation counts against `bufferSize` for the whole retry lifecycle, with `backoffMultiplier` and a give-up reason of `retries-exhausted` or `retry-after-too-long`.

**OpenReplay** (`tracker/src/webworker/QueueSender.ts`). Gzip via `CompressionStream` in the worker, threshold 24 KB, single in-flight compression so a small batch cannot overtake a large one. Unload skips gzip. `BatchWriter` holds devtools/analytics batches until the first visual batch, because an asset-only batch is useless to the player.

**Highlight** (`workers/highlight-client-worker.ts`). `fflate` `compressSync` in a worker, then base64 through a `FileReader`, posted to a GraphQL mutation. Properties truncated at 2 000 chars. Retry cap `MAX_PUBLIC_GRAPH_RETRY_ATTEMPTS`.

**Ad-block evasion.** posthog-js treats a failed recorder fetch as an ad blocker when the path matches `/static/<script>.js` and records that on the session rather than retrying blindly (`session-recording.ts` comment at lines 201–220). The durable fix all of them document is a first-party proxy: OpenReplay's `ingestPoint` (`app/index.ts` line 136) and `useProxy`, Faro's collector URL, Sentry's tunnel option. `?` for a built-in domain-fronting path in any SDK — the proxy is operator configuration, not SDK code.

## 9. Privacy

Defaults, from most locked-down:

- **Sentry replay**: `maskAllText = true`, `maskAllInputs = true` (`packages/replay-internal/src/integration.ts` lines 119–120). Attributes `title` and `placeholder` are dropped too (`DEFAULT_IGNORED_ATTRIBUTES`).
- **rrweb**: password always masked; `maskAllInputs: true` covers every input type (`record/index.ts` lines 140–165). `rr-block` removes the node, `rr-ignore` skips it.
- **posthog-js**: `maskAllInputs ?? true` once any masking option is configured (`lazy-loaded-session-recorder.ts` line 704). Autocapture separately drops passwords, hidden fields, and the card/SSN name regex, and honors `ph-no-capture`.
- **OpenReplay**: `privateMode` defaults false (`app/sanitizer.ts` lines 79–90). When on, it is a floor: everything is obscured unless an ancestor matches `[data-openreplay-unmask]`, and the unmask covers the shadow-composed subtree (`isUnmasked`, lines 42–61). Explicit masks are `[data-openreplay-obscured]` / `[data-openreplay-masked]` (obscure) and `htmlmasked` / `hidden` (drop). Emails in text are obscured by default (`obscureTextEmails: true`), long numbers are not. Input values are star-replaced by a whitespace-preserving regex (lines 70–74).
- **Highlight**: `privacySetting` defaults `'default'`; `'strict'` sets `enable_strict_privacy` (`index.tsx` lines 373, 633). Block class `highlight-block`. Network bodies off unless asked, with `bodyKeysToRedact`.

None of them redact free text with a general PII model on device. The mechanisms are selector masks, input-type masks, and a few regexes. That is the right default: a model that misses once leaks, a mask that misses once leaks less.

## 10. Bundle size and lazy load

**posthog-js** is the one that actually keeps the recorder off the initial parse. The snippet loads `array.js`; remote config arrives inside it (`remote-config.ts`). The recorder (`rrweb.record` plus `initSessionRecording`) is a second fetch, `lazy-recorder`, and only if recording is enabled (`session-recording.ts` lines 178–201). Tracing headers are a third lazy script (`tracing-headers.ts` `_loadScript`). `disable_external_dependency_loading` turns all of that off for a bundled build.

Sentry ships replay as `@sentry/replay` / `replay-internal`, imported only if `replayIntegration()` is in the integrations array (`integration.ts` line 77). Buffer mode means the code is present but upload is conditional.

Highlight links rrweb into the client bundle (`index.tsx` imports `record` directly). The first-load snippet is a separate package entry (`firstloadVersion`), and the worker holds fflate and the GraphQL client so the main thread does not compress.

OpenReplay's tracker (`@openreplay/tracker` 19.0.0-beta.0, MIT) does the heavy work in `src/webworker`: encoding, detection, gzip. The main thread observes and posts messages.

Faro splits tracing into `@grafana/faro-web-tracing`, so a RUM-only build never loads OpenTelemetry.

web-vitals is intentionally tiny: five metric functions, attribution in a separate entry (`web-vitals/attribution`).

## Best-of-breed SDK blueprint

What an ideal zero-touch SDK has to implement, who does it best today, and whether you can lift the code.

1. **One capture-phase document listener for click, change, submit, and clipboard.** posthog-js `autocapture.ts`. Reusable: the browser package is `(Apache-2.0 AND MIT)` (`packages/browser/package.json`); `@posthog/core` is MIT (`LICENSE` line 222). Copy the pattern, do not vendor the package blindly — the dual license applies to the browser bundle.

2. **Element chain with nth-child, id, class, truncated href, and direct text only.** posthog-js `autocapture-utils.ts` `getSafeText` plus the `attr__*` serializer. Same license caveat. Do not use `textContent`.

3. **Fail-closed sensitive-input filter.** Password and hidden types, plus the card/SSN/password name regex, plus `ph-no-capture` on any ancestor, plus a depth/cycle cap. posthog-js `shouldCaptureElement`. Same license.

4. **Rage click: 3 clicks, ~30 px, ~1 s, reset on a move or a navigation.** posthog-js `rageclick.ts` for the geometry; OpenReplay `clickRage.ts` for cutting the row on `SetPageLocation`. OpenReplay tracker is MIT (`tracker/tracker/package.json`).

5. **Dead click from absence of signal, not from a timer alone.** posthog-js: mutation 2500 ms, scroll 100 ms, selection 100 ms, visibility and focus as suppress-only, absolute backstop at 1.1×. OpenReplay's worker port is the one to copy if detection should not run on the main thread, including the "inputs stay inputs" and "flush advances the clock" fixes.

6. **Slow click as a separate event.** Sentry `handleClick.ts`, 3 s threshold, `window.open` counts as a mutation. MIT (`packages/replay-internal/package.json`).

7. **Replay = rrweb.** MIT (`rrweb/package.json`). Full snapshot, incremental mutations, checkout every N ms and every Nth event, `attachShadow` patch, same-origin iframes plus `recordCrossOriginIframes` postMessage, canvas at a numeric fps (cap 15 for image snapshots), `inlineStylesheet: true`, `collectFonts: false`.

8. **Mask all inputs and all text by default.** Sentry's `maskAllText`/`maskAllInputs` default true is the strictest reusable default (MIT). rrweb's own default only masks passwords unless `maskAllInputs` is set — turn it on. Add OpenReplay's composed-tree unmask (`[data-openreplay-unmask]` covers shadow descendants) if you need a private-by-default mode; the tracker file is MIT, the rest of the OpenReplay monorepo is AGPL outside marked MIT directories (`LICENSE`).

9. **Lazy-load the recorder.** posthog-js `lazy-recorder` via `loadExternalDependency`, and record a session property when the script is blocked. Same dual-license caveat. Ship tracing and replay as separate chunks the way Faro splits `@grafana/faro-web-tracing` (Apache-2.0).

10. **fetch and XHR patch, SDK traffic excluded, bodies off by default, hard cap, host denylist.** Sentry's 150 KB slice is a concrete cap (MIT). posthog-js's `WeakMap` of its own XHRs and "capture fetch at load" is the exclusion trick. OpenReplay's `capturePayload: false` plus delete-body-in-private-mode is the right default.

11. **W3C traceparent on same-site calls only, paused when the session is unsampled.** Faro `FaroPausablePropagator` over `W3CTraceContextPropagator`, gated by `propagateTraceHeaderCorsUrls` (Apache-2.0). This is what joins a replay to a backend trace. A custom session-token header (OpenReplay, posthog-js) is a fallback for services you cannot put OpenTelemetry on.

12. **Resource timing alongside bodies.** Faro `createFaroResourceTiming` (Apache-2.0). Bodies tell you what was asked; resource timing tells you where the time went, and it works for requests you must not read.

13. **Console wrap once, call through to the original, cap each arg.** Faro's `monitorConsole` for the single patch (Apache-2.0); Sentry's 5 000 character cap or Highlight's 2 000 (Highlight client is Apache-2.0, `sdk/highlight-run/package.json`).

14. **onerror + unhandledrejection, parse client-side, symbolicate server-side.** OpenReplay's `error-stack-parser-es` with an `ErrorEvent` fallback (`exception.ts`, MIT tracker). Do not fetch source maps in the page. Upload maps at build time.

15. **web-vitals attribution build, not the bare metrics.** `web-vitals/attribution` (Apache-2.0): INP decomposed into input delay / processing / presentation plus the longest LoAF script; LCP decomposed into TTFB / resource load / element render; CLS with the shift target. Faro shows the exact field mapping to copy.

16. **Long animation frames as a stream, with a RAF fallback.** OpenReplay `longAnimationTask.ts` for `blockingDuration` and script invokers (MIT). Highlight `jank-listener.ts` where `long-animation-frame` is missing (Apache-2.0).

17. **Session: 30 min idle, 24 h max, 365-day identity cookie, rotate on bfcache restore after 30 min.** posthog-js for idle/max/cookie; OpenReplay for the bfcache threshold. Cross-subdomain cookie only when the host is a suffix of itself, and rewrite the cookie when the flag changes (posthog-js persistence).

18. **identify merges, it does not fork.** Keep the anonymous id as `$device_id`, emit one identity event, refuse to alias an id that is already a person (posthog-js `identify` / `alias`). Cookieless sentinel until consent.

19. **Flush on a short interval, gzip, beacon on pagehide, respect the 64 KiB keepalive quota.** posthog-js: fflate with `mtime: 0`, blob-wrapped beacon, halve-and-retry above 16 KiB, keepalive-disabled fetch fallback, 80% of 64 KiB budget. OpenReplay's worker `CompressionStream` with single-flight ordering is better if you already have a worker. Faro's "retry the failed keepalive once without keepalive" is the missing edge.

20. **Bounded retry queue that counts in-flight retries against the cap.** Faro `deliveryQueue.ts` (Apache-2.0). Give up on `retries-exhausted` and on a `retry-after` that is too long.

21. **First-party ingest proxy as configuration, plus a session flag when the recorder script is blocked.** posthog-js for the flag; OpenReplay `ingestPoint` / Faro collector URL for the proxy. Do not build domain fronting into the SDK.

22. **Do the expensive work off the main thread.** OpenReplay's worker (encode, rage/dead detection, gzip, MIT) is the model. Highlight's worker (fflate + upload, Apache-2.0) is the smaller version.

Lift rrweb (MIT), web-vitals (Apache-2.0), and Faro's tracing and transport (Apache-2.0) as dependencies. Lift the OpenReplay tracker files and Sentry replay's masking defaults as MIT reference, not as runtime dependencies — both are wired into their own pipelines. Treat posthog-js as the spec for autocapture, identity, and beacon behavior, and reimplement those three against the license you actually want, because the browser package is Apache-2.0 AND MIT.