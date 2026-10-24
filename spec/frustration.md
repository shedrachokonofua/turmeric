# Browser frustration signals

The analytics-consented `features.frustration` switch installs the lazy detector.
Network and error producers retain their own independent consent, sampling and
cookieless gates. Frustration never enables those producers. Signals use the
normal events channel, including its redaction, sampling, rate cap and hooks.

The pure `createDetector` consumes monotonic `performance.now()` facts. Error
ISO timestamps explicitly convert via `performance.timeOrigin`. Network facts
come from actual fetch/XHR lifecycle callbacks, before body reading; resource
facts use resource timing timestamps. UUIDs and trace IDs are those of the
original diagnostic records, even if downstream delivery drops those records.

Named thresholds (milliseconds; distance in CSS pixels):

- `RAGE_COUNT = 3`, `RAGE_WINDOW_MS = 1000`, `RAGE_RADIUS_PX = 30`, inclusive.
- `DEAD_MS = 2500`, inclusive: no mutation, navigation, request start, focus or
  scroll response. Inputs, selects, textareas, labels and editable elements
  are excluded, as is text selection.
- `SLOW_MS = 3000`, exclusive: first mutation or navigation after this delay.
  A dead click can subsequently become a slow click; neither replaces the other.
- `ERROR_MS = 1000`, inclusive: latest preceding click links `$error_uuid`.
  Only exceptions and unhandled rejections qualify, not console records.
- `API_MS = 2000`, inclusive at request **start**, not completion: latest
  preceding click links `$network_uuid` and `$trace_id` on status >=400 or
  failure. Successful responses do not emit signals.

Rage is suppressed by navigation and text selection, number inputs,
`role=spinbutton`, and controls marked `data-turmeric-stepper` or
`data-turmeric-increment` (including descendants). A group emits once and
requires the same DOM target; selectors and names are captured with the same
privacy helpers as autocapture. Selection content is never read.

Every event has `$frustration_type`, `$click_id` (page-local), `$click_ts`
(monotonic milliseconds), `$elements` and `$el_name`. Event names are
`$rageclick`, `$dead_click`, `$slow_click`, `$error_click`, `$api_error_click`.

The lazy adapter creates a blob worker without changing CSP. The detector
source is self-contained apart from a serialized thresholds object, so no
module identifiers are needed inside the worker and minification cannot
change the contract. If `worker-src` blocks the worker, construction or
asynchronous startup failure replays the bounded fact journal into the exact
same detector on the main thread. Signal IDs prevent duplicate delivery
during fallback. No unsafe-eval or CSP relaxation is required. The journal
retains at most 2000 facts / 30 seconds; the detector retains at most 100
clicks and 200 request associations for 30 seconds. Slow responses beyond
that horizon are intentionally not attributed. Each click schedules exactly
two one-shot deadline checks, at `RAGE_WINDOW_MS` and `DEAD_MS`; the adapter
never runs an interval, and DOM facts keep their original timestamps.
Same-document navigation arrives from the navigation module's internal
subscription. Its URL-change producer is installed whenever frustration is
enabled, even when `features.navigation` is off and no pageview/pageleave is
emitted. Reinitialization stops observers, timers, subscriptions and workers,
including when the feature is switched off.

Selected text excludes a click from dead-click detection for the full
`DEAD_MS`, and excludes it from a rage group only within `RAGE_WINDOW_MS`.
Navigation excludes a click from both. A click that was dead at 2500 ms can
still produce `$slow_click` when its first mutation or navigation arrives
after 3000 ms. A first response at exactly 3000 ms is not slow, but does not
undo a dead-click event already emitted at 2500 ms.

Measured with Bun 1.3.14 after a clean build: the lazy frustration chunk is
2271 gzip bytes. The ESM entry is 6157 bytes, but its complete static import
graph totals 16919 bytes (shared chunks included); the entry-only size gate
does not count those shared chunks. The recorded pre-item entry baseline was
14646 bytes. These entry measurements are not directly comparable after
chunk splitting. The IIFE is 25380 gzip bytes, including lazy features.
