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

Click events include `$click_id`, `$click_ts`, `$elements` and `$el_name`.
All frustration signals carry `$frustration_type`, `$frustration_weight`,
`$current_url` (the page path) and `$page_group`.

The lazy adapter creates a blob worker without changing CSP. The detector
source is self-contained apart from a serialized thresholds object, so no
module identifiers are needed inside the worker and minification cannot
change the contract. If `worker-src` blocks the worker, construction or
asynchronous startup failure replays the bounded fact journal into the exact
same detector on the main thread. Signal IDs prevent duplicate delivery
during fallback. No unsafe-eval or CSP relaxation is required. The journal
retains at most 2000 facts / 30 seconds; the detector retains at most 100
clicks and 200 request associations for 30 seconds. Slow responses beyond
that horizon are intentionally not attributed. Clicks schedule one-shot rage
and dead deadlines. Visible input resets a one-shot idle deadline at 10001 ms.
There is no interval; DOM facts keep their original timestamps.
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

## Movement And Page Signals

Named thresholds live in `THRESHOLDS` in `frustration-logic.ts`. Windows are
inclusive except inactivity, which is strictly greater than 10000 ms.

- `movementWindowMs = 2000`: common sliding window, reset after each signal.
- `mouseReversals = 4`, `mouseMinPx = 10`: four direction reversals (negative
  vector dot product); ignore movement shorter than ten CSS pixels.
- `scrollReversals = 4`, `scrollMinPx = 20`: four vertical reversals;
  ignore movements shorter than twenty CSS pixels.
- `hoverTransitions = 6`: six alternating pointer enter/leave transitions on
  the same element; descendant crossings do not count.
- `fieldCycles = 3`: three empty-to-nonempty transitions after clears on the
  same field. Focus is activity but not a clear/retype. Neither values nor
  lengths leave the main thread; sensitive and ignored fields are excluded.
- `zeroClickMs = 5000`: pageleave with zero clicks and at least five seconds
  cumulative visible time produces `$zero_click_page`.
- `idleMs = 10000`: `$inactivity` once per visible idle stretch, with
  `$duration_ms` at detection. Input starts another stretch; hidden time is
  excluded. Keyboard, pointer, click, field, focus and scroll are input.
  Query strings and fragments do not change idle-stretch deduplication; leaving
  a page after its idle signal does not emit another for the same stretch.
- `routeWindowMs = 10000`: A -> B -> A within ten seconds produces
  `$back_and_forth` on the returning page; A and B must differ.

The remaining names are `$mouse_thrash`, `$excessive_scroll`, `$hover_thrash`
and `$field_thrash`. Per-target state is bounded to 100 entries.

## Scores

Weights `[INFERENCE]`: rage 20, dead 10, slow 10, error click 25, API error
click 25, mouse thrash 10, excessive scroll 10, hover thrash 5, field thrash
15, zero-click 5, inactivity 5, back-and-forth 10. These are heuristic evidence
weights, not calibrated probabilities.

On route transition or pagehide, `$frustration_score` reports the pageview's
sum capped at 100, `$frustration_counts` by signal type, and `$page_group`.
The pure detector accepts a navigation route template as `group`; the current
navigation producer has no template contract, so the adapter supplies the
pathname with numeric, UUID and long hex ID segments collapsed to `:id`.
Consumers group these pageview scores by `$page_group`; groups do not mix
individual pageview counts. State resets on each pageview, not visibility.
Repeated pagehide is idempotent. On pagehide the bounded worker journal is
replayed synchronously to avoid waiting for a worker response during unload.
The replay then ticks at the furthest scheduled click deadline, so a click
with no response is judged dead or rage even though its timer was cancelled.
A click younger than that deadline is not. Same-document navigation is not
this path: its navigation fact still excludes the click from both signals.

Migration 004 adds per-type count states and `frustration_weight` to sessions.
`session_frustration` exposes capped `frustration_score` and `notability`.
Session frustration is `min(100, sum(weights))`, not a sum of capped pageview
scores. Notability `[INFERENCE]` is `min(100, sum(weights) + 20 * errors +
5 * console_errors + 10 * network_errors + 10 * poor_vitals)`. Errors retain
003's occurrence counts, including coalesced errors. Every poor vital record
contributes ten. Caps apply after merging all states, so block boundaries and
background merges cannot change ordering. No earlier migrations are changed;
the new aggregates cover inserts after migration, not historical backfill.
