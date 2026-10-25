# Browser self-profiling payload

`VitalRecord.profile` contains `tp1.` followed by standard base64 of gzip JSON.
The decoded object has four arrays:

- `samples`: `[timestamp, stackId|null]` tuples; browser performance-clock milliseconds.
- `stacks`: `[frameId, parentId|null]` tuples.
- `frames`: `[name, resourceId|null, line|null, column|null]` tuples.
- `resources`: resource URL strings.

Frame names pass through the SDK text privacy filter and resources through the
URL privacy filter before serialization or compression. Array indexes retain
browser trace references. Payloads exceeding 24 KiB before or after gzip are
dropped; sampling buffers contain at most 200 samples at a 10 ms interval.

Web-vitals target generation applies the SDK element naming, sensitive-element,
and ignore policies while the target node is available. Rejected targets return
an empty selector, preventing the library's raw-selector fallback.

When profiling is enabled and the browser permits it, sampling starts before
performance observer notifications. Buffers rotate in 200 ms windows (timers
may be delayed by a long task). Only windows selected by an interaction, long
task, or long animation frame notification are sent. Each trace is inline in a
separate `loaf` record, not a reference to unavailable data. Its identity is
snapshotted at the start of its sampling window. Document web-vitals resolve
identity from the document's session-transition history at the measured entry's
timestamp (INP interaction time, CLS largest shift, or the metric entry).
Standalone LoAF records use `performance.timeOrigin + entry.startTime` against
the same history, including frames delivered by buffered observers.
An idle/max-age rollover boundary is the previous session's expiry, not the
later capture listener time, so the rollover-triggering interaction belongs to
the new session even when its performance entry predates listener execution.
Neither refreshes session activity. Profiling stops when capture policy is
disabled or replaced.

Vitals and profiling share a standalone lazy classic leaf, registered at
`Symbol.for("turmeric.asset.vitals")` with `installVitals`. ESM uses native
lazy imports. The content-addressed build compiles leaves before the entry;
Frustration is the other performance-only leaf and is not part of startup.
Measured injected startup is 16,688 gzip bytes; both leaves are 16,422.
Measured ESM startup is 17,005 gzip bytes; performance-only modules are 12,077.
No profiler code is fetched in disabled or cookieless mode. Optional load
failure leaves event capture operational. New optional producers follow the
asset extension API in `docs/spec.md` and the edge catalog in `spec/edge.md`.

