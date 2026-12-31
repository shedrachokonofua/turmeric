# Browser replay delivery

`src/replay-delivery.ts` exports the recorder-child boundary `ReplayDelivery`.
The recorder owns consent, masking and lazy rrweb loading; it must await
`beginSession(session_id)` before `append(event)`. Session changes seal the old
chunk. Await append calls in capture order. `flush()` seals and drains;
`finalHandoff()` queues cached-token beacon/keepalive work synchronously and
must be called directly from pagehide, without awaiting asynchronous work.
Only already-appended, committed events are eligible for final handoff.
`SDK_INFO.version` is `0.2.0` and is emitted as `$lib_version` on every event
so post-rollout measurement separates new recorders from older tabs.

## Storage and compatibility

`openReplayOutbox(destination, factory?, budget?, options?)` partitions by
ingest URL and project, not user identity. Both existing IndexedDB databases
stay at version 1 so old tabs can run beside new tabs and rollback stays safe:

- `turmeric-replay` version 1 keeps `chunks` and `sessions` only. `chunks`
  holds only replay chunk rows with `partition`. `sessions` holds legacy
  session watermark/shred rows keyed by `[partition, session_id]`, plus new
  tagged records that older code never reads: durable acknowledgements
  (`["ack", partition, chunk_id]`), destination pause/block/probe state
  (`["dest", partition]`), and budget reservations (`["budget", partition]`).
- `turmeric-replay-open` version 1 keeps masked open `chunks` and session
  tombstones in `meta`. Never write non-tombstone records into `open.meta`,
  because older code shreds every session listed there.

Consent and sampling gate recorder startup and recovery. Never persist
unmasked input. Allocate the session sequence at chunk start, from zero.
Never recycle session IDs or reset watermarks after acknowledgement, expiry,
or removal.

Each delivery generates a UUID and starts at epoch 1. Acquire the exclusive
Web Lock `turmeric-replay-owner:${partition}:${ownerId}` before creating the
first row. Only that owner and epoch may update an existing, unclaimed row
without a tombstone. Append refreshes the heartbeat and waits for the
transaction to commit. Stop writing that chunk if an update fails. Hiding a
page does not release ownership. Stop attempts a seal before releasing the
lock.

At recorder and session start, recover before the first normal send. Repeat
at least every lease interval (default 30 seconds). Try each row's owner lock
with `ifAvailable`. Skip busy owners regardless of heartbeat age. Only the
holder can replace an abandoned claim. Without Web Locks, check heartbeat age
again inside the claim transaction and require a full lease of inactivity.
Delete shredded rows without reporting loss.

## Identity, acknowledgement, and budget

Use the immutable `chunk_id` for promotion, upload, acknowledgement, and
deletion across tabs. One `chunk_id` always has identical `session_id`, `seq`,
`events`, `first_ts`, and `last_ts` across sends; only `sent_at` changes to
the client time of each send.

Commit a durable acknowledgement record in `turmeric-replay.sessions` in the
same transaction that removes the sealed chunk, before deleting any leftover
open copy. Recovery, expiry, promotion, and retry saves check the
acknowledgement first. They never resend an acknowledged chunk, recreate it,
or report it lost or unsettled. Leftover open copies of acknowledged chunks
are deleted silently. Prune acknowledgement records only after
`now - createdAt > 24 hours` and no copy of that chunk exists in either
`turmeric-replay` or `turmeric-replay-open`.

Seal after five seconds, at size rollover, session change, or flush. Insert
the sealed row only if absent and not acknowledged or shredded. Wait for
commit before deleting the matching open row. Recovery repeats this sequence
after interruption and deletes any duplicate open copy silently while merging
send state upward into the sealed row. Only sealed rows enter normal
delivery.

Both stores share a 16 MiB budget per destination and a 24-hour lifetime. The
budget never removes a committed chunk, and new code never emits
`budget_evicted`. Before allocating a sequence number for the next event,
admission control reserves bytes against the deduplicated total across open,
sealed, claimed, and actively reserved chunks (each `chunk_id` counted once,
using a monotonic reservation version in `turmeric-replay.sessions` so two
tabs cannot oversubscribe across the two databases). When the event does not
fit:

- Refuse the event before calling `allocate(session)`.
- Keep and seal any committed open chunk so delivery can free space.
- Report `$replay_blocked` with `{ reason: "queue_full" }` once per episode,
  without replay content, and never as chunk loss.
- Resume capture once space frees and start with a new rrweb full snapshot so
  playback stays intact.

## Upload claims, final removals, and send states

The only final removals are acknowledgement, expiry, explicit ingest
rejection, `too_large`, and session shred (`410`). Before uploading a sealed
chunk, acquire a lease-bounded cross-tab upload claim on the row in
`turmeric-replay`. Re-check the claim and 24-hour expiry after token
acquisition and after compression. Never send a chunk after its final removal
or after it expires. Do not expire or report a chunk while its upload claim
is active.

Each chunk has one of three durable send states:

- `not_sent`: written explicitly when new code creates an open row. Only
  this state allows `$replay_chunk_lost` on expiry (or on a chunk's only send
  receiving an explicit ingest rejection).
- `may_have_reached_ingest`: recorded durably before or synchronously with
  every transmission (normal `fetch`, `keepalive`, or `sendBeacon`). Accepted
  beacons, lost responses, network errors, `408`, `429`, `5xx`, and blocked
  responses leave the chunk in this state.
- `unknown`: the row has no `sendState` field (written by an older SDK, or
  promoted by an older tab that dropped the field). Absence never means
  `not_sent`.

Settle `may_have_reached_ingest` and `unknown` identically. Re-send the same
`chunk_id`, `seq`, `first_ts`, `last_ts`, and `events` within the 24-hour
lifetime. HTTP `200` (non-HTML) acknowledges the chunk and removes it
silently. If an uncertain chunk can no longer be sent (expiry, `too_large`, or
a later terminal rejection after an earlier uncertain send), emit
`$replay_chunk_unsettled` once with only `session_id`, `seq`, and `reason`.
Never report it as `$replay_chunk_lost` or as delivered.

## Synchronous pagehide mark

Hidden and pagehide share one synchronous handoff. Use cached tokens,
prebuilt JSON, and the shared 52,428-byte final quota. Rule 1 still applies:
if `createOpen` or `updateOpen` is unfinished, do not seal or transmit that
chunk in this handoff. Never mark a chunk that this handoff does not try to
transmit (missing token, oversize, expired, blocked destination, or quota
exhausted). Because the document is unloading, `finalHandoff()` may still make
one quota-bounded handoff attempt during a transient `429` or two-chunk pause
(bounded by the 52,428-byte final quota and once per chunk ID via
`handedOff`); normal `flush()` and new page loads still honor the pause.

An IndexedDB write started during `pagehide` is not a valid send mark
because the page can exit before commit. Before calling `sendBeacon` or
`keepalive`, synchronously write a bounded mark entry (chunk ID and
timestamp, no replay content, capped at 256 entries / 16 KiB) to
`localStorage` under `turmeric:replay:marks:${partition}`. If the mark cannot
be recorded, do not transmit the chunk in `pagehide`; leave it stored for the
next recorder start. During recovery and expiry, inspect both IndexedDB
stores against the mark store before pruning marks, so aged rows still
retain their `may_have_reached_ingest` classification. Only prune a mark
after its chunk is durably acknowledged, or after it is absent from both
stores and past the 24-hour lifetime.

A queued beacon retains storage and quota for the document lifetime.
Keepalive releases quota on completion.

## Blocked destination and retries

Send both renewal (`POST /_turmeric/renew`) and upload (`POST /_turmeric/r`)
requests with `redirect: "manual"` so redirects stay visible and are never
followed.

- On renewal, a redirect, opaque redirect, `401`/`403`, HTML response, or
  non-token JSON response means the destination is blocked. The `Tokens`
  interface and core batch drop/retry behavior in `src/transport.ts` stay
  unchanged.
- On upload, a redirect, opaque redirect, HTML response (including status
  `200`), or `401`/`403` without a known ingest error code (`expired`,
  `not_yet_valid`, `session_mismatch`, `malformed`, `unknown_kid`,
  `bad_signature`, `origin_mismatch`, `origin_not_allowed`,
  `project_mismatch`) means the destination is blocked.
- A login page with status `200` never acknowledges a chunk.
- On known renewable `401 expired`, `401 not_yet_valid`, or
  `403 session_mismatch`, invalidate the token and renew once. A failed or
  blocked renewal never discards the chunk.

While blocked, keep committed chunks, stop all uploads, and let one tab at a
time probe renewal (coordinated via Web Lock and persisted `probeToken` /
`probeAt`) with bounded backoff capped at 60 seconds. A successful renewal
clears the renewal block but keeps the failure count until an upload actually
succeeds with HTTP `200`, so repeated upload blocks still back off to 60
seconds. Once renewal and upload succeed, uploads resume automatically in the
same delivery instance without a page reload or new session. On static pages
without `renewUrl`, `tokens.invalidate` is a no-op so a blocked response never
destroys the only valid token for replay or core delivery.

Keep one upload in flight per delivery instance, jittered exponential
backoff, the 512 KiB wire cap, and the 8 MiB decompressed cap. Drop
indivisible events over the single-event cap before allocation without a loss
event. Never substitute plain JSON for oversized gzip. HTTP `410` shreds the
session in both databases without loss reports.

Track `attempt` and `nextEligibleAt` per chunk so one failing chunk does not
block other ready chunks. Pause the whole destination (persisted in
`turmeric-replay.sessions` so reload or `flush()` cannot bypass it) on:

- a blocked destination,
- HTTP `429`, or
- retryable failures on two different chunks in a row with no success
  between them.

## Reporting events

Report at most once per `(session_id, seq)`, never emitting both lost and
unsettled for the same sequence. Only include `session_id`, `seq`, and
`reason` (no replay content). A reporting failure cannot interrupt delivery.

- `$replay_chunk_lost`: proven not stored (never sent, or its only send got
  an explicit ingest rejection). Reasons: `expired`, `too_large`,
  `storage_failed`, `http_<status>`.
- `$replay_chunk_unsettled`: sent at least once with no known outcome, or
  absent send state from an older SDK/tab. Counts as failed measurement
  coverage. Reasons: `expired`, `too_large`, `http_<status>`.
- `$replay_blocked`: new capture stopped. Emits `{ reason: "queue_full" }`
  once per budget-full episode. Recorder load failure keeps `{}`.

Remaining loss window: an event whose open-store write did not commit can
still be lost, including an event that failed to save while its chunk
survives. That event has no loss report.

## Lazy browser recorder

The standalone immutable classic recorder installs at
`Symbol.for("turmeric.asset.recorder")`. Replay consent, the replay switch,
session sampling and non-cookieless identity gate idle loading. Every
observed session transition re-evaluates sampling, including initially
unsampled sessions. Recorder epochs discard callbacks from a retired mirror;
a new session waits for delivery's session boundary before starting its full
snapshot.

Inputs are always masked. `data-turmeric-mask` takes precedence over
`data-turmeric-unmask`; `data-turmeric-block` excludes subtrees. Canvas hooks
remain disabled; optional bitmap capture requires explicit region masks, and
a null mask skips the frame. Load failure emits `$replay_blocked` without
stopping core capture.

`bun run size` reports recorder raw/gzip bytes independently of performance
assets and startup, enforces the recorder gzip budget in `size-cap.json`, and
rejects recorder/rrweb code in the startup graph.

### Change Log

- Bump SDK version to `0.2.0` (`$lib_version`).
- Replace oldest-first `budget_evicted` eviction with linearizable 16 MiB
  admission control, `$replay_blocked { reason: "queue_full" }`, and
  resume-with-full-snapshot.
- Add durable acknowledgements, cross-tab upload claims, three send states
  (`not_sent`, `may_have_reached_ingest`, `unknown`), synchronous bounded
  `localStorage` pagehide marks, and `$replay_chunk_unsettled`.
- Treat redirects, HTML responses, and non-token renewals as blocked with
  single-tab probes and automatic resume within 60 seconds.
- Isolate per-chunk retries and pause the destination on block, `429`, or
  retryable failures on two different chunks in a row.
