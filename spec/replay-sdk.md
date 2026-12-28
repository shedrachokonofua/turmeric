# Browser replay delivery

`src/replay-delivery.ts` exports the recorder-child boundary `ReplayDelivery`.
The recorder owns consent, masking and lazy rrweb loading; it must await
`beginSession(session_id)` before `append(event)`. Session changes seal the old
chunk. Await append calls in capture order. `flush()` seals and drains;
`finalHandoff()` queues cached-token beacon/keepalive work synchronously and
must be called directly from pagehide, without awaiting asynchronous work.
Only already-appended events are eligible for final handoff.

## Storage and ownership

`openReplayOutbox(destination, factory?, budget?, options?)` partitions by ingest URL and project, not user identity.
The existing `turmeric-replay` database stays at version 1 with `chunks` and `sessions` only.
It needs no new index. `turmeric-replay-open` version 1 holds masked open `chunks` and session tombstones in `meta`.
Consent and sampling gate recorder startup and recovery. Never persist unmasked input.
Allocate the session sequence at chunk start, from zero. Never recycle session IDs or reset watermarks after acknowledgement, expiry or eviction.

Each delivery generates a UUID and starts at epoch 1. Acquire the exclusive Web Lock
`turmeric-replay-owner:${partition}:${ownerId}` before creating the first row.
Only that owner and epoch may update an existing, unclaimed row without a tombstone.
Append refreshes the heartbeat and waits for the transaction to commit. Stop writing that chunk if an update fails.
Hiding a page does not release ownership. Stop attempts a seal before releasing the lock.

At recorder and session start, recover before the first normal send. Repeat at least every lease interval (default 30 seconds).
Try each row's owner lock with `ifAvailable`. Skip busy owners regardless of heartbeat age.
Only the holder can replace an abandoned claim. Without Web Locks, check heartbeat age again inside the claim transaction.
Require a full lease of inactivity. Only one claimant can change an unclaimed row.
Delete shredded rows without reporting loss.

Seal after five seconds, at size rollover, session change or flush. Freeze the committed body before upload.
Insert the sealed key only if absent. Wait for commit before deleting the matching open row.
Recovery can repeat this sequence after interruption. Only sealed rows enter normal delivery.
One chunk ID always has identical events, first and last timestamps and sequence across sends.
Only `sent_at` changes: each drain attempt, renewed-token retry and final handoff stamps the client time of that send.
Start delivery at startup and rollover without waiting for another event.

Commit new writes before expiry or eviction. Both stores share a 16 MiB budget per destination and a 24-hour lifetime.
Remove oldest first by creation time, sequence and chunk ID. Deleting an open row fences further updates.

## Delivery and loss

Drop indivisible events over the single-event cap before allocation, without a loss event.
Use the immutable classic gzip worker from the SDK manifest. Allow its asset origin in `worker-src`.
If the worker fails, try main-thread CompressionStream. Use plain JSON only if compression is unavailable.
Before posting to `/_turmeric/r`, reject wire bodies above 512 KiB or UTF-8 JSON above 8 MiB.
Never substitute plain JSON for oversized gzip. Discard the oversized chunk and continue.

HTTP 200 acknowledges a chunk. Network errors, 408, 429 and 5xx persist an incremented attempt and schedule jittered exponential backoff.
Startup, capture and flush cannot bypass a scheduled retry. For 401 expired/not_yet_valid or 403 session_mismatch,
invalidate the chunk session token and retry once with a renewed token if available.
Discard terminal rejections including 400, 409, 413 and failed renewals without backoff. Continue with the next chunk.
HTTP 410 fences the session in both databases, removes its sealed and open rows and clears local delivery state without loss reports.

Hidden and pagehide share one synchronous handoff. Use cached tokens and prebuilt JSON. Mark each chunk before sending it once.
Rule 1: if createOpen or updateOpen is unfinished, do not seal or beacon that chunk in this handoff.
Later delivery uses only the committed version, whether the write commits or aborts.
All channels share 52,428 bytes of final quota. Leave skipped chunks durable.
A queued beacon retains storage and quota for the document lifetime. Keepalive releases quota on completion.
Wait for both HTTP 200 and storage commit before acknowledgement removal. A 503 retains the chunk.

The outbox reports `$replay_chunk_lost` at most once per session and sequence, with only `session_id`, `seq` and `reason`.
Reasons are `budget_evicted`, `expired`, `too_large`, `storage_failed` and `http_<status>`.
Use `storage_failed` only when no committed row remains. Never include replay data or extend the session.
Do not report a queued beacon, retry, surviving chunk or session deletion. A reporting failure cannot interrupt delivery.

Remaining loss window: an event whose open-store write did not commit can still be lost, including an event that failed to save while its chunk survives. That event has no loss report. A committed open row or sealed row is recovered on the next eligible recorder start with unchanged sequence numbers, and that seq never gets $replay_chunk_lost.

## Lazy browser recorder

The standalone immutable classic recorder installs at
`Symbol.for("turmeric.asset.recorder")`. Replay consent, the replay switch,
session sampling and non-cookieless identity gate idle loading. Every observed
session transition re-evaluates sampling, including initially unsampled sessions.
Recorder epochs discard callbacks from a retired mirror; a new session waits
for delivery's session boundary before starting its full snapshot.

Inputs are always masked. `data-turmeric-mask` takes precedence over
`data-turmeric-unmask`; `data-turmeric-block` excludes subtrees. Canvas hooks
remain disabled; optional bitmap capture requires explicit region masks, and
a null mask skips the frame. Load failure emits `$replay_blocked` without
stopping core capture.

`bun run size` reports recorder raw/gzip bytes independently of performance
assets and startup, enforces the recorder gzip budget in `size-cap.json`, and
rejects recorder/rrweb code in the startup graph.

### Change Log

- Persist masked open chunks, recover departed owners and report terminal losses. Bound requests and deduplicate final handoff.

- Recorder session generations prevent stale mutations crossing snapshots;
  sampled sessions can activate recording after an unsampled initial session.
- Separate recorder size enforcement and real classic Chromium upload coverage
  include masked snapshots, mutations, session snapshots and pagehide handoff.

