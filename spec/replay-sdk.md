# Browser replay delivery

`src/replay-delivery.ts` exports the recorder-child boundary `ReplayDelivery`.
The recorder owns consent, masking and lazy rrweb loading; it must await
`beginSession(session_id)` before `append(event)`. Session changes seal the old
chunk. Await append calls in capture order. `flush()` seals and drains;
`finalHandoff()` queues cached-token beacon/keepalive work synchronously and
must be called directly from pagehide, without awaiting asynchronous work.
Only already-appended events are eligible for final handoff.

`openReplayOutbox(destination, factory?, budget?)` opens a dedicated IndexedDB
store. The caller must use the same project/ingest destination identity as the
events outbox; never share a partition between projects. Replay has a separate
16 MiB byte budget and 24-hour chunk expiry. Oldest chunks are evicted first.
Session sequence watermarks survive eviction, acknowledgement and expiry.
Allocation is transactional across tabs and starts at zero; allocation gaps
are allowed, reuse is not. Terminal 410 persists a session marker and removes
all its pending chunks. Recorder session IDs must never be recycled.

Chunks seal after five seconds or before the next event exceeds the size cap.
Size rollover starts draining immediately, even during continuous capture.
Only sealed immutable chunks enter the shared outbox: an open chunk remains
private to its delivery instance until a size/time/session/flush boundary.
This prevents another tab from uploading a partial body under the same retry
identity. A crash before sealing can lose that open capture window.
Final handoff seals synchronously and starts its IndexedDB write before queuing
beacon/keepalive; keepalive acknowledgement removal waits for that write.
Plain JSON is conservatively bounded below 512 KiB, also below the 8 MiB
expanded cap; indivisible events exceeding that limit are discarded. Gzip
runs in an immutable SHA-named classic worker asset published through the SDK
manifest, not blob URLs or module workers. CSP/worker failures fall back to
main-thread CompressionStream, then plain JSON. Deployments allowing workers
must allow the SDK asset origin in worker-src; no unsafe-eval is needed.

Normal delivery persists before posting to `/_turmeric/r`. A 200 removes the
chunk only after the IndexedDB deletion commits. 408/429/5xx and network errors
use the event transport's jittered exponential backoff. Retries preserve seq
and chunk_id, including a 503 after object write. Tokens are selected for the
chunk session through Tokens; expired/not-yet-valid and session-mismatch
responses invalidate that session and permit one immediate renewed attempt.
While a retry is scheduled, size/time/session boundaries and explicit flush
continue sealing and persisting chunks but do not start another normal upload.
Only the scheduled callback re-enables draining the oldest failed chunk.

All SDK channels reserve from one 52,428-byte final-handoff quota (80% of the
browser's shared 64 KiB). Oversized chunks remain durable. Beacon acceptance
is not PubAck: a queued beacon keeps its durable chunk for acknowledged replay.
Beacon quota reservations remain for the document lifetime because the browser
exposes no completion callback. Keepalive reservations release on completion.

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

- Recorder session generations prevent stale mutations crossing snapshots;
  sampled sessions can activate recording after an unsampled initial session.
- Separate recorder size enforcement and real classic Chromium upload coverage
  include masked snapshots, mutations, session snapshots and pagehide handoff.

