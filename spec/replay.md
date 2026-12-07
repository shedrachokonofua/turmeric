# Replay chunk upload

Status: ingest accepts `POST /_turmeric/r`, stores encrypted chunks and assets,
acknowledges uploads after index `PubAck`, and shreds sessions. Helm renders `[replay]`
caps and references `TURMERIC_REPLAY_KEKS` / `TURMERIC_REPLAY_ACTIVE_KID` from an
aether-owned secret. The chart does not create that secret.

The SDK posts one session's rrweb events as a chunk. Ingest stores the chunk
in object storage under a per-session key and publishes only the index to
NATS (decision 9: the stream's `max_payload` is 1 MB, and a chunk is larger
than that). The browser is acknowledged only after the index `PubAck`.

This is the SDK → ingest contract. The NATS message is the existing
`turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk}`, not a
second envelope.

Browser delivery and the typed recorder-child API are specified in
`spec/replay-sdk.md`.

## Transport

```
POST /_turmeric/r?t=<token>[&c=gzip]
```

Same-origin on every proxied host, and on the public ingest host. The Caddy
module proxies every `/_turmeric/*` path except `/_turmeric/renew` with the
path and raw query preserved, so this path needs no edge change.

| Query | Meaning |
| --- | --- |
| `t` | The ingest token (`spec/token.md`). Same carrier as `POST /_turmeric/e`. |
| `c` | `gzip` when the body is gzip; absent otherwise. |

The token rides in the query, so ingest never logs the request URI or the raw
query string. `Origin` is checked against `project.allowed_origins` before the
token is parsed. A disallowed origin is `403 origin_not_allowed` even when
the token is missing or malformed.

Verification order matches the batch endpoint: origin allowlist, token verify
with the origin bound, project match, gunzip under the decompressed cap, JSON
depth, typed parse, session binding. Caps come from `[replay]` and fall back
to the batch caps where the two mean the same thing (raw size, JSON depth,
body timeout).

The chunk's `session_id` must equal the token's session claim. A mismatch
rejects the chunk with `403 session_mismatch`.

## Body

One JSON object, gzip when `c=gzip`:

| Field | Type | Meaning |
| --- | --- | --- |
| `session_id` | string | Session this chunk belongs to. Must equal the token claim. |
| `seq` | integer | Monotonic per session, SDK-assigned, starting at 0. Stored as `UInt64`. |
| `chunk_id` | string | UUID the SDK reuses on every retry of this chunk. |
| `first_ts` | string | RFC 3339 UTC with milliseconds. Timestamp of the first event. Skew-corrected and clamped to `received_at`; must fall within the batch horizon (`received_at - 25 h` to `received_at`). |
| `last_ts` | string | RFC 3339 UTC with milliseconds. Timestamp of the last event. Skew-corrected and clamped to `received_at`; `last_ts >= first_ts` and `last_ts - first_ts` must not exceed 24 hours. |
| `sent_at` | string | RFC 3339 UTC with milliseconds, client clock at send time. |
| `events` | array | rrweb events, in order. Non-empty. |

`chunk_id` is the idempotency key. A retry of the same chunk posts the same
`chunk_id` and the same `seq`. Ingest writes the object only when it is
absent and publishes the index with `Nats-Msg-Id` = `chunk_id`, so a retry
stores one object and one index row.

## Caps

| Cap | Default | Rejection |
| --- | --- | --- |
| Raw body | `[replay] max_raw_bytes`, defaulting to `[ingest] max_raw_bytes` (512 KiB) | `413 body_too_large` |
| Decompressed JSON | `[replay] max_decompressed_bytes` (8 MiB) | `413 body_too_large` |
| JSON depth | `[replay] max_json_depth` (120) | `413 json_too_deep` |
| Body read | `[ingest] body_timeout_ms` (10 s) | `408` |

The batch route's process-wide eight-request lifecycle gate does not apply to
`POST /_turmeric/r`; a replay chunk is bounded by these caps only.

`[replay]` in `turmeric.toml` sets `max_raw_bytes` (default `[ingest]
max_raw_bytes`, 512 KiB), `max_decompressed_bytes` (default 8 MiB) and
`asset_min_bytes` (default 256). The Helm values are `config.replay.maxRawBytes`,
`config.replay.maxDecompressedBytes` and `config.replay.assetMinBytes`.

A gzip stream that does not decode is `400 bad_gzip`. A body that is not the
object above is `400 malformed_chunk`.

## What ingest stores

After the checks, ingest:

1. Applies the DOM text redaction floor (§17) to text nodes, attribute values
   and inline style values in `events`. Inputs are masked by the SDK before
   they are posted; this floor catches emails, JWTs, OAuth parameter values,
   Luhn-valid card numbers and long digit runs that landed in text.
2. Extracts inlined stylesheets (`_cssText`), font data URIs and image data
   URIs at or above `[replay] asset_min_bytes` (default 256). Each extracted
   blob is SHA-256 hashed and written once to `assets/{project_id}/{hash}`
   with a conditional put. The inline content is replaced by a reference (see
   below). A second session that inlines the same stylesheet adds no object.
3. Encrypts the resulting JSON with the session DEK and writes it to
   `replay/{project_id}/{session_id}/{seq:08}-{chunk_id}`.
4. Publishes one `IngestedReplayIndex` (one record) to
   `turmeric.ingest.<project_id>.replay_index` with `Nats-Msg-Id` = `chunk_id`.

The index record also carries `distinct_id`, the token user the chunk was
authenticated as, and empty when the token names none. Ingest writes it to
`turmeric.replay_index` so person erasure (§9) can find a session whose only
record is a replay upload. It is not exposed by the replay read routes.

`asset_refs` on the index record are the full project-scoped keys
(`assets/{project_id}/{hash}`), not bare hashes. `key_ref` is
`replay/{project_id}/{session_id}/key`. `bytes` is the stored ciphertext
size; `raw_bytes` is the decompressed JSON size before redaction and dedupe.
`bytes_stored` is ciphertext plus assets first created on behalf of this
chunk; it is stable across retries, unlike the per-request telemetry delta.
Conditional asset PUTs persist `x-amz-meta-accounting-owner` = chunk object
key; HEAD recovers ownership after an interrupted request or failed publish.
Shared assets belong to exactly one chunk. Key envelopes are excluded.


### Asset references

A replaced stylesheet node keeps `_cssText` absent and gains:

```json
{"_cssRef": "assets/<project_id>/<sha256-hex>"}
```

A replaced data URI (`data:image/…` or `data:font/…`, and
`data:application/font-…` / `data:application/x-font-…`) keeps the attribute
or property and sets its value to:

```
asset:assets/<project_id>/<sha256-hex>#<base64url-representation-json>
```

The fragment encodes the original data-URI header (MIME and parameters),
base64 padding/whitespace or percent-encoding layout. It contains no payload.
Re-inlining preserves the exact URI, including literal `+` and hex case, when
the privacy floor leaves its decoded content unchanged. Redacted payloads use
the same MIME and encoding mode with canonical encoding of the redacted bytes.
The index lists object keys without these representation fragments.

The hash is lowercase SHA-256 over stored bytes. CSS is UTF-8 after redaction
and nested data-URI extraction; data URIs are decoded before redaction and
hashing, even below the extraction threshold. Font/image URLs inside CSS are
extracted before the enclosing stylesheet. Re-inlining resolves that dependency
in the same pass. Missing objects retain visible references.

Source text surrounding CSS data URIs is redacted separately from decoded
payloads, before assembling the result. Generated asset references and retained
URI encodings are not passed through text redaction.

Assets are not session-encrypted. All UTF-8 decoded payloads, including SVG and
mislabeled textual data, pass through `redact_text` before sharing. Binary data
is opaque; this text floor does not perform OCR or remove binary metadata.

## Envelope encryption

Crypto-shredding (spec §17). Each session has one 256-bit data key (DEK).

- On the first chunk for a session, ingest generates a random DEK, wraps it
  with the project's active key-encryption key (KEK) and stores the wrap at
  `replay/{project_id}/{session_id}/key` with a conditional put. A concurrent
  first chunk that loses the race reads the winner's key and uses that DEK.
  Two chunks of one session never end up under different DEKs.
- The wrap is `kid || nonce (12) || AES-256-GCM(KEK, dek)`. `kid` is the
  length-prefixed UTF-8 key id, so a rotation can unwrap a DEK written under
  an older KEK. KEKs are configured like signing keys: `TURMERIC_REPLAY_KEKS`
  is `kid=base64url,…` and `TURMERIC_REPLAY_ACTIVE_KID` names the KEK used to
  wrap new DEKs. Both come from an aether-owned secret, never from the
  ConfigMap.
- A chunk is `nonce (12) || AES-256-GCM(DEK, json)`. The nonce is random per
  chunk. The AAD is the object key, so a ciphertext moved to another key does
  not decrypt.

### Shredding

Deleting the key object is not enough: a late or retried upload would generate
a new DEK and make the new chunk readable. `shred_session(project, session)`:

1. Writes a tombstone at `replay/{project_id}/{session_id}/shredded` with a
   conditional put. The tombstone is the durable deletion marker.
2. Deletes `replay/{project_id}/{session_id}/key`.

Opening a session checks the marker before and after reading or conditionally
creating its wrapped DEK. A racing creation is removed when the marker is found.
Reads also check the marker after fetching ciphertext. The marker must never
expire independently: it must outlive all possible late uploads and retries.
Erasure is idempotent and storage errors fail closed.

An in-flight caller can already hold a DEK; erasure cannot revoke process
memory. Such a caller may finish a ciphertext write, but subsequent opens and
loads refuse it and cannot create a usable key. The ingest integration must
map `turmeric_protocol::replay::SessionKey::Shredded` to `410 session_shredded`
without publishing an index.
Callers must not cache DEKs across requests.

## Response

| Status | When |
| --- | --- |
| `200` | The chunk object is durable **and** the index `PubAck` has been received. A retry of an already-stored chunk is also `200`. |
| `401` / `403` | Token or origin failure, same keys as the batch endpoint. |
| `400` | `bad_gzip`, `malformed_chunk`. |
| `408` | Body read exceeded the timeout. |
| `410` | `session_shredded`. The session was deleted; the SDK drops the chunk. |
| `413` | `body_too_large`, `json_too_deep`. |
| `503` | Object storage or NATS failed before the `PubAck`. The SDK retries with the same `chunk_id`. |

A `2xx` is never returned before the `PubAck`. A failed publish after a
durable write returns `503`; the retry finds the object and the DEK already
there and republishes the same `chunk_id`, which JetStream dedupes.

Each attempt is corrected from its own `sent_at`, which the SDK restamps. The
fingerprint that detects a conflicting retry covers the client's `first_ts` and
`last_ts`, so it stays stable even when the correction moves.

Ingest retains only the chunk's logical fingerprint, decision, ordered charges
and first-admission timestamps, for 48 hours inside the same process-wide byte
budget as batch quota metadata; the accepted chunk, plaintext, parsed events
and assets are not retained. A retry re-sends and re-normalizes its own body
and reuses the retained decision, charge day and timestamps. After that entry
expires or is evicted, the retry is admitted again: the evaluator's retained
request decision and durable accounting-owner metadata still reject a changed
payload, and no accounting reservation is released.

## Telemetry

Each accepted chunk records (spec §23):

| Instrument | Meaning |
| --- | --- |
| `turmeric.replay.bytes_raw` | Decompressed JSON bytes before redaction and dedupe. A retry that stores nothing adds nothing. |
| `turmeric.replay.bytes_stored` | Ciphertext and asset bytes newly written by this request. A retry that stores nothing adds nothing. |
| `turmeric.replay.bytes_deduped` | Bytes of extracted assets that already existed and were not written again. A retry adds nothing. |

Bytes per 1,000 sessions, before and after dedupe, are derived from these
counters. `bytes_raw` is the before number; `bytes_stored` is the after number,
including newly written asset bytes. Dedupe savings are `bytes_deduped` and do
not inflate `bytes_stored`.

Replay index messages written before the accounting field existed count their
ciphertext bytes only; their historical asset attribution is unavailable.

## Read path

The API reads a session without handing the tenant a bucket credential or a
presigned URL. Restoration happens in the API process.

`GET /api/v1/projects/{project}/sessions/{session_id}/replay` requires the
project bearer token. The path project must resolve inside the token's org and
equal a pinned token's project; a missing role or scope is `403` and a tenant
or pin mismatch is `404`. The handler lists the capability's replay source for
that session ordered by `seq`, decrypts each chunk with
`turmeric_objects::replay::load_chunk` and re-inlines every asset that chunk's
`asset_refs` name. An unassigned subject reads `turmeric.replay_index` through
the project reader, projecting only the trailing chunk segment. A subject with
an access-policy assignment reads the definer surface view
`<surface>.replay_index` through the restricted reader; the raw shared index
is never granted. The view joins the live per-session admission state: a
session is eligible only when at least one of its events is inside the
mandatory data view and no event was ever excluded. The admission markers are
written synchronously as events are inserted and survive event TTL, so a
session that becomes mixed is denied at the next query. A session with no
admitted rows is invisible. One visible event does not authorize a mixed
session: its index, gap counts and assets stay closed, the same `404` as an
empty index, without naming the hidden rows. A missing, stale or unready
restricted surface is `503`, never a fallback to the project reader or the
writer. The body is `application/x-ndjson`, one rrweb event per line, written
one chunk at a time.

Authorization is re-resolved at the start of the request and again before each
later page of index rows and before each chunk is decrypted, against the
effective access current at that boundary: the route re-authenticates the
request's own bearer token, re-resolves the project and effective access,
compares the capability's descriptor and rechecks the row through the secured
view. A policy change that excludes the session, a deleted actor or a revoked
token stops the stream after the chunks already delivered; it does not rewrite
them and it does not deliver the next unauthorized chunk. A fresh request uses
the new authority from its first row, and a stopped stream is a closed boundary
rather than a disablement: a later restriction that still admits every event of
the session leaves its replay and referenced assets fully readable. When the
policy hides the session id the replay projection cannot honour the row view and
the route fails closed with `403`. The unwrapped DEK is dropped at the end of
the chunk and is not cached, and no authorization result is cached past the
boundary that read it.

A missing sequence, from `0` through the highest stored `seq`, is listed in
`X-Replay-Gaps` as comma-separated inclusive runs (`1`, `0-1,3-4`). The stream
continues. A header is absent when the stored sequences have no hole. At most
64 runs are listed; `X-Replay-Gaps-Truncated: true` says further runs exist.
Both the query and the header stay bounded regardless of session length.

`404` with an RFC 9457 body means the index is empty, the session key is
missing, or the session is shredded. A storage or decode failure is `500`.
Every asset in a chunk's `asset_refs` is required: a missing object or failed
asset read fails the chunk rather than returning unresolved internal references.
The first chunk is decrypted and its assets loaded before any byte is written,
so a failure is a problem document rather than a truncated stream. A later
chunk that fails ends the body with an error after the bytes already sent;
the client must treat that replay as incomplete.

`GET .../replay/assets/{hash}` returns the object at
`assets/{project}/{hash}` only when some index row of this session lists that
key in `asset_refs` on the same capability source, and only while the session
key still unwraps. A mixed or excluded session therefore cannot serve an asset
whose hash happens to exist, including one also referenced by a permitted
session: the membership check is this session's authorized index. After the
object bytes are read the route re-authenticates the request's token and
re-resolves the project and authority; if they changed during the read the
bytes are discarded with the same closed `404`. Anything else, including a
hash the session never referenced, is `404`. The body is
`application/octet-stream`. This route exists so a caller can fetch one asset
without replaying the session; the event stream does not redirect to it.

`DELETE .../replay` keeps its existing role and `replay:shred` scope. A data
view does not change it: a read restriction is not a shred, and shredding
remains the privileged mutation it already is. It calls
`turmeric_objects::replay::shred_session`: the
tombstone is written first, then the wrapped DEK is deleted. A second delete
is `204`. The route does not delete chunk objects or index rows.

Retained replay quota metadata is local to each ingest process, so the API
cannot drop it in process. After the tombstone and key delete succeed, the
API commits its audit row and then publishes one notice on the core-NATS
subject `turmeric.replay.shred`. The audit commit comes first and the publish
is bounded by a short timeout: a disconnected NATS must not hold the route,
its pooled connection or the audit transaction's row lock. The payload is the
ClickHouse project id and the session id; it carries no fingerprint, chunk
body, plaintext or DEK. Every ingest replica subscribes and evicts that
session's retained replay entries from the shared quota budget, then reports
`turmeric.ingest.quota_retained_bytes`. The replica also counts admissions
currently preparing per session: ids-only coordination state bounded by the
live admissions, not retained metadata. A client that disconnects mid-admission
drops the admission's future, and its registration is released with that drop,
including any flagged eviction, so a cancelled admission leaves no state. A
notice flags the admissions registered at that moment, and each flagged
admission drops the session's
retained entries after inserting its own. That flag is never in the retention
budget, so neither the budget nor LRU order can lose the shred; it disappears
when the last registered admission finishes, and a notice with nothing in
flight leaves no state. Entries for other sessions, and batch or record
entries, stay. A notice that arrives while a chunk of the shredded session is
being admitted still drops that entry, whether the notice's eviction or the
admission's own post-insert drop removes it. An admission that starts after the
notice is not flagged, so its storage check is the one place that sees the
shred: when `open_session` finds the tombstone, the replica drops the session's
entries, including the one that admission just inserted, and the chunk gets
`410 session_shredded`. A chunk refused by its quota decision never reaches
storage; its decision record stays like any refused admission until it expires
or is evicted, and it holds no plaintext or key. A replica that is down keeps its
entries until they expire, which is the same new admission as any other
eviction and does not release the evaluator's reservation. A publish failure
or timeout is logged; the shred itself has already made the session
unreadable, and the route still returns `204` with its audit row committed.

