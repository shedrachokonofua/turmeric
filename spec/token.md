# Ingest token (`tmt1`)

An ingest token authenticates an SDK batch to ingest. It is an HMAC-SHA256
token signed with a per-project key. Rust is the reference implementation in
`crates/turmeric-token`; `spec/token-vectors.json` is the shared test corpus.

## Format

    tmt1.<payload>.<sig>

- `payload` is base64url without padding over compact JSON claims.
- `sig` is base64url without padding over `HMAC-SHA256(key, "tmt1." + payload)`.
  The MAC covers the ASCII prefix and the payload exactly as transmitted.

## Claims

| Field | Type | Meaning |
| --- | --- | --- |
| `kid` | string | Names the signing key, looked up in the project's `signing_keys`. |
| `project` | string | Database project's `ch_project_id`, not its UUID or slug selector. Ingest takes the project from the verified token only. |
| `origin` | string | Browser origin the token was minted for, `scheme://host[:port]`. |
| `session_id` | string | Session the token was minted in. |
| `user` | string, optional | Authenticated user, from the configured auth headers. |
| `iat` | integer | Issued-at, unix seconds. |
| `exp` | integer | Expiry, unix seconds. |

Operator minting (`turmeric token mint --project UUID_OR_SLUG`) requires the
Postgres control plane. The UUID or unambiguous slug resolves a database
project; its stored origins and signing keys authorize minting. No static
project or signing-key configuration is accepted by the runtime.

Claims serialize in the order above, with `user` omitted when absent.

### Session binding

`session_id` is covered by the MAC, so a token cannot be altered to name a
different session. Ingest carries it as `token_session_id` on the NATS message.
In M2, every event's `session_id` must equal the token claim; any mismatch rejects
the whole batch with `403 session_mismatch`. The SDK batches one session at a
time and renews for that batch's session before retrying a mismatch or an
expired/not-yet-valid token. Session rotation (30 min idle, 24 h max) requires
renewal before sending, including cookieless sessions. Static bootstraps
without renewal pin the readable token session and mint per page instead.
See [the M2 edge contract](edge.md#renewal-and-session-lifecycle) for renewal,
proactive refresh, and retry requirements.

## Transport

The token travels in the `t` query parameter of the ingest request:
`POST /_turmeric/e?t=<token>`. The request body carries the batch and is never
the token's carrier. A query parameter keeps the token out of the body that
the SDK compresses and sends with `sendBeacon`, which cannot set custom
headers.

Because the token rides in the URL, ingest never logs the request URI or the
raw query string, so the `t` value stays out of access and trace logs. Any
logging of the path must omit the query.

The request `Origin` is checked against `project.allowed_origins` before the
token is parsed. A disallowed origin is `403 origin_not_allowed` even when the
token is missing or malformed, so a probe from an unlisted origin learns
nothing about token validity. The steps below then run on the token.

## Verification order

Each step runs only after the previous one passes:

1. **Parse.** Split on the last `.`. The prefix must be `tmt1`. Both segments
   must be non-empty, and the payload must decode as base64url and parse as
   claims.
2. **Key lookup.** `kid` must name a known key. Unknown kid fails here.
3. **MAC.** Recompute the HMAC over the received `tmt1.<payload>` bytes and
   compare with the signature in constant time. The payload is never
   re-serialized before this check.
4. **Time.** Apply the leeway below to `exp` and `iat`.
5. **Origin.** When an origin is expected, it must equal `origin` exactly.

## Time and leeway

A token is accepted when `now <= exp + 60` and `now >= iat - 60`. The 60 s
leeway absorbs client and server clock drift. Outside the window the token is
`Expired` or `NotYetValid`.

## Keys

A signing key is base64url without padding. `decode_key` rejects keys that
decode to fewer than 32 bytes, and it rejects input that is not valid base64url.

## Errors

| Error | Cause |
| --- | --- |
| `Malformed` | Bad shape, prefix, base64, or claims JSON, or a key shorter than 32 bytes. |
| `UnknownKid` | `kid` names no key. |
| `BadSignature` | MAC does not match the payload. |
| `Expired` | `now > exp + 60`. |
| `NotYetValid` | `now < iat - 60`. |
| `OriginMismatch` | Expected origin differs from `origin`. |

## Test vectors

`spec/token-vectors.json` holds `now`, `keys` (kid to base64url key), and
`cases`. Each case has `name`, `token`, `origin`, and `expect`. `expect` is one
of `ok`, `malformed`, `unknown_kid`, `bad_signature`, `expired`,
`not_yet_valid`, or `origin_mismatch`. An `ok` case also carries the expected
`claims`. The corpus covers every outcome and an `ok` case with `user`. The
Rust test `crates/turmeric-token/tests/vectors.rs` asserts every case.
