# Edge configuration and SDK bootstrap (M2)

This is the shared Rust ingest, Go edge, and TypeScript SDK contract. `edge-config.schema.json` and `sdk-config.schema.json` are strict producer schemas (JSON Schema draft 2020-12): every object rejects additional properties. Consumers tolerate additive fields, but reject unsupported `v` and missing or invalid required fields. Schema validation does not replace the semantic and cryptographic checks here.

## Edge configuration

The edge fetches `GET /api/v1/edge/config` from the turmeric API with `Authorization: Bearer <credential>` using its project-scoped edge credential. Never expose this credential or the signing key to the browser. A successful response is `200 application/json`, with `Cache-Control: no-store`. Missing or incorrect credentials return `401 application/problem+json` using RFC 9457. Producers emit fields in this order:

The edge also sends `X-Turmeric-Project: <project UUID>` to select the project; the header is additive, and the response keeps exactly the nine keys below with `project` still the ClickHouse `project_id`. A missing or malformed project, an unknown project, a credential that belongs to another project, and a revoked credential are all `401`. Every request reads the credential hash, active signing key, origins and settings from Postgres, so rotation and revocation take effect on the next request without restarting the edge.

Configure the Caddy edge's required `project <project UUID>` subdirective (JSON: `"project"`) alongside `credential`. This is the control-plane `projects.id`, not `ch_project_id` (which remains the project in config and tokens). A directive without `project` fails Caddyfile adaptation; provisioning and validation reject a non-UUID selector. Environment placeholders such as `{env.TURMERIC_PROJECT}` resolve at provisioning. Every fetch sends the selector; there is no headerless fallback. A `401` uses the same stale-cache and negative-cache rules as any other fetch failure.

1. `v`: integer `1`.
2. `project`: nonempty project ID.
3. `signing_key`: `{kid, key}` in that order. `key` is canonical, unpadded base64url decoding to at least 32 bytes. Return only the active key, never the key ring.
4. `allowed_origins`: array of exact browser origins (`scheme://host[:port]`, no path).
5. `token_ttl_secs`: positive integer seconds.
6. `consent`: `{mode: "opt_in"}`.
7. `sdk`: `{path, integrity}` or `null`. Path is `/_turmeric/s/<16 lowercase hex>.js`; integrity is `sha384-` followed by standard padded base64 of the 48-byte SHA-384 digest. There is no external `sdk_url`.
8. `remote_config`: signed `tmc1` string described below.
9. `max_age_secs`: nonnegative integer freshness lifetime.

Freshness starts when a valid response is received. Refetch stale configuration with single-flight coordination (one request per project, concurrent callers share it). On refresh failure, cached configuration may serve for at most 600 seconds beyond its freshness deadline; thereafter return application pages unmodified. A cold failure negatively caches absence for 5 seconds to avoid request storms. Invalid responses are failures, not replacements for good cached configuration. Key/config rotation becomes visible within `max_age_secs` while the API is reachable, without restarting or reloading the edge; a rotation that lands during a refresh outage becomes visible on the next successful fetch, within the 600-second stale bound. `sdk: null` means a binary built without the SDK and disables injection.

## Immutable SDK asset

Ingest serves `GET` and `HEAD` on the SDK path with `Content-Type: text/javascript; charset=utf-8`, `Cache-Control: public, max-age=31536000, immutable`, `X-Content-Type-Options: nosniff`, and `Access-Control-Allow-Origin: *`. HEAD has GET's headers and no body. The asset is a built IIFE embedded in the turmeric binary, not in Caddy. The filename is the first 16 lowercase hex characters of SHA-256 over the exact served bytes; SRI is SHA-384 over those same bytes. Serve through the same-origin proxy or the public ingest asset path; do not configure an arbitrary external SDK URL.

## Signed remote configuration (`tmc1`)

Format: `tmc1.<payload>.<sig>`. Payload is unpadded base64url of compact UTF-8 JSON. Producers serialize claims in order `kid`, `project`, `version`, `iat`, `config`:

- `kid` and `project` are nonempty strings.
- `version` is an unsigned 32-bit integer (0 through 4294967295).
- `iat` is integer Unix seconds.
- `config` keys are sorted lexicographically: `autocapture` (boolean), `canvas` (boolean), `console` (boolean), `errors` (boolean), `flush_interval_ms` (integer >= 100), `frustration` (boolean), `mask_all_text` (boolean), `navigation` (boolean), `network` (boolean), `network_bodies` (boolean), `profiling` (boolean), `replay` (boolean), `sample_rate` (finite number from 0 through 1 inclusive), `vitals` (boolean).

Defaults are unsampled capture: `autocapture`, `console`, `errors`, `frustration`, `navigation`, `network`, `network_bodies`, `replay` and `vitals` are on; `sample_rate` is `1`; `canvas`, `mask_all_text` and `profiling` are off; `flush_interval_ms` is `3000`. `network_bodies` covers same-origin bodies only (§5, §21.2). `canvas` is a replay sub-switch and is effective only when replay is.

Signature is unpadded base64url of HMAC-SHA256(key, received `tmc1.<payload>` bytes). Verification proceeds in order: split at the last dot, require the `tmc1` prefix and nonempty canonical base64url segments, decode and validate claims; look up `kid` and decode its key; compare MAC in constant time; then require the expected project. Never reserialize the payload for MAC verification. Errors are respectively `malformed`, `unknown_kid`, `bad_signature`, `project_mismatch`. The key lookup supplies decoded key bytes. Producers enforce the config types and bounds above; the Rust cryptographic reference represents `config` as `serde_json::Value`, so callers validate its policy separately.

Sampling is deterministic: FNV-1a 32-bit over UTF-8 session ID bytes, unsigned arithmetic modulo 2^32, initial value 2166136261 and multiplier 16777619. Include the session iff `hash / 4294967296 < sample_rate` (0 excludes all, 1 includes all).

## HTML injection and CSP

At the start of `<head>`, inject in order a `meta` named `traceparent`, an `application/json` script with `id="turmeric-config"` and `data-turmeric="v1"`, then an async external SDK script with the configured path, `integrity`, `crossorigin="anonymous"`, and `data-turmeric="v1"`. The JSON conforms to `sdk-config.schema.json`; escape `<`, `>`, and `&` as Unicode escapes and escape U+2028/U+2029, rather than HTML entity-encoding JSON. The meta content has the form `00-<32 lowercase hex trace ID>-<16 lowercase hex span ID>-01`. Set response header `Turmeric-Injected: v1` only when injection occurs. When profiling is effective (`profiling` switch on and the analytics category granted), an injected document also carries `Document-Policy: js-profiling`; otherwise the edge adds no such header.

Respect the application's CSP. Apply the applicable request nonce to injected scripts when available. Do not add `unsafe-inline`, weaken directives, or otherwise relax application CSP; if injection cannot comply, leave the page unmodified. Honor existing source, nonce and hash allowances and CSP `unsafe-inline` semantics (including its interaction with nonces/hashes). The bootstrap is data, not inline executable JavaScript.

## Browser bootstrap

SDK JSON emits fields in order `v`, `token`, `session_id`, `distinct_id`, `user`, `ingest_url`, `renew_url`, `release`, `cookieless`, `consent`, `remote_config`:

- `v` is `1`; `token` is a `tmt1` token bound to `session_id`, a lowercase UUID.
- `distinct_id` is a UUID or null; `user` is a string or null, selected from the first nonempty configured identity header, in configured order.
- `ingest_url` is an ingest endpoint; empty means the same-origin default `/_turmeric/e`. `renew_url` is the string `/_turmeric/renew` for injected bootstrap JSON; it is never null.
- `release` is a string or null; `cookieless` is boolean.
- `consent` contains booleans `analytics`, `replay`, `network` in that order.
- `remote_config` is the verified config object plus `version`, flattened as `{autocapture, canvas, console, errors, flush_interval_ms, frustration, mask_all_text, navigation, network, network_bodies, profiling, replay, sample_rate, vitals, version}` in that order, not `{config, version}`. Config values have the types and bounds defined above; no signing key is browser-visible.

In opt-in mode, parse only the `turmeric_consent` cookie as a comma-separated list of `analytics`, `replay`, and `network`. Absence is undecided: inject cookieless with all three flags false. `none`, or a present cookie without `analytics`, is declined: do not inject; renewal returns `403 consent_declined`. There is no opt-out extension or no-cookie full mode, even in dev/e2e.

A capture feature is enabled iff its remote-config switch is on and its consent category is granted: `replay` needs the replay category; `network` (capture) needs the network category; `network_bodies` needs the network category as well; `console`, `errors`, `vitals`, `profiling` and `frustration` need the analytics category; `canvas` needs replay and the replay category. `autocapture` and `navigation` are baseline injection features, not separate consent categories. The SDK computes one `features` object from `remote_config` and `consent`; feature modules read only that object, never the raw switches. Cookieless (undecided) mode grants no categories, so it enables none of the consent-gated features, replay and network in particular.

In full mode use a valid existing `turmeric_sid` UUID for the token session; otherwise mint UUIDv7. The SDK sets/touches `turmeric_sid` on session touch with `Path=/; SameSite=Lax; Max-Age=1800`. When absent the edge sets UUIDv7 `turmeric_did`, with `Path=/; SameSite=Lax; Max-Age=34560000`; it supplies `distinct_id`. Cookies use `Secure` on HTTPS. Cookieless mode reads and writes no identity/session cookies, creates a fresh UUIDv7 per page and uses `distinct_id: null`. Identity, session, and outbox remain memory-only: no localStorage, sessionStorage, IndexedDB, or other persistent storage.

## Renewal and session lifecycle

`POST /_turmeric/renew` accepts JSON `{"session_id":"<lowercase UUID>"}`. Session IDs match `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`. Browser requests use same-origin credentials. Gateway cookie authentication / `forward_auth` runs before turmeric; derive `user` from its trusted identity headers, never the JSON body. Any well-formed session is accepted, including cookieless sessions; no existing session cookie is required.

Require `Origin` equal to the request's origin and present in `allowed_origins`; missing or disallowed Origin returns `403 origin_not_allowed`. Invalid session returns `400 bad_session_id`; declined consent returns `403 consent_declined`; unavailable configuration returns `503 unavailable`. Success is `200` JSON `{"token":"tmt1...","session_id":"...","exp":1792458000}` with `Cache-Control: no-store`. Mint using the current active key, authenticated user, request origin, and requested session.

Ingest requests use credentials `same-origin` for same-origin URLs and `omit` cross-origin. Same-origin batch posts include gateway cookies so gated `/_turmeric/e` works. Cross-origin snippet posts omit credentials; ingest keeps its ACAO-without-credentials behavior. The edge ingest proxy strips cookies and Authorization before forwarding; the ingest token, not application credentials, authenticates ingest.

Every event session must equal the token session; reject the whole batch with `403 {"error":"session_mismatch"}` if any event differs. SDK batches contain one session only. On `403 session_mismatch` or `401 expired` / `401 not_yet_valid`, renew for that batch's session and retry with the returned token (never change queued event sessions). Proactively renew at `iat + 0.8 * (exp - iat)`. Renewal requests use `redirect: "manual"` so login redirects stay visible and are never followed. Replay delivery treats redirects, HTML responses, and non-token renewal responses as a blocked destination without changing core batch drop or retry behavior.

Sessions rotate after 30 minutes idle or 24 hours maximum age, including cookieless mode without exception. Mint UUIDv7 and renew for the new session before sending its events. A static snippet using the SDK API without `renewUrl` pins its session to the readable token claim, never rotates, and must mint a token per page; it cannot invent a session the token does not authorize. This SDK API mode is separate from injected bootstrap JSON, which always requires `renew_url: "/_turmeric/renew"`.

## Examples

`examples/edge-config.json` uses project `dev` and `k1` from `token-vectors.json` (bytes 0 through 31). Its signed remote configuration and the `tmt1` token in `examples/sdk-config.json` are reproducible fixtures, not production credentials. The asset metadata demonstrates hashing an illustrative IIFE, not a promise that the repository's current SDK build has those bytes.

## Classic SDK asset catalog

The SDK build selects the injected entry in `dist/classic/manifest.json`.
Ingest advertises its `/_turmeric/s/<16 lowercase SHA-256 hex>.js` path and
SHA-384 SRI from final bytes. The same route serves current lazy leaves with
GET/HEAD, JavaScript MIME, wildcard CORS and one-year immutable caching;
unknown names (including legacy aliases) are 404. Only current manifest
outputs are embedded. Rebuild the SDK before compiling ingest.
The edge must proxy the whole `/_turmeric/s/` namespace, not just the entry.
The loader propagates the entry element's `.nonce` property (nonce attributes
can be hidden by browsers); it never relaxes CSP. Nested documents and a
cross-origin `<base>` do not change asset resolution. Extension instructions
are in the SDK classic asset section of `docs/spec.md`.
Real-service browser coverage requests those manifest URLs, verifies core and
vital delivery, optional-load policy, failed-leaf isolation, nonce CSP,
immutable GET/HEAD and unknown 404. The image-provided Chromium is used.

