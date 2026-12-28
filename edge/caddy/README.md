# Turmeric Caddy Module

The Turmeric Caddy module (`http.handlers.turmeric`) answers every `/_turmeric/*` request itself and injects the browser SDK bootstrap into eligible pages. Provisioning and validation do not contact the API or ingest service, so an outage does not prevent startup.

## Page Injection

Ordinary `GET` requests are wrapped by an injecting response writer; `/_turmeric/*` routes never are. A page is a candidate only when all of the following hold, and every miss streams the response through untouched:

- request gates: method `GET`, no protocol upgrade (`Upgrade`/`Connection: Upgrade`), no `Cache-Control: no-transform` on the request, an edge config snapshot is available, `sdk` is non-null, the request origin is allowed, and consent is not declined;
- response gates: status `200`–`299` except `206`, response not an upgrade, `Content-Type` media type `text/html`, `Content-Encoding` is identity/empty, `gzip`, or `deflate`, no `Turmeric-Injected` marker, no response `no-transform`.

### Request cloning

Candidate requests are cloned for the upstream hop with `Accept-Encoding` restricted to what the injector can decode end to end (`gzip`, `deflate`, plus `identity` fallback). A `br`/`zstd`-capable browser therefore never negotiates an encoding the edge cannot read; the original request object is never mutated, so the outer `encode` middleware still negotiates the client-facing coding with the browser's original header. A W3C `traceparent` is validated on the incoming request: a valid trace ID is reused with a fresh 8-byte span, otherwise a context is generated (16-byte trace, 8-byte span) and propagated upstream on the clone. Unsupported upstream codings (`br`, `zstd`) pass through byte-identically.

### Buffered decision and streaming

The writer stages response headers privately and holds at most 64 KiB of coded body while it looks for the `<head>` start tag (case-insensitive, `<header>` excluded, quoted attributes honored). The decoded scan window is capped at 256 KiB. Injection happens immediately after the `<head ...>` closing `>`, but only after the writer has seen the next 1 KiB (or the end of the body) without finding the injected `data-turmeric="` attribute; a longer application attribute such as `data-turmeric-name` is not that marker. Pages already injected — by an upstream tier or a replayed response — are never double-injected.

Committed responses get `Content-Length` and `Content-Encoding` removed, a strong `ETag` weakened to `W/"..."`, `Cache-Control: private, no-store`, `Vary: Cookie` (when absent), the `Turmeric-Injected: v1` marker, rewritten CSP headers, and the `turmeric_did` cookie only in full mode when a fresh distinct ID was minted. Compressed bodies are decoded by a pump goroutine that re-decodes the whole stream from byte zero (flate cannot resume mid-stream), skips the already-emitted prefix, and streams the remainder with incremental flushing; a decode failure after commit aborts the response like upstream truncation — bytes already sent cannot be undone.

### Fail-open

Every error or recovered panic before the transformed bytes are committed — unavailable config, token mint failure, CSP refusal, undecodable body, overflow of the scan buffers, or an explicit `Flush` while the decision is still open — replays the original status, headers, and buffered body bytes exactly, then streams the rest unchanged. Header staging means nothing reaches the wire before the decision. Once it is made, every flush reaches the client through outer response writers that only offer `Unwrap`, such as the one behind `header` defaults (`?Name`) or `defer`, so server-sent events are not held behind them.

### Consent and bootstrap

Consent follows the opt-in contract: absent `consent_cookie` is undecided and injects cookieless (fresh UUIDv7 per page, `distinct_id: null`, no identity cookie writes, all consent flags false); `none` or a cookie without `analytics` is declined and the page stays untouched; `analytics` grants full mode, reusing valid `turmeric_sid`/`turmeric_did` UUIDs or minting fresh ones and setting `turmeric_did` (`Path=/; SameSite=Lax; Max-Age=34560000`, `Secure` on TLS). The injected JSON conforms to `sdk-config.schema.json` with fields in the authoritative order (`v`, `token`, `session_id`, `distinct_id`, `user`, `ingest_url: ""`, `renew_url: "/_turmeric/renew"`, `release`, `cookieless`, `consent`, `remote_config` flattened with `version`), escaped as Unicode so `<`, `>`, `&`, U+2028 and U+2029 are safe inside `<script>`. `release` resolves from the per-request configured `release`, then a response header named by `release_header`; `null` when unset. The trace context is mirrored into a `<meta name="traceparent">` before the config script. An `application/json` script is data, not inline executable JavaScript; the async SDK script carries `integrity`, `crossorigin="anonymous"`, `data-turmeric="v1"`, and the CSP nonce when one applies.

### CSP interaction

`edge/caddy/csp.go` evaluates enforced and report-only policies, `script-src-elem` falling back to `script-src` then `default-src`. An applicable nonce is reused on the SDK script. A policy already permitting the same-origin SDK through `self`, the matching host or scheme is left untouched. Otherwise the SRI hash is appended only to a restrictive applicable directive where that is safe; `script-src 'none'` and policies relying on `unsafe-inline` without a nonce or hash are never amended (CSP3 would disable the app's inline code), so injection is skipped instead. Meta CSP is not rewritten; that limitation is documented.

## Same-Origin Routes

Every request whose path starts with `/_turmeric/` is served by the module and never reaches the next handler.

### `POST /_turmeric/renew`

Request body: JSON `{"session_id":"<lowercase UUID>"}`, at most 1 KiB.

- The request origin is `https` when the connection is TLS, otherwise `http`, followed by `://` and the `Host` header. It must equal the `Origin` header and appear in the edge config's `allowed_origins`; otherwise the response is `403 {"error":"origin_not_allowed"}`.
- A `session_id` that does not match the lowercase UUID pattern, or a body that is not valid JSON or exceeds 1 KiB, is `400 {"error":"bad_session_id"}`.
- Consent is read from the `consent_cookie` cookie (default `turmeric_consent`) in opt-in mode. A declined consent is `403 {"error":"consent_declined"}`. Cookieless and full sessions are minted alike.
- Without an edge config snapshot the response is `503 {"error":"unavailable"}`.
- Other methods are `405 {"error":"method_not_allowed"}` with `Allow: POST`.
- Success is `200` JSON `{"token","session_id","exp"}` with `Content-Type: application/json` and `Cache-Control: no-store`. The token is signed with the active edge key, carries the request origin and session, takes `user` from the first non-empty configured identity header, and lasts `token_ttl_secs`.

Renew runs behind whatever `forward_auth` precedes the directive. That gateway check is what gates renewal on gated apps, so keep `forward_auth` in front of `turmeric` on every app whose sessions must be authenticated.

### `/_turmeric/*` ingest proxy

Every other `/_turmeric/*` path (for example `POST /_turmeric/e` and `GET /_turmeric/s/<hash>.js`) is proxied to the `ingest` URL with the path and raw query preserved. The proxy removes `Cookie`, `Authorization` and the configured identity headers before forwarding. An upstream failure returns `502 {"error":"unavailable"}`, which the SDK retries. The query string is never logged by the module. Panics in these routes are recovered into a `502`, so they cannot crash Caddy.

## Caddyfile Directive

Syntax:

```caddyfile
turmeric {
    api <api_url>
    credential <edge_credential>
    project <project_uuid>
    ingest <ingest_url>
    identity_headers <headers...>
    release <release_string>
    release_header <header_name>
    consent_cookie <cookie_name>
    timeout <duration>
}
```

### Directive Configuration Options

- `api` (required): URL of Turmeric API (e.g. `http://127.0.0.1:8082`). Must be `http` or `https` with a host.
- `credential` (required): Edge credential token used to authenticate with Turmeric API.
- `project` (required): Control-plane `projects.id` UUID printed by `turmeric bootstrap project create`, sent as `X-Turmeric-Project` on every configuration fetch, including the static path. JSON uses `"project"` too. Missing options fail Caddyfile adaptation; non-UUID values fail provisioning/validation. This is not the ClickHouse project ID returned in config and tokens.
- `ingest` (required): URL of Turmeric Ingest service (e.g. `http://127.0.0.1:8081`). Must be `http` or `https` with a host.
- `identity_headers` (optional): Headers populated by upstream authentication gateways that identify the user (defaults to `X-Auth-Request-User` and `X-Auth-Request-Email`).
- `release` (optional): Release/version identifier, supporting request placeholders such as `{http.request.uri.path}`. Environment placeholders resolve during provisioning; request placeholders remain for per-request resolution. Emitted as `release` in injected bootstrap JSON (`null` when unset).
- `release_header` (optional): Header containing the per-request release version. The upstream response header supplies the release when the resolved configured `release` is empty.
- `consent_cookie` (optional): Name of the consent cookie (defaults to `turmeric_consent`).
- `timeout` (optional): Timeout for edge operations (defaults to `2s`).

Environment placeholders (e.g. `{env.TURMERIC_API}`) in configuration values are resolved during handler provisioning.

## Directive Ordering

The `turmeric` directive is automatically ordered via `httpcaddyfile.RegisterDirectiveOrder("turmeric", httpcaddyfile.After, "encode")`.

This places `turmeric` after:
- `forward_auth`
- `request_header`
- `encode`

and before:
- `handle`
- `route`
- `reverse_proxy`

In the default directive order, authentication runs before `turmeric`, and `encode` wraps downstream output: `turmeric` decodes supported upstream response encodings and its output is compressed by `encode` after injection, because the injector strips `Content-Encoding` on committed responses and `encode` skips responses that already carry one. Explicit `route` blocks retain their literal handler order.

## Gateway Auth Requirements

Identity headers are trustworthy only when supplied by a trusted authentication gateway. The gateway must strip client-supplied identity headers and overwrite them with authenticated values; copying headers alone is not a spoofing defense. Restrict direct access that could bypass the gateway. When using `forward_auth`, copy authenticated identity headers into the request:

```caddyfile
http://example.com {
    forward_auth 127.0.0.1:4181 {
        uri /__auth
        copy_headers X-Auth-Request-User X-Auth-Request-Email
    }
    turmeric {
        api http://127.0.0.1:8082
        credential edge-credential-secret
        project 8c7c1e2a-5b3d-4f6e-9a0b-1c2d3e4f5a6b
        ingest http://127.0.0.1:8081
        identity_headers X-Auth-Request-User X-Auth-Request-Email
    }
    reverse_proxy 127.0.0.1:4180
}
```

## Access Log Redaction (`query-t`)

For deployments using Turmeric ingest tokens, tokens travel in the query parameter `t` of ingest requests (`POST /_turmeric/e?t=<token>`). Ingest tokens carry signed HMAC-SHA256 signatures over user session claims. The module proxies these requests to ingest with the query preserved, and never logs the query itself.

To ensure tokens never leak into access logs:
- Any logging configuration must redact or omit query parameters on `/_turmeric/*` routes, specifically the `t` parameter.
- Upstream access log formatters should use path-only log variables or apply query string masking to protect token integrity.

## Building with xcaddy

### Versioned Go Module Line

To build Caddy with the Turmeric module from Git:

```bash
xcaddy build v2.11.7 \
    --with gitlab.home.shdr.ch/so/turmeric/edge/caddy@edge/caddy/vX.Y.Z
```

### Go Private Repository Authentication

Because `gitlab.home.shdr.ch` is a private host, configure Go environment variables to prevent public proxy lookups:

```bash
export GOPRIVATE=gitlab.home.shdr.ch
export GONOSUMDB=gitlab.home.shdr.ch
```

Configure Git to authenticate with your GitLab personal access token:

```bash
git config --global url."https://oauth2:${GITLAB_TOKEN}@gitlab.home.shdr.ch/".insteadOf "https://gitlab.home.shdr.ch/"
```

### Pinned Source Tarball Alternative

For air-gapped or reproducible environments where Git access is unavailable during build, obtain a source tarball pinned to the intended commit and its expected SHA-256 digest through a trusted channel. Verify the digest before extraction (for example, `echo "$EXPECTED_SHA256  turmeric.tar.gz" | sha256sum --check`); do not trust a checksum downloaded from an untrusted source alongside the archive. Extract only after verification. Point xcaddy at the extracted repository's `edge/caddy` directory, not the archive root:

```bash
xcaddy build v2.11.7 \
    --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=/absolute/extracted/turmeric/edge/caddy
```
