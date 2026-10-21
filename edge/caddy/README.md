# Turmeric Caddy Module

The Turmeric Caddy module (`http.handlers.turmeric`) answers every `/_turmeric/*` request itself and passes all other requests to the next handler unchanged. It does not inject the browser SDK yet. Provisioning and validation do not contact the API or ingest service, so an outage does not prevent startup.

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
- `ingest` (required): URL of Turmeric Ingest service (e.g. `http://127.0.0.1:8081`). Must be `http` or `https` with a host.
- `identity_headers` (optional): Headers populated by upstream authentication gateways that identify the user (defaults to `X-Auth-Request-User` and `X-Auth-Request-Email`).
- `release` (optional): Release/version identifier, supporting request placeholders such as `{http.request.uri.path}`. Environment placeholders resolve during provisioning; request placeholders remain for per-request resolution. This value is not yet emitted on events.
- `release_header` (optional): Request header containing the per-request release version. A non-empty value takes precedence over `release`; missing or empty values fall back to `release`. Response headers are not inspected.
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

In the default directive order, authentication runs before `turmeric`, and `encode` wraps downstream output. This slice does not modify HTML. Explicit `route` blocks retain their literal handler order.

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
