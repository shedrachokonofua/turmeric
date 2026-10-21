# Turmeric Caddy Module

The Turmeric Caddy module (`http.handlers.turmeric`) integrates Caddy with Turmeric's edge capabilities: injecting the browser SDK, minting authenticated ingest tokens from gateway identity headers, and routing same-origin ingest/config requests.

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
- `release` (optional): Static release/version identifier to stamp on client events.
- `release_header` (optional): Upstream response or request header containing the per-request release version (takes precedence over static `release` when present).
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

This ensures that:
1. Upstream authentication (`forward_auth`) executes first, populating identity headers (`X-Auth-Request-User`, `X-Auth-Request-Email`).
2. `encode` wraps the output produced by `turmeric` so injected HTML is compressed before reaching the client.
3. Requests pass to `turmeric` before downstream application handling (`reverse_proxy`).

## Gateway Auth Requirements

When using an authentication proxy like `forward_auth`, ensure that identity headers are copied into the request so `turmeric` can inspect them:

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

Turmeric ingest tokens travel in the query parameter `t` of ingest requests (`POST /_turmeric/e?t=<token>`). Ingest tokens carry signed HMAC-SHA256 signatures over user session claims.

To ensure tokens never leak into access logs:
- Any logging configuration must redact or omit query parameters on `/_turmeric/*` routes, specifically the `t` parameter.
- Upstream access log formatters should use path-only log variables or apply query string masking to protect token integrity.

## Building with xcaddy

### Versioned Go Module Line

To build Caddy with the Turmeric module from Git:

```bash
xcaddy build v2.11.7 \
    --with gitlab.home.shdr.ch/so/turmeric/edge/caddy@edge/caddy/v0.1.0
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

For air-gapped or reproducible environments where Git access is unavailable during build, download and verify the source tarball checksum, extract it, and build using an absolute path:

```bash
xcaddy build v2.11.7 \
    --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=/absolute/extracted/path
```
