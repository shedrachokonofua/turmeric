# Turmeric Caddy Module

The Turmeric Caddy module (`http.handlers.turmeric`) is currently a pass-through middleware slice. It parses, provisions, and validates configuration and provides per-request release resolution. It does not inject the browser SDK, mint tokens in the request path, or proxy ingest/config requests. Requests and downstream responses pass through unchanged, including `/_turmeric/*` paths. Provisioning and validation do not contact the API or ingest service, so an outage does not prevent startup.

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

For deployments using Turmeric ingest tokens, tokens travel in the query parameter `t` of ingest requests (`POST /_turmeric/e?t=<token>`). Ingest tokens carry signed HMAC-SHA256 signatures over user session claims. This middleware slice does not create or route these requests.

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
