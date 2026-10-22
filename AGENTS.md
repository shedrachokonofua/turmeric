# turmeric: notes for agents

`docs/spec.md`, `docs/decisions.md` and the contracts in `spec/` are
authoritative.

## Building and testing

Your own container has no Rust, Go or Caddy toolchain. Run builds and tests
with Cicada's `ci_exec` tool: it runs your last pushed commit in this
repository's CI image (`deploy/ci`: Rust 1.99.0, Go, xcaddy, Helm, bun, node,
Playwright Chromium, nats-server, clickhouse), and the sandbox persists for
the session. Push first.

- Gate: the commands in `colony.gate.yaml` (cargo fmt/clippy/test, the SDK
  and UI bun checks).
- Go module: `cd edge/caddy && test -z "$(gofmt -l .)" && go vet ./... && go test ./...`.
- Services: start NATS, ClickHouse and MinIO inside the sandbox the way the
  `.services` template in `.gitlab-ci.yml` does, then export
  `TURMERIC_NATS_URL`, `TURMERIC_CLICKHOUSE_URL`,
  `TURMERIC_S3_ENDPOINT`, `TURMERIC_S3_BUCKET`, `TURMERIC_S3_REGION`,
  `TURMERIC_S3_ACCESS_KEY_ID`, `TURMERIC_S3_SECRET_ACCESS_KEY` and
  `TURMERIC_REQUIRE_SERVICES=1` for service tests and the e2e.
- Caddy for the e2e: the xcaddy line in the `e2e` job of `.gitlab-ci.yml`,
  then `TURMERIC_CADDY_BIN=<path>`.
- Long runs: pass a larger `timeout` to `ci_exec` (up to 4 h).

The GitLab pipeline is the merge gate.
