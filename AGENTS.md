# turmeric: notes for agents

`docs/spec.md`, `docs/decisions.md` and the contracts in `spec/` are
authoritative.

Recurring CI and test failures, and the remedies that have actually fixed
them, are in [`docs/field-guide.md`](docs/field-guide.md).

## Building and testing

Your own container has no Rust, Go or Caddy toolchain. Run builds and tests
with Cicada's `ci_exec` tool: it runs your last pushed commit in the image
this repository's own pipeline built for that commit (`deploy/ci`, published
as `registry.gitlab.home.shdr.ch/so/turmeric/ci:<commit sha>`; Rust 1.99.0,
Go, xcaddy, Helm, bun, node, Playwright Chromium, Postgres 17, nats-server,
clickhouse), and the sandbox persists for the session. Push first.

- Gate: the commands in `colony.gate.yaml` (cargo fmt/clippy/test, the SDK
  and UI bun checks).
- Go module: `cd edge/caddy && test -z "$(gofmt -l .)" && go vet ./... && go test ./...`.
- Services: start Postgres, NATS, ClickHouse and MinIO inside the sandbox the
  way the `.services` template in `.gitlab-ci.yml` does (Postgres:
  `rm -rf /tmp/pg && deploy/ci/postgres.sh initdb -D /tmp/pg -U turmeric
  --auth=trust`, then `deploy/ci/postgres.sh postgres -D /tmp/pg -h 127.0.0.1
  -p 5432 -k /tmp -c jit=off`, then `createdb -h 127.0.0.1 -p 5432 -U turmeric
  turmeric`), then export `TURMERIC_DATABASE_URL`,
  `TURMERIC_NATS_URL`, `TURMERIC_CLICKHOUSE_URL`,
  `TURMERIC_S3_ENDPOINT`, `TURMERIC_S3_BUCKET`, `TURMERIC_S3_REGION`,
  `TURMERIC_S3_ACCESS_KEY_ID`, `TURMERIC_S3_SECRET_ACCESS_KEY` and
  `TURMERIC_REQUIRE_SERVICES=1` for service tests and the e2e.
  The `.services` template (shared by `e2e` and `runtime-budget`) is unchanged
  and these steps stay correct. CI's `rust-test` does not use it: `bun
  ci/rust-test.ts` builds once and starts its own stacks on other ports (see
  the header of that file). `RUST_TEST_STACKS=1` runs the whole workspace on
  one stack of its own (no hand-started services needed), and
  `RUST_TEST_ONLY=<substring of a unit id>` runs a subset. Test-only
  ClickHouse probes read `TURMERIC_CLICKHOUSE_NATIVE_PORT` (default 9000)
  when ClickHouse's native port is not the default.
- Caddy for the e2e: the xcaddy line in the `e2e` job of `.gitlab-ci.yml`,
  then `TURMERIC_CADDY_BIN=<path>`.
- Long runs: pass a larger `timeout` to `ci_exec` (up to 4 h).

- Toolchain invariant: the CI image provisions exactly what
  `rust-toolchain.toml` selects (channel 1.99.0, rustfmt, clippy) at image
  build time and smoke-checks the selection with rustup's dist server pointed
  at a closed port. The sandbox cannot reach static.rust-lang.org, so plain
  `cargo` from a checkout must resolve offline. Change the pin or the
  components only together in `rust-toolchain.toml` and `deploy/ci/Dockerfile`.
  The image runs as uid 10001 with only `/workspace` writable; the `[ci] env`
  in `.cicada/workflow.toml` redirects HOME/CARGO_HOME/GOPATH/GOBIN/GOFLAGS
  under `/workspace/home`. Verify the selection offline in any sandbox, from
  the checkout root:
  `env RUSTUP_DIST_SERVER=http://127.0.0.1:9 RUSTUP_UPDATE_ROOT=http://127.0.0.1:9 sh -c 'rustc --version && cargo fmt --version && cargo clippy --version'`

The GitLab pipeline is the merge gate.
