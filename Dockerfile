# Turmeric image (spec §4, §19): one binary serving every role.
#
#   docker build -t turmeric:latest .
#
# Layout:
#   ui      — installs the frozen Bun dependencies and builds UI assets.
#   sdk     — installs the frozen Bun dependencies and builds the browser SDK.
#   planner — `cargo chef prepare` emits the dependency recipe.
#   cacher  — `cargo chef cook --release` compiles third-party deps once;
#             this layer is reused until the manifests change.
#   builder — embeds UI and SDK assets and compiles the workspace binary in release.
#   runtime — `gcr.io/distroless/cc-debian12:nonroot`: no shell, no package
#             manager, no toolchain; the binary plus the CA certificates
#             distroless ships, running as `nonroot` (uid 65532).
#
# The stages copy the whole context (trimmed by .dockerignore) rather than
# per-directory paths for Rust, while UI and SDK assets come from dedicated stages.

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS ui
WORKDIR /src
ARG BUN_VERSION=1.3.14
RUN curl -fsSL https://bun.sh/install | BUN_INSTALL=/usr/local/bun bash -s -- "bun-v${BUN_VERSION}" \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun \
    && ln -sf /usr/local/bun/bin/bunx /usr/local/bin/bunx \
    && bun --version
COPY ui ui
RUN cd ui && bun install --frozen-lockfile && bun run build

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS sdk
WORKDIR /src
ARG BUN_VERSION=1.3.14
RUN curl -fsSL https://bun.sh/install | BUN_INSTALL=/usr/local/bun bash -s -- "bun-v${BUN_VERSION}" \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun \
    && ln -sf /usr/local/bun/bin/bunx /usr/local/bin/bunx \
    && bun --version
COPY sdk/browser sdk/browser
RUN cd sdk/browser && bun install --frozen-lockfile && bun run build

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS chef
WORKDIR /src
RUN cargo install --locked --version 0.1.71 cargo-chef

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path /tmp/recipe.json

FROM chef AS cacher
ENV CARGO_TERM_COLOR=never
COPY --from=planner /tmp/recipe.json /tmp/recipe.json
RUN cargo chef cook --release --recipe-path /tmp/recipe.json

FROM cacher AS builder
COPY . .
COPY --from=ui /src/ui/build /src/ui/build
COPY --from=sdk /src/sdk/browser/dist /src/sdk/browser/dist
RUN cargo build --release --locked --bin turmeric \
    && strip target/release/turmeric \
    && ls -la target/release/turmeric

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime
COPY --from=builder /src/target/release/turmeric /turmeric
USER nonroot
ENTRYPOINT ["/turmeric"]
