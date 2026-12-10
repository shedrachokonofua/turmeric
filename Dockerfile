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
ARG TARGETARCH
ARG BUN_VERSION=1.3.14
ARG BUN_SHA256_X64=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f
ARG BUN_SHA256_ARM64=a27ffb63a8310375836e0d6f668ae17fa8d8d18b88c37c821c65331973a19a3b
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
        amd64) bun_arch=x64; bun_sha="${BUN_SHA256_X64}" ;; \
        arm64) bun_arch=aarch64; bun_sha="${BUN_SHA256_ARM64}" ;; \
        *) echo "unsupported architecture ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/bun.zip "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-${bun_arch}.zip"; \
    echo "${bun_sha}  /tmp/bun.zip" | sha256sum -c -; \
    unzip -q /tmp/bun.zip -d /tmp/bun; \
    install -m 755 "/tmp/bun/bun-linux-${bun_arch}/bun" /usr/local/bin/bun; \
    ln -sf /usr/local/bin/bun /usr/local/bin/bunx; \
    rm -rf /tmp/bun /tmp/bun.zip; \
    bun --version
COPY ui ui
RUN --mount=type=cache,id=bun-turmeric-ui,target=/root/.bun/install/cache \
    cd ui && bun install --frozen-lockfile && bun run build

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS sdk
WORKDIR /src
ARG TARGETARCH
ARG BUN_VERSION=1.3.14
ARG BUN_SHA256_X64=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f
ARG BUN_SHA256_ARM64=a27ffb63a8310375836e0d6f668ae17fa8d8d18b88c37c821c65331973a19a3b
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
        amd64) bun_arch=x64; bun_sha="${BUN_SHA256_X64}" ;; \
        arm64) bun_arch=aarch64; bun_sha="${BUN_SHA256_ARM64}" ;; \
        *) echo "unsupported architecture ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/bun.zip "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-${bun_arch}.zip"; \
    echo "${bun_sha}  /tmp/bun.zip" | sha256sum -c -; \
    unzip -q /tmp/bun.zip -d /tmp/bun; \
    install -m 755 "/tmp/bun/bun-linux-${bun_arch}/bun" /usr/local/bin/bun; \
    ln -sf /usr/local/bin/bun /usr/local/bin/bunx; \
    rm -rf /tmp/bun /tmp/bun.zip; \
    bun --version
COPY sdk/browser sdk/browser
RUN --mount=type=cache,id=bun-turmeric-sdk,target=/root/.bun/install/cache \
    cd sdk/browser && bun install --frozen-lockfile && bun run build

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS chef
WORKDIR /src
RUN --mount=type=cache,id=cargo-reg-turmeric,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git-turmeric,target=/usr/local/cargo/git,sharing=locked \
    cargo install --locked --version 0.1.71 cargo-chef

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path /tmp/recipe.json

FROM chef AS cacher
ENV CARGO_TERM_COLOR=never
COPY --from=planner /tmp/recipe.json /tmp/recipe.json
RUN --mount=type=cache,id=cargo-reg-turmeric,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git-turmeric,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cargo-target-turmeric,target=/src/target,sharing=locked \
    cargo chef cook --release --recipe-path /tmp/recipe.json

FROM cacher AS builder
COPY . .
COPY --from=ui /src/ui/build /src/ui/build
COPY --from=sdk /src/sdk/browser/dist /src/sdk/browser/dist
RUN --mount=type=cache,id=cargo-reg-turmeric,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git-turmeric,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cargo-target-turmeric,target=/src/target,sharing=locked \
    cargo build --release --locked --bin turmeric \
    && strip target/release/turmeric \
    && mkdir -p /out && cp target/release/turmeric /out/turmeric \
    && ls -la /out/turmeric

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime
COPY --from=builder /out/turmeric /turmeric
USER nonroot
ENTRYPOINT ["/turmeric"]
