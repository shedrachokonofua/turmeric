# Turmeric CI base image: the toolchain every check/test job needs.
#
#   rust:1.99.0-bookworm   — matches rust-toolchain.toml (fmt, clippy, cargo)
#   curl                   — service readiness waits
#   nats-server 2.11       — JetStream for ingest/worker tests
#   clickhouse 26.6.1.1193 — production's ClickHouse version (aether
#                            monitoring_stack), for storage/worker tests
#   postgres 17            — control-plane tests (CNPG's default major); the
#                            server binaries are copied from the digest-pinned
#                            official image (see below)
#   minio RELEASE.2025-09-07T16-13-09Z — S3-compatible object storage for
#                            replay/asset/sourcemap tests, plus mc
#                            RELEASE.2025-08-13T08-35-41Z. Installed from the
#                            GitHub release binaries: the runner cannot pull
#                            quay.io/minio (buildah reports "no stage or image
#                            found" before any blob copy) and docker.io's token
#                            endpoint does not answer from here either.
#   node:24-bookworm-slim  — Playwright test runner runtime
#
#   golang 1.26.10         — Go compiler and tools for edge/caddy
#   xcaddy 0.4.7           — custom Caddy builder for edge/caddy
#   helm 4.3.0             — Helm chart packaging and linting
#
# NATS, ClickHouse, Postgres and MinIO run inside the test job from this
# image, not as GitLab service containers: daimyo's NATS service container
# intermittently never started on these runners ("Connection refused"), so all
# start in before_script with readiness checks that fail the job (see
# .gitlab-ci.yml).
#
# Rebuilt by the `build:ci` job on every pipeline; check/test jobs run on the
# image that change produced (via `needs`, optional when skipped).
#
# This image also runs as the Cicada ci_exec/acceptance sandbox (daimyo runs
# it as uid 10001 with /workspace as the only writable path): every tool must
# stay world-readable/executable and every writable home/cache is redirected
# to /workspace/home by the [ci] env in .cicada/workflow.toml.

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6

RUN rm -f /etc/apt/apt.conf.d/docker-clean \
    && echo 'Binary::apt::APT::Keep-Downloaded-Packages "true";' > /etc/apt/apt.conf.d/keep-cache
RUN --mount=type=cache,id=apt-cache-turmeric-ci,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,id=apt-lib-turmeric-ci,target=/var/lib/apt,sharing=locked \
    apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl

# initdb and postgres refuse to run as root. When GitLab runs the image as
# root, deploy/ci/postgres.sh drops to the postgres user; the Cicada sandbox
# runs as uid 10001 (the `sandbox` identity below) and starts the server
# directly. Postgres looks that effective uid up in passwd and will not
# initdb without the entry; the sandbox cannot write /etc/passwd.
RUN useradd --system --uid 999 --user-group --home-dir /nonexistent --shell /bin/sh postgres \
    && useradd --uid 10001 --user-group --home-dir /workspace/home --no-create-home --shell /bin/sh sandbox \
    && getent passwd 10001

COPY --from=docker.io/library/nats:2.11-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00 \
    /usr/local/bin/nats-server /usr/local/bin/nats-server
COPY --from=docker.io/clickhouse/clickhouse-server:26.6.1.1193@sha256:1d1f6508eba2dccce2cee9913907c5f7766327debc57a6b1991f2c9e3176c163 \
    /usr/bin/clickhouse /usr/local/bin/clickhouse
# Postgres server and client binaries for control-plane tests, from the
# digest-pinned official image. The base image has the C libraries these
# binaries need (libicu72, libssl3, libxml2, libldap, libreadline, libzstd,
# liblz4, ...); libpq is copied because the 17 client tools need their own.
# The whole share tree is copied: 17/postgresql.conf.sample is a symlink to
# ../postgresql.conf.sample, so the versioned directory alone leaves initdb
# with a dangling symlink. JIT is off in the test cluster (.gitlab-ci.yml),
# so the LLVM provider is never loaded. `initdb` creates its data directory
# under the job's /tmp at runtime, never in this image.
COPY --from=docker.io/library/postgres:17-bookworm@sha256:858bb5e98eed02eb8cafbcdc007f9a65d1b613972028944a8ec2133ccaf80d27 \
    /usr/lib/postgresql/17 /usr/lib/postgresql/17
COPY --from=docker.io/library/postgres:17-bookworm@sha256:858bb5e98eed02eb8cafbcdc007f9a65d1b613972028944a8ec2133ccaf80d27 \
    /usr/share/postgresql /usr/share/postgresql
COPY --from=docker.io/library/postgres:17-bookworm@sha256:858bb5e98eed02eb8cafbcdc007f9a65d1b613972028944a8ec2133ccaf80d27 \
    /usr/lib/x86_64-linux-gnu/libpq.so.5* /usr/lib/x86_64-linux-gnu/
# Checksums are the published sha256sums of those two releases.
ARG MINIO_VERSION=RELEASE.2025-09-07T16-13-09Z
ARG MINIO_SHA256=7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f
ARG MC_VERSION=RELEASE.2025-08-13T08-35-41Z
ARG MC_SHA256=01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891
RUN curl -fsSL -o /usr/local/bin/minio \
        "https://github.com/minio/minio/releases/download/${MINIO_VERSION}/minio.linux-amd64.${MINIO_VERSION}" \
    && echo "${MINIO_SHA256}  /usr/local/bin/minio" | sha256sum -c - \
    && curl -fsSL -o /usr/local/bin/mc \
        "https://github.com/minio/mc/releases/download/${MC_VERSION}/mc.linux-amd64.${MC_VERSION}" \
    && echo "${MC_SHA256}  /usr/local/bin/mc" | sha256sum -c - \
    && chmod 755 /usr/local/bin/minio /usr/local/bin/mc
COPY --from=docker.io/library/node:24-bookworm-slim@sha256:a5f4366e834695d5f363b920c104953a535d3a9864d1bdf74566a0ebe01daee5 \
    /usr/local/bin/node /usr/local/bin/node
COPY --from=docker.io/library/golang:1.26.10-bookworm@sha256:fe3da92a5cb2881e4aa75e625cb0b7c50571632fb4cf340cbe53e6ccdcffdd51 \
    /usr/local/go /usr/local/go
COPY --from=docker.io/alpine/helm:4.3.0@sha256:a6cf54599ccb99d90cf0712b30f03fdb3cab062e6b94e0418cc4db7e8a1464b2 \
    /usr/bin/helm /usr/local/bin/helm

ENV PATH=/usr/lib/postgresql/17/bin:/usr/local/go/bin:$PATH \
    GOBIN=/usr/local/bin
RUN --mount=type=cache,id=go-mod-turmeric-ci,target=/go/pkg/mod \
    --mount=type=cache,id=go-build-turmeric-ci,target=/root/.cache/go-build \
    go install github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7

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
    bun --version; \
    nats-server --version; \
    minio --version; \
    mc --version; \
    clickhouse --version; \
    postgres --version; \
    initdb --version; \
    test -f /usr/share/postgresql/17/postgresql.conf.sample; \
    go version; \
    xcaddy version; \
    helm version

ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN --mount=type=cache,id=apt-cache-turmeric-ci,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,id=apt-lib-turmeric-ci,target=/var/lib/apt,sharing=locked \
    --mount=type=cache,id=bun-turmeric-ci,target=/root/.bun/install/cache \
    bunx playwright@1.50.1 install --with-deps chromium

# The toolchain rust-toolchain.toml selects must be provisioned at image build
# time. The base image installs the minimal profile (rustc, cargo, rust-std):
# rustfmt and clippy are missing, so plain `cargo` in a checkout makes rustup
# fetch channel-rust-<v>.toml from static.rust-lang.org. The runners allow
# that fetch; the acceptance sandbox cannot reach static.rust-lang.org, and
# every cargo command hangs there. Keep the components in sync with
# rust-toolchain.toml.
RUN rustup component add --toolchain "$RUST_VERSION" rustfmt clippy

# Smoke-check the selection offline, from a directory carrying the repo's own
# rust-toolchain.toml, with rustup's dist server aimed at a closed port: a
# missing toolchain or component fails the build (connection refused) instead
# of silently downloading, and a channel drift between the file and the base
# image's compiler fails the grep.
COPY rust-toolchain.toml /tmp/toolchain-check/rust-toolchain.toml
RUN cd /tmp/toolchain-check \
    && channel="$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)" \
    && export RUSTUP_DIST_SERVER=http://127.0.0.1:9 RUSTUP_UPDATE_ROOT=http://127.0.0.1:9 \
    && rustc --version | grep -F "rustc $channel (" \
    && cargo fmt --version \
    && cargo clippy --version \
    && rm -rf /tmp/toolchain-check

# daimyo runs this image as uid 10001 with only /workspace writable: tools
# must be readable/executable by any uid.
RUN chmod -R a+rX /usr/local/rustup /usr/local/cargo /usr/local/go /ms-playwright \
    /usr/lib/postgresql /usr/share/postgresql
