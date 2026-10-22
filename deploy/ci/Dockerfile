# Turmeric CI base image: the toolchain every check/test job needs.
#
#   rust:1.99.0-bookworm   — matches rust-toolchain.toml (fmt, clippy, cargo)
#   curl                   — service readiness waits
#   nats-server 2.11       — JetStream for ingest/worker tests
#   clickhouse 26.6.1.1193 — production's ClickHouse version (aether
#                            monitoring_stack), for storage/worker tests
#   minio RELEASE.2025-09-07T16-13-09Z — S3-compatible object storage for
#                            replay/asset/sourcemap tests (plus `mc`).
#                            Pinned by digest only: buildah splits
#                            `COPY --from` on the first colon, so a tag of
#                            `RELEASE…Z@sha256:…` is read as a stage name and
#                            the pull never happens.
#   node:24-bookworm-slim  — Playwright test runner runtime
#
#   golang 1.26.10         — Go compiler and tools for edge/caddy
#   xcaddy 0.4.7           — custom Caddy builder for edge/caddy
#   helm 4.3.0             — Helm chart packaging and linting
#
# NATS, ClickHouse and MinIO run inside the test job from this image, not as
# GitLab service containers: daimyo's NATS service container intermittently
# never started on these runners ("Connection refused"), so all start in
# before_script with readiness checks that fail the job (see .gitlab-ci.yml).
#
# Rebuilt by the `build:ci` job when this directory changes; check/test jobs
# run on the image that change produced (via `needs`, optional when skipped).

FROM docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=docker.io/library/nats:2.11-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00 \
    /usr/local/bin/nats-server /usr/local/bin/nats-server
COPY --from=docker.io/clickhouse/clickhouse-server:26.6.1.1193@sha256:1d1f6508eba2dccce2cee9913907c5f7766327debc57a6b1991f2c9e3176c163 \
    /usr/bin/clickhouse /usr/local/bin/clickhouse
COPY --from=quay.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e \
    /usr/bin/minio /usr/local/bin/minio
COPY --from=docker.io/library/node:24-bookworm-slim@sha256:a5f4366e834695d5f363b920c104953a535d3a9864d1bdf74566a0ebe01daee5 \
    /usr/local/bin/node /usr/local/bin/node
COPY --from=quay.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e \
    /usr/bin/mc /usr/local/bin/mc
COPY --from=docker.io/library/golang:1.26.10-bookworm@sha256:fe3da92a5cb2881e4aa75e625cb0b7c50571632fb4cf340cbe53e6ccdcffdd51 \
    /usr/local/go /usr/local/go
COPY --from=docker.io/alpine/helm:4.3.0@sha256:a6cf54599ccb99d90cf0712b30f03fdb3cab062e6b94e0418cc4db7e8a1464b2 \
    /usr/bin/helm /usr/local/bin/helm

ENV PATH=/usr/local/go/bin:$PATH \
    GOBIN=/usr/local/bin
RUN go install github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7

ARG BUN_VERSION=1.3.14
RUN curl -fsSL https://bun.sh/install | BUN_INSTALL=/usr/local/bun bash -s -- "bun-v${BUN_VERSION}" \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun \
    && ln -sf /usr/local/bun/bin/bunx /usr/local/bin/bunx \
    && bun --version \
    && nats-server --version \
    && minio --version \
    && mc --version \
    && clickhouse --version \
    && go version \
    && xcaddy version \
    && helm version

ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN bunx playwright@1.50.1 install --with-deps chromium
