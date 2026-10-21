# Turmeric CI base image: the toolchain every check/test job needs.
#
#   rust:1.99.0-bookworm   — matches rust-toolchain.toml (fmt, clippy, cargo)
#   curl                   — service readiness waits
#   nats-server 2.11       — JetStream for ingest/worker tests
#   clickhouse 26.6.1.1193 — production's ClickHouse version (aether
#                            monitoring_stack), for storage/worker tests
#   bun 1.3.14             — browser SDK and UI install/test/build
#   node:24-bookworm-slim  — Playwright test runner runtime
#   playwright chromium    — Chromium browser and system dependencies for e2e
#
# NATS and ClickHouse run inside the test job from this image, not as GitLab
# service containers: daimyo's NATS service container intermittently never
# started on these runners ("Connection refused"), so both start in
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
COPY --from=docker.io/library/node:24-bookworm-slim@sha256:a5f4366e834695d5f363b920c104953a535d3a9864d1bdf74566a0ebe01daee5 \
    /usr/local/bin/node /usr/local/bin/node

ARG BUN_VERSION=1.3.14
RUN curl -fsSL https://bun.sh/install | BUN_INSTALL=/usr/local/bun bash -s -- "bun-v${BUN_VERSION}" \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun \
    && ln -sf /usr/local/bun/bin/bunx /usr/local/bin/bunx \
    && bun --version \
    && nats-server --version \
    && clickhouse --version

ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN bunx playwright@1.50.1 install --with-deps chromium
