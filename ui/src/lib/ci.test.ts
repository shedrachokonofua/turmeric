import { describe, expect, test } from "bun:test";
import { readFile } from "node:fs/promises";

const UI_COMMAND =
  "cd ui && bun install --frozen-lockfile && bun run check && bunx tsc --noEmit && bun test src && bun run build";
const RUST_IMAGE =
  "docker.io/library/rust:1.99.0-bookworm@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6";

async function readRepoFile(relative: string): Promise<string> {
  return readFile(new URL(`../../../${relative}`, import.meta.url), "utf8");
}

describe("UI build integration", () => {
  test("the UI test job runs all checks with the optional CI image dependency", async () => {
    const ci = Bun.YAML.parse(await readRepoFile(".gitlab-ci.yml")) as Record<
      string,
      { stage: string; needs: { job: string; optional: boolean }[]; script: string[] }
    >;
    expect(ci.ui.stage).toBe("test");
    expect(ci.ui.needs).toEqual([
      { job: "build:ci:mr", optional: true },
      { job: "build:ci", optional: true },
    ]);
    expect(ci.ui.script).toEqual([UI_COMMAND]);
  });

  test("the merge gate runs the same UI command", async () => {
    const gate = Bun.YAML.parse(await readRepoFile("colony.gate.yaml")) as {
      commands: string[];
      timeout_seconds: number;
    };
    expect(gate.commands.at(-1)).toBe(UI_COMMAND);
    expect(gate.timeout_seconds).toBe(3600);
  });

  test("Docker builds UI and SDK assets before embedding them in the Rust binary", async () => {
    const dockerfile = await readRepoFile("Dockerfile");
    expect(dockerfile).toContain(`FROM ${RUST_IMAGE} AS ui\nWORKDIR /src`);
    expect(dockerfile).toContain(`FROM ${RUST_IMAGE} AS sdk\nWORKDIR /src`);
    expect(dockerfile).toContain("ARG BUN_VERSION=1.3.14");
    expect(dockerfile).toContain(
      "ARG BUN_SHA256_X64=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f",
    );
    expect(dockerfile).toContain(
      "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-${bun_arch}.zip",
    );
    expect(dockerfile).toContain('echo "${bun_sha}  /tmp/bun.zip" | sha256sum -c -');
    expect(dockerfile).not.toContain("bun.sh/install");
    expect(dockerfile).toContain(
      "COPY ui ui\nRUN --mount=type=cache,id=bun-turmeric-ui,target=/root/.bun/install/cache \\\n    cd ui && bun install --frozen-lockfile && bun run build",
    );
    expect(dockerfile).toContain(
      "COPY sdk/browser sdk/browser\nRUN --mount=type=cache,id=bun-turmeric-sdk,target=/root/.bun/install/cache \\\n    cd sdk/browser && bun install --frozen-lockfile && bun run build",
    );
    expect(dockerfile).toContain(
      "FROM cacher AS builder\nCOPY . .\nCOPY --from=ui /src/ui/build /src/ui/build\nCOPY --from=sdk /src/sdk/browser/dist /src/sdk/browser/dist\nRUN --mount=type=cache,id=cargo-reg-turmeric,target=/usr/local/cargo/registry,sharing=locked",
    );
    expect(dockerfile).toContain("cargo build --release --locked --bin turmeric");
  });
});
