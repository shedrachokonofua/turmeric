import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { YAML } from "bun";

const read = (path: string) => readFileSync(new URL(path, import.meta.url), "utf8");
const ci = YAML.parse(read("../../.gitlab-ci.yml")) as Record<string, any>;
const docker = read("../../deploy/ci/Dockerfile").replace(/\\\n/g, " ");
const version = JSON.parse(read("../package.json")).devDependencies["@playwright/test"];

test("e2e uses services and builds embedded artifacts before Rust", () => {
  expect(ci.e2e.extends).toEqual([".cargo-job", ".services"]);
  expect(ci.e2e.stage).toBe("test");
  expect(ci[".cargo-job"].cache.policy).toBe("pull");
  expect(ci.e2e.cache).toBeUndefined();
  const script = ci.e2e.script as string[];
  expect(script[0]).toBe("(cd sdk/browser && bun install --frozen-lockfile && bun run build)");
  expect(script[1]).toBe("(cd ui && bun install --frozen-lockfile && bun run build)");
  expect(script[2]).toBe("cargo build --locked -p turmeric");
  expect(script[3]).toBe("cd e2e && bun install --frozen-lockfile && bun test tests/ci-config.test.ts && bunx playwright test");
});

test("failure artifacts include role and service logs inside the project", () => {
  expect(ci.e2e.artifacts).toEqual({ when: "on_failure", paths: ["e2e/playwright-report", "e2e/test-results", "e2e/logs"] });
  expect(ci.e2e.after_script).toContain("mkdir -p e2e/logs");
  expect(ci.e2e.after_script.join("\n")).toContain("cp /tmp/nats.log /tmp/clickhouse.log e2e/logs/");
  expect(read("../global-setup.ts")).toContain('resolve(dir, "logs", `turmeric-${role}.log`)');
});

test("CI image installs pinned node and matching Chromium after Bun", () => {
  expect(docker).toMatch(/COPY --from=docker.io\/library\/node:24-bookworm-slim@sha256:a5f4366e834695d5f363b920c104953a535d3a9864d1bdf74566a0ebe01daee5\s+\/usr\/local\/bin\/node \/usr\/local\/bin\/node/);
  expect(docker).toContain("ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright");
  const install = `bunx playwright@${version} install --with-deps chromium`;
  expect(docker).toContain(install);
  expect(docker.indexOf(install)).toBeGreaterThan(docker.indexOf("&& bun --version"));
});
