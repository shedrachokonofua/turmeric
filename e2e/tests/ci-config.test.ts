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

test("CI image installs pinned Go, xcaddy and Helm toolchain", () => {
  expect(docker).toMatch(/COPY --from=docker.io\/library\/golang:1\.26\.10-bookworm@sha256:fe3da92a5cb2881e4aa75e625cb0b7c50571632fb4cf340cbe53e6ccdcffdd51\s+\/usr\/local\/go \/usr\/local\/go/);
  expect(docker).toContain("ENV PATH=/usr/local/go/bin:$PATH");
  expect(docker).toContain("GOBIN=/usr/local/bin");
  expect(docker).toContain("go install github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7");
  expect(docker).toMatch(/COPY --from=docker.io\/alpine\/helm:4\.3\.0@sha256:a6cf54599ccb99d90cf0712b30f03fdb3cab062e6b94e0418cc4db7e8a1464b2\s+\/usr\/bin\/helm \/usr\/local\/bin\/helm/);
  expect(docker).toContain("&& go version");
  expect(docker).toContain("&& xcaddy version");
  expect(docker).toContain("&& helm version");
});

test("Go and caddy-build check jobs use the just-rebuilt CI image", () => {
  expect(ci.go.stage).toBe("check");
  expect(ci.go.needs).toEqual([{ job: "build:ci", optional: true }]);
  expect(ci.go.script).toEqual(['cd edge/caddy && test -z "$(gofmt -l .)" && go vet ./... && go test ./...']);
  expect(ci.go.script.join("\n")).not.toContain("bun");

  const build = ci["caddy-build"];
  expect(build.stage).toBe("check");
  expect(build.needs).toEqual([{ job: "build:ci", optional: true }]);
  expect(build.script).toEqual([
    'xcaddy build "$(cd edge/caddy && go list -m -f \'{{.Version}}\' github.com/caddyserver/caddy/v2)" --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=$CI_PROJECT_DIR/edge/caddy --output /tmp/caddy',
    '/tmp/caddy list-modules | awk \'$0 == "http.handlers.turmeric" { found=1 } END { exit !found }\'',
    '/tmp/caddy adapt --config edge/caddy/testdata/Caddyfile.e2e --adapter caddyfile',
  ]);
});

test("Helm checks use the just-rebuilt CI image and match the local task", () => {
  const helm = ci["helm-test"];
  expect(helm.stage).toBe("check");
  expect(helm.needs).toEqual([{ job: "build:ci", optional: true }]);
  expect(helm.script).toEqual([
    "helm lint deploy/helm/turmeric -f deploy/helm/turmeric/values-example.yaml",
    "sh deploy/helm/render-test.sh",
  ]);
  const taskfile = YAML.parse(read("../../Taskfile.yml")) as Record<string, any>;
  expect(taskfile.tasks["chart:test"].cmds).toEqual(helm.script);
});

test("CI image installs pinned node and matching Chromium after Bun", () => {
  expect(docker).toMatch(/COPY --from=docker.io\/library\/node:24-bookworm-slim@sha256:a5f4366e834695d5f363b920c104953a535d3a9864d1bdf74566a0ebe01daee5\s+\/usr\/local\/bin\/node \/usr\/local\/bin\/node/);
  expect(docker).toContain("ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright");
  const install = `bunx playwright@${version} install --with-deps chromium`;
  expect(docker).toContain(install);
  expect(docker.indexOf(install)).toBeGreaterThan(docker.indexOf("&& bun --version"));
});
