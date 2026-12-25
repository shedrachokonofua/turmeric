import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { YAML, TOML } from "bun";
import { PROJECT } from "../project";

const read = (path: string) => readFileSync(new URL(path, import.meta.url), "utf8");
const ci = YAML.parse(read("../../.gitlab-ci.yml")) as Record<string, any>;
const docker = read("../../deploy/ci/Dockerfile").replace(/\\\n/g, " ");
const version = JSON.parse(read("../package.json")).devDependencies["@playwright/test"];

test("e2e uses services and builds embedded artifacts before Rust", () => {
  expect(ci.e2e.extends).toContain(".cargo-job");
  expect(ci.e2e.extends).toContain(".services");
  expect(ci.e2e.stage).toBe("test");
  expect(ci[".cargo-job"].cache.policy).toBe("pull");
  expect(ci.e2e.cache).toBeUndefined();
  const script = ci.e2e.script as string[];
  expect(script[0]).toBe("(cd sdk/browser && bun install --frozen-lockfile && bun run build)");
  expect(script[1]).toBe("(cd ui && bun install --frozen-lockfile && bun run build)");
  expect(script[2]).toBe("cargo build --locked -p turmeric");
  expect(script[3]).toBe(
    'mkdir -p $CI_PROJECT_DIR/.caddy && xcaddy build "$(cd edge/caddy && go list -m -f \'{{.Version}}\' github.com/caddyserver/caddy/v2)" --with gitlab.home.shdr.ch/so/turmeric/edge/caddy=$CI_PROJECT_DIR/edge/caddy --output $CI_PROJECT_DIR/.caddy/caddy'
  );
});

test("e2e retains benchmark results and diagnostic artifacts on success and failure", () => {
  expect(ci.e2e.artifacts.when).toBe("always");
  for (const path of ["e2e/playwright-report", "e2e/test-results", "e2e/logs", "e2e/benchmark-results"]) {
    expect(ci.e2e.artifacts.paths).toContain(path);
  }
  expect(ci.e2e.after_script).toContain("mkdir -p e2e/logs");
  expect(ci.e2e.after_script.join("\n")).toContain("cp /tmp/postgres.log /tmp/nats.log /tmp/clickhouse.log /tmp/minio.log e2e/logs/");
});

test("CI image and services provide pinned Postgres 17", () => {
  const digest = "sha256:858bb5e98eed02eb8cafbcdc007f9a65d1b613972028944a8ec2133ccaf80d27";
  expect(docker).toContain(`COPY --from=docker.io/library/postgres:17-bookworm@${digest}`);
  expect(docker).toContain("postgres --version;");
  expect(docker).toContain("initdb --version;");
  expect(docker).toContain("/usr/share/postgresql /usr/share/postgresql");
  expect(docker).toContain("test -f /usr/share/postgresql/17/postgresql.conf.sample;");
  expect(docker).toContain("--uid 10001 --user-group --home-dir /workspace/home --no-create-home --shell /bin/sh sandbox");
  expect(docker).toContain("&& getent passwd 10001");

  expect(docker).toContain("/usr/lib/postgresql/17/bin:/usr/local/go/bin:$PATH");

  expect(ci[".services"].variables.TURMERIC_DATABASE_URL).toBe("postgres://turmeric@127.0.0.1:5432/turmeric");
  const before = (ci[".services"].before_script as string[]).join("\n");
  expect(before).toContain("deploy/ci/postgres.sh initdb -D /tmp/pg -U turmeric --auth=trust");
  expect(before).toContain("deploy/ci/postgres.sh postgres -D /tmp/pg -h 127.0.0.1 -p 5432 -k /tmp -c jit=off");
  expect(before).toContain("pg_isready -h 127.0.0.1 -p 5432 -U turmeric");
  expect(before).toContain("createdb -h 127.0.0.1 -p 5432 -U turmeric turmeric");
  expect(before).toContain("cat /tmp/postgres.log");

  const compose = YAML.parse(read("../../deploy/dev/compose.yaml")) as Record<string, any>;
  expect(compose.services.postgres.image).toBe(`docker.io/library/postgres:17-bookworm@${digest}`);
  const taskfile = YAML.parse(read("../../Taskfile.yml")) as Record<string, any>;
  expect(taskfile.env.TURMERIC_DATABASE_URL).toBe("{{.TEST_DATABASE_URL}}");
});

test("CI image installs pinned Go, xcaddy and Helm toolchain", () => {
  expect(docker).toMatch(/COPY --from=docker.io\/library\/golang:1\.26\.10-bookworm@sha256:fe3da92a5cb2881e4aa75e625cb0b7c50571632fb4cf340cbe53e6ccdcffdd51\s+\/usr\/local\/go \/usr\/local\/go/);
  expect(docker).toContain("ENV PATH=/usr/lib/postgresql/17/bin:/usr/local/go/bin:$PATH");
  expect(docker).toContain("GOBIN=/usr/local/bin");
  expect(docker).toContain("go install github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7");
  expect(docker).toMatch(/COPY --from=docker.io\/alpine\/helm:4\.3\.0@sha256:a6cf54599ccb99d90cf0712b30f03fdb3cab062e6b94e0418cc4db7e8a1464b2\s+\/usr\/bin\/helm \/usr\/local\/bin\/helm/);
  expect(docker).toContain("go version;");
  expect(docker).toContain("xcaddy version;");
  expect(docker).toContain("helm version");
  expect(docker).toContain("ARG MINIO_VERSION=RELEASE.2025-09-07T16-13-09Z");
  expect(docker).toContain(
    "ARG MINIO_SHA256=7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f",
  );
  expect(docker).toContain(
    "https://github.com/minio/minio/releases/download/${MINIO_VERSION}/minio.linux-amd64.${MINIO_VERSION}",
  );
  expect(docker).toContain("ARG MC_VERSION=RELEASE.2025-08-13T08-35-41Z");
  expect(docker).toContain(
    "ARG MC_SHA256=01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891",
  );
  expect(docker).toContain(
    "https://github.com/minio/mc/releases/download/${MC_VERSION}/mc.linux-amd64.${MC_VERSION}",
  );
  expect(docker).toContain("sha256sum -c -");
  expect(docker).toContain("minio --version;");
  expect(docker).toContain("mc --version;");
  // The Bun toolchain is checksum-pinned and never executed from an unbound URL.
  expect(docker).toContain("ARG BUN_VERSION=1.3.14");
  expect(docker).toContain(
    "ARG BUN_SHA256_X64=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f",
  );
  expect(docker).toContain(
    "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-${bun_arch}.zip",
  );
  expect(docker).not.toContain("bun.sh/install");
});

test("CI image provisions the toolchain rust-toolchain.toml selects, offline", () => {
  const toolchain = TOML.parse(read("../../rust-toolchain.toml")) as {
    toolchain: { channel: string; components: string[] };
  };
  expect(docker).toContain(
    `rustup component add --toolchain "$RUST_VERSION" ${toolchain.toolchain.components.join(" ")}`,
  );
  expect(docker).toContain("COPY rust-toolchain.toml /tmp/toolchain-check/rust-toolchain.toml");
  // The build-time smoke check must not be able to fetch a missing toolchain.
  expect(docker).toContain("RUSTUP_DIST_SERVER=http://127.0.0.1:9");
  expect(docker).toContain('grep -F "rustc $channel ("');
  expect(docker).toContain("&& cargo fmt --version");
  expect(docker).toContain("&& cargo clippy --version");
  // The image is keyed on its inputs via so/ci-templates/templates-v2/ci-image, so a pin
  // change gets a new image and cannot leave a sandbox on a stale toolchain.
  const ciImage = (ci.include as Array<Record<string, any>>).find(
    (entry) => typeof entry?.file === "string" && entry.file === "/templates-v2/ci-image/template.yml",
  );
  expect(ciImage).toBeDefined();
  expect(ciImage?.inputs?.job_name).toBe("build:ci");
  expect(ciImage?.inputs?.input_paths).toContain("deploy/ci");
  expect(ciImage?.inputs?.input_paths).toContain("rust-toolchain.toml");
  // build:ci tags the image by commit: jobs must consume that image, not
  // main's last :latest (which never has an MR's Dockerfile changes).
  expect(ci.default.image).toBe("$CI_REGISTRY_IMAGE/ci:$CI_COMMIT_SHA");
});

test("Go and caddy-build check jobs use the just-rebuilt CI image", () => {
  expect(ci.go.stage).toBe("check");
  expect(ci.go.needs).toEqual([{ job: "build:ci:mr", optional: true }, { job: "build:ci", optional: true }]);
  expect(ci.go.script).toEqual(['cd edge/caddy && fmt=$(gofmt -l .) && if [ -n "$fmt" ]; then printf \'%s\\n\' "$fmt"; exit 1; fi && (for i in 1 2 3; do go mod download -x && exit 0 || sleep 5; done; exit 1) && go vet ./... && go test ./...']);
  expect(ci.go.variables.GOMODCACHE).toBe("$CI_PROJECT_DIR/.gocache/mod");
  expect(ci.go.cache.key).toEqual({ files: ["edge/caddy/go.sum"], prefix: "gomod" });
  expect(ci.go.cache.paths).toEqual([".gocache/"]);
  expect(ci.go.script.join("\n")).not.toContain("bun");

  const build = ci["caddy-build"];
  expect(build.stage).toBe("check");
  expect(build.needs).toEqual([{ job: "build:ci:mr", optional: true }, { job: "build:ci", optional: true }]);
});

test("Helm checks use the just-rebuilt CI image and match the local task", () => {
  const helm = ci["helm-test"];
  expect(helm.stage).toBe("check");
  expect(helm.needs).toEqual([{ job: "build:ci:mr", optional: true }, { job: "build:ci", optional: true }]);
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
  expect(docker.indexOf(install)).toBeGreaterThan(docker.indexOf("install -m 755"));
});


test("e2e stack bootstraps project identity from the database", () => {
  const config = TOML.parse(read("../turmeric.e2e.toml")) as Record<string, any>;
  expect(config.project).toBeUndefined();
  expect(config.control).toBeDefined();
  expect(PROJECT.tokenTtlSecs).toBe(20);
  expect(PROJECT.origins).toContain("http://127.0.0.1:4174");
  expect(config.object_storage).toEqual({
    endpoint: "http://127.0.0.1:9002",
    bucket: "turmeric-dev",
    region: "us-east-1",
    path_style: true,
  });
});

test("Caddy e2e sites take the bootstrapped identity from the harness environment", () => {
  const caddyfile = read("../../edge/caddy/testdata/Caddyfile.e2e");
  expect(caddyfile.match(/project \{\$TURMERIC_E2E_PROJECT_ID\}/g)).toHaveLength(3);
  expect(caddyfile.match(/credential \{\$TURMERIC_E2E_EDGE_CREDENTIAL\}/g)).toHaveLength(3);
  expect(caddyfile).not.toMatch(/\bproject [0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/);
  expect(caddyfile).toContain("http://127.0.0.1:4174");
  expect(caddyfile).toContain("http://127.0.0.1:4176");
  expect(caddyfile).toContain("http://127.0.0.1:4175");
  expect(caddyfile).toContain("api http://127.0.0.1:1");
});


test("CI e2e job configures Caddy binary and inherits service environment variables", () => {
  expect(ci.e2e.variables.TURMERIC_CADDY_BIN).toBe("$CI_PROJECT_DIR/.caddy/caddy");
  expect(ci[".services"].variables.TURMERIC_NATS_URL).toBe("nats://127.0.0.1:4222");
  expect(ci[".services"].variables.TURMERIC_CLICKHOUSE_URL).toBe("http://127.0.0.1:8123");
  expect(ci[".services"].variables.TURMERIC_S3_ENDPOINT).toBe("http://127.0.0.1:9002");
  expect(ci[".services"].variables.TURMERIC_S3_BUCKET).toBe("turmeric-ci");
  expect(ci[".services"].variables.TURMERIC_S3_REGION).toBe("us-east-1");
  expect(ci[".services"].variables.TURMERIC_S3_ACCESS_KEY_ID).toBe("minio");
  expect(ci[".services"].variables.TURMERIC_S3_SECRET_ACCESS_KEY).toBe("minio-secret");
  expect(ci[".services"].variables.TURMERIC_REQUIRE_SERVICES).toBe("1");
  // e2e waits for the commit's CI image and for fmt (a formatting miss fails fast).
  expect(ci.e2e.needs).toEqual([
    { job: "build:ci:mr", optional: true },
    { job: "build:ci", optional: true },
    { job: "fmt", optional: true },
  ]);
  expect(ci[".cargo-job"].needs).toEqual([
    { job: "build:ci:mr", optional: true },
    { job: "build:ci", optional: true },
  ]);
  expect(ci.e2e.artifacts.when).toBe("always");
  expect(ci.e2e.artifacts.paths).toContain("e2e/benchmark-results");
});

test("runtime budgets retain real-service evidence independently of storage e2e", () => {
  const job = ci["runtime-budget"];
  expect(job.extends).toContain(".cargo-job");
  expect(job.extends).toContain(".services");
  // An explicit DAG bypass would let the benchmark overlap earlier stages.
  expect(job.needs).toBeNull();
  for (const name of ["e2e", "rust-test", "clippy", "build", "sdk", "ui"]) {
    expect(ci.stages.indexOf(job.stage)).toBeGreaterThan(ci.stages.indexOf(ci[name].stage));
  }
  expect(job.artifacts.when).toBe("always");
  expect(job.artifacts.paths).toContain("e2e/benchmark-results/runtime");
  // Duplicate MR pipelines for one head must not run two three-replica
  // JetStream bursts on the shared host at once.
  expect(job.resource_group).toBe("runtime-budget");
  // The runner default is 2 CPU and the container cannot see that quota, so
  // the benchmark must state the three-core envelope it measures. The pod
  // still sees the host's 16 CPUs; the request path gets CPUs 0-2 and the
  // storage/background servers CPU 2, so the union is the quota's three CPUs
  // and no process exposes more.
  expect(job.tags).toEqual(["build-stack-heavy"]);
  expect(job.variables.TASKSET_CPUS).toBe("0-2");
  expect(job.variables.SERVICES_CPUS).toBe("2");
  const services = (ci[".services"].before_script as string[]).join("\n");
  expect(services).toContain('service_pin=""; if [ -n "${SERVICES_CPUS:-}" ]; then service_pin="taskset -c $SERVICES_CPUS"; fi');
  for (const server of ["deploy/ci/postgres.sh postgres", "nats-server -js", "clickhouse server", "minio server"]) {
    const command = (ci[".services"].before_script as string[]).find((entry: string) => entry.includes(server));
    expect(command).toContain("$service_pin");
  }
  expect(job.script).toContain("cargo build --release --locked -p turmeric");
  expect(job.script).toContain("cd e2e && bun install --frozen-lockfile");
  expect(job.script).toContain('taskset -c "$TASKSET_CPUS" bun run runtime-budget.ts');
  expect(job.script.filter((step: string) => step.includes("runtime-budget.ts"))).toEqual([
    'taskset -c "$TASKSET_CPUS" bun run runtime-budget.ts',
  ]);
  // Flush the release build and the e2e install before the burst.
  expect(job.script.filter((step: string) => step === "sync")).toHaveLength(2);
});

test("Taskfile e2e builds Caddy with local edge module when xcaddy is present", () => {
  const taskfile = YAML.parse(read("../../Taskfile.yml")) as Record<string, any>;
  expect(taskfile.env.TURMERIC_CADDY_BIN).toBe("{{.TEST_CADDY_BIN}}");
  expect(taskfile.vars.TEST_CADDY_BIN.sh).toContain("${TURMERIC_CADDY_BIN:-$PWD/.caddy/caddy}");
  const cmds = taskfile.tasks.e2e.cmds as string[];
  const caddyBuildCmd = cmds.find((cmd: string) => cmd.includes("xcaddy build"));
  expect(caddyBuildCmd).toBeDefined();
  expect(caddyBuildCmd).toContain("command -v xcaddy");
  expect(caddyBuildCmd).toContain("edge/caddy");
});


test("system jobs retry runner teardown instead of failing the merge request", () => {
  // The Kubernetes runner has destroyed the e2e pod mid-job (CNI/pod-sandbox
  // errors, "container not found"), or left a pod Pending until GitLab dropped
  // the job for showing no activity. Those are infrastructure failures and are
  // retried. A script failure must never be retried, or a red test would pass
  // the merge request on a second run.
  const retry = ci[".on-system"].retry;
  expect(retry.max).toBe(2);
  for (const reason of ["runner_system_failure", "unknown_failure", "stuck_or_timeout_failure"]) {
    expect(retry.when).toContain(reason);
  }
  expect(retry.when).not.toContain("script_failure");
  expect(retry.when).not.toContain("always");
  expect(ci.e2e.extends).toContain(".on-system");
  expect(ci["runtime-budget"].extends).toContain(".on-system");
  expect(ci.e2e.retry).toBeUndefined();
  expect(ci["runtime-budget"].retry).toBeUndefined();
  // Only the heavy system jobs inherit the retry; a Rust or Go failure still
  // fails immediately.
  for (const name of ["rust-test", "clippy", "go", "sdk", "ui"]) {
    expect(ci[name].retry).toBeUndefined();
  }
});

test("rust-test runs the parallel stack runner, sized for its stacks, and still guards every target", () => {
  const job = ci["rust-test"];
  expect(job.script).toEqual(["bun ci/rust-test.ts"]);
  // The runner starts its own services per stack; the shared template would
  // start a second set on the default ports.
  expect(job.extends).not.toContain(".services");
  expect(job.extends).toContain(".cargo-job");
  expect(job.tags).toEqual(["build-stack-heavy"]);
  expect(job.artifacts.when).toBe("always");
  // A change to the runner must run the job it drives.
  for (const rules of [ci[".on-rust"].rules]) {
    expect(JSON.stringify(rules)).toContain("ci/**/*");
  }
  const runner = read("../../ci/rust-test.ts");
  // Coverage: the build must produce exactly the targets `cargo metadata`
  // lists, and doctests run through cargo.
  expect(runner).toContain("built but not a workspace test target");
  expect(runner).toContain('"--doc", "--workspace", "--locked"');
});
