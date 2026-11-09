import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { mkdirSync, openSync, closeSync, existsSync, writeFileSync, renameSync, mkdtempSync, rmSync } from "node:fs";
import { join, resolve, dirname } from "node:path";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { startHarnessServers } from "./server";
import { PROJECT } from "./project";
// Roles always migrate and bootstrap Postgres, so a missing database URL is
// not a skippable optional dependency.
const REQUIRED_SERVICES = [
  "TURMERIC_DATABASE_URL",
  "TURMERIC_NATS_URL",
  "TURMERIC_CLICKHOUSE_URL",
  "TURMERIC_S3_ENDPOINT",
  "TURMERIC_S3_ACCESS_KEY_ID",
  "TURMERIC_S3_SECRET_ACCESS_KEY",
] as const;

export default async function globalSetup() {
  if (process.env.TURMERIC_ASSET_SMOKE === "1") return await startHarnessServers();
  const missing = REQUIRED_SERVICES.filter(name => !process.env[name]);
  if (missing.length > 0) {
    const message = `${missing.join("/")} not set`;
    if (process.env.TURMERIC_REQUIRE_SERVICES === "1") throw new Error(message);
    console.log(`skipping e2e: ${message}`);
    process.env.TURMERIC_E2E_SKIP = "1";
    return;
  }
  delete process.env.TURMERIC_E2E_SKIP;
  const dir = dirname(fileURLToPath(import.meta.url));
  const root = resolve(dir, "..");
  const binary = process.env.TURMERIC_BIN ?? resolve(root, process.env.CARGO_TARGET_DIR ?? "target", "debug/turmeric");
  const config = resolve(dir, "turmeric.e2e.toml");
  const caddyTemplate = resolve(root, "edge/caddy/testdata/Caddyfile.e2e");
  const children: ChildProcess[] = [];
  const failures: string[] = [];
  let closeServers: (() => Promise<void>) | undefined;
  const teardown = async () => {
    await closeServers?.();
    await Promise.all(children.map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = new Promise<void>(done => child.once("exit", () => done()));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
      await exited;
      clearTimeout(timer);
    }));
    rmSync(readerDir, { recursive: true, force: true });
  };
  const caddyBin = process.env.TURMERIC_CADDY_BIN;
  const caddyAvailable = caddyBin !== undefined && existsSync(caddyBin);
  if (!caddyAvailable) {
    const message = `TURMERIC_CADDY_BIN is not an existing executable (${caddyBin ?? "unset"})`;
    if (process.env.TURMERIC_REQUIRE_SERVICES === "1") throw new Error(message);
    console.log(`skipping edge e2e: ${message}`);
    process.env.TURMERIC_E2E_EDGE_SKIP = "1";
  } else {
    delete process.env.TURMERIC_E2E_EDGE_SKIP;
  }
  // Reader passwords stay out of the checkout and the Docker build context:
  // the manifest lives in a private temp directory that teardown removes after
  // the API has stopped.
  const readerDir = mkdtempSync(join(tmpdir(), "turmeric-e2e-readers-"));
  try {
    // Fixture-only KEK, inherited by ingest and API; production keys stay external.
    process.env.TURMERIC_REPLAY_KEKS ??= "e2e=AUqmfKqmjjmvOBRJ5fhvLMtS5kgBJjHVSbOXXPycSsA";
    process.env.TURMERIC_REPLAY_ACTIVE_KID ??= "e2e";
    closeServers = await startHarnessServers();
    execFileSync(binary, ["--config", config, "migrate"], { stdio: "inherit", timeout: 60000 });
    ensureProject(binary, config);
    mkdirSync(resolve(dir, "logs"), { recursive: true });
    // The API starts with an empty, valid manifest and reloads the same path
    // after clickhouse-sync prints the provisioned passwords. This exercises
    // credential replacement without a process restart.
    const manifest = join(readerDir, "reader-credentials.json");
    const writeManifest = (body: unknown) => {
      const staging = `${manifest}.staging`;
      writeFileSync(staging, JSON.stringify(body), { mode: 0o600 });
      renameSync(staging, manifest);
    };
    writeManifest({ projects: {} });
    process.env.TURMERIC_CLICKHOUSE_READERS = manifest;
    const roles = ["ingest", "worker", "api"] as const;
    const spawnRole = (role: (typeof roles)[number]) => {
      const fd = openSync(resolve(dir, "logs", `turmeric-${role}.log`), "a");
      const env = role === "ingest" ? { ...process.env, OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: "http://127.0.0.1:4173/__metrics", OTEL_METRIC_EXPORT_INTERVAL: "100" } : process.env;
      const child = spawn(binary, ["--config", config, role], { stdio: ["ignore", fd, fd], env });
      closeSync(fd);
      child.on("error", error => failures.push(`${role}: ${error.message}`));
      child.on("exit", (code, signal) => failures.push(`${role} exited: ${code ?? signal}`));
      children.push(child);
      return child;
    };
    for (const role of roles) spawnRole(role);
    await waitForHealth(8081, failures);
    await waitForHealth(8082, failures);
    const edge = await bootstrapApi(config, binary);
    const passwordA = process.env.TURMERIC_E2E_CH_PASSWORD_A;
    const passwordB = process.env.TURMERIC_E2E_CH_PASSWORD_B;
    const chProjectB = process.env.TURMERIC_E2E_PROJECT_B_CH;
    if (passwordA === undefined || passwordB === undefined || chProjectB === undefined) {
      throw new Error("clickhouse-sync did not provision both projects");
    }
    // Passwords stay in this temporary file and env; the API reloads it.
    writeManifest({
      projects: {
        [PROJECT.chProjectId]: { password: passwordA },
        [chProjectB]: { password: passwordB },
      },
    });
    process.env.TURMERIC_E2E_TOKEN = execFileSync(binary, ["--config", config, "token", "mint", "--project", PROJECT.slug, "--origin", PROJECT.origins[0]!, "--session-id", randomUUID()], { encoding: "utf8", timeout: 10000 }).trim();
    for (const mode of ["enabled", "failure", "disabled", "cookieless"]) {
      process.env[`TURMERIC_E2E_TOKEN_${mode}`] = execFileSync(binary, ["--config", config, "token", "mint", "--project", PROJECT.slug, "--origin", PROJECT.origins[0]!, "--session-id", randomUUID()], { encoding: "utf8", timeout: 10000 }).trim();
    }
    if (caddyBin !== undefined && caddyAvailable) {
      const fd = openSync(resolve(dir, "logs", "caddy.log"), "w");
      const caddy = spawn(caddyBin, ["run", "--config", caddyTemplate, "--adapter", "caddyfile"], {
        stdio: ["ignore", fd, fd],
        env: {
          ...process.env,
          TURMERIC_E2E_PROJECT_ID: edge.projectId,
          TURMERIC_E2E_EDGE_CREDENTIAL: edge.credential,
          TURMERIC_E2E_PROJECT_B_ID: edge.projectBId,
          TURMERIC_E2E_PROJECT_B_EDGE_CREDENTIAL: edge.credentialB,
        },
      });
      closeSync(fd);
      caddy.on("error", error => failures.push(`caddy: ${error.message}`));
      caddy.on("exit", (code, signal) => failures.push(`caddy exited: ${code ?? signal}`));
      children.push(caddy);
      await waitForCaddy(failures);
    }
    return teardown;
  } catch (error) {
    await teardown();
    throw error;
  }
}

async function waitForHealth(port: number, failures: string[]) {
  const deadline = Date.now() + 60000;
  for (;;) {
    if (failures.length) throw new Error(failures.join("; "));
    try {
      const response = await fetch(`http://127.0.0.1:${port}/healthz`, { signal: AbortSignal.timeout(1000) });
      if (response.ok) return;
    } catch { /* Readiness is bounded by the deadline and child exit checks. */ }
    if (Date.now() > deadline) throw new Error(`healthz timeout on ${port}; see e2e/logs`);
    await delay(100);
  }
}

// Readiness is the ungated 4175 site: it needs no cookie, so the probe cannot
// be confused with a forward_auth rejection.
async function waitForCaddy(failures: string[]) {
  const deadline = Date.now() + 60000;
  for (;;) {
    if (failures.length) throw new Error(failures.join("; "));
    try {
      const response = await fetch("http://127.0.0.1:4175/", { signal: AbortSignal.timeout(1000) });
      if (response.ok) return;
    } catch { /* Readiness is bounded by the deadline and caddy exit checks. */ }
    if (Date.now() > deadline) throw new Error("caddy readiness timeout on 4175; see e2e/logs/caddy.log");
    await delay(100);
  }
}

const ALL_SCOPES = "projects:read,projects:write,events:read,replay:read,replay:shred,sourcemaps:write,members:write,tokens:write,audit:read,metering:read,definition:read,definition:write,query:read,query:write,sql:read";

function cli(binary: string, config: string, ...args: string[]): string {
  return execFileSync(binary, ["--config", config, ...args], { encoding: "utf8", timeout: 60000 });
}

// The project is a database row now. Probe the real contract (`token mint`
// needs a project, an origin and a signing key) and create the row only when
// that probe fails, so a re-run against the same database reuses it.
function ensureProject(binary: string, config: string) {
  try {
    cli(binary, config, "token", "mint", "--project", PROJECT.slug, "--origin", PROJECT.origins[0]!, "--session-id", randomUUID());
    return;
  } catch {
    // Missing project or origin: create both below.
  }
  try {
    cli(binary, config, "bootstrap", "org", "create", "--slug", PROJECT.slug);
  } catch {
    // The organisation already exists; project creation below is the check.
  }
  cli(binary, config, "bootstrap", "project", "create", "--org", PROJECT.slug,
    "--slug", PROJECT.slug, "--name", PROJECT.name, "--ch-project-id", PROJECT.chProjectId,
    ...PROJECT.origins.flatMap(origin => ["--origin", origin]));
}

// Issues the platform token, applies the edge contract the static config used
// to carry, and returns Caddy's project UUID and credential for its environment.
async function bootstrapApi(config: string, binary: string): Promise<{ projectId: string; credential: string; projectBId: string; credentialB: string }> {
  const adminCreated = cli(binary, config, "bootstrap", "api-token", "create", "--org", PROJECT.slug, "--actor", "platform", "--scopes", ALL_SCOPES, "--role", "owner");
  const admin = /^token=(.+)$/m.exec(adminCreated)?.[1];
  if (admin === undefined) throw new Error("bootstrap api-token create printed no token");
  const orgs = await api(admin, "GET", "/api/v1/orgs", 200) as Array<{ id: string; slug: string }>;
  const org = orgs.find(candidate => candidate.slug === PROJECT.slug);
  if (org === undefined) throw new Error(`organization ${PROJECT.slug} is missing`);
  const projects = await api(admin, "GET", `/api/v1/orgs/${org.id}/projects`, 200) as Array<{ id: string; slug: string }>;
  const project = projects.find(candidate => candidate.slug === PROJECT.slug);
  if (project === undefined) throw new Error(`project ${PROJECT.slug} is missing`);
  // Reading events needs a project-pinned token; the org-wide admin token only
  // bootstraps the row and its edge contract.
  const pinnedCreated = cli(binary, config, "bootstrap", "api-token", "create", "--org", PROJECT.slug, "--actor", "platform", "--scopes", ALL_SCOPES, "--role", "owner", "--project", project.id);
  const token = /^token=(.+)$/m.exec(pinnedCreated)?.[1];
  if (token === undefined) throw new Error("bootstrap api-token create printed no token");
  await api(admin, "PATCH", `/api/v1/projects/${project.id}`, 204, { settings: { token_ttl_secs: PROJECT.tokenTtlSecs } });
  const credential = await api(admin, "POST", `/api/v1/projects/${project.id}/edge-credentials`, 201, { name: "e2e" }) as { secret: string };
  process.env.TURMERIC_E2E_API_TOKEN = token;
  const second = await ensureProjectB(binary, config, admin);
  syncClickHouseUsers(binary, config);
  return { projectId: project.id, credential: credential.secret, projectBId: second.id, credentialB: second.credential };
}

async function api(token: string, method: string, path: string, status: number, body?: unknown): Promise<unknown> {
  const response = await fetch(`http://127.0.0.1:8082${path}`, {
    method, headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(5000),
  });
  if (response.status !== status) throw new Error(`${method} ${path}: ${response.status} ${await response.text()}`);
  return status === 204 ? undefined : response.json();
}

// A second organisation and project on the already-used alternate origin. Its
// own signing key, edge credential and pinned API token are what the 4177
// Caddy site and the control-plane spec consume. Re-runs reuse the rows.
async function ensureProjectB(binary: string, config: string, admin: string): Promise<{ id: string; credential: string }> {
  const slug = "e2e-b";
  const origin = "http://127.0.0.1:4177";
  try {
    cli(binary, config, "token", "mint", "--project", slug, "--origin", origin, "--session-id", randomUUID());
  } catch {
    try {
      cli(binary, config, "bootstrap", "org", "create", "--slug", slug);
    } catch {
      // The organisation already exists; project creation below is the check.
    }
    cli(binary, config, "bootstrap", "project", "create", "--org", slug,
      "--slug", slug, "--name", "E2E project B", "--ch-project-id", slug, "--origin", origin);
  }
  const orgs = await api(admin, "GET", "/api/v1/orgs", 200) as Array<{ id: string; slug: string }>;
  const org = orgs.find(candidate => candidate.slug === slug);
  if (org === undefined) throw new Error(`organization ${slug} is missing`);
  const projects = await api(admin, "GET", `/api/v1/orgs/${org.id}/projects`, 200) as Array<{ id: string; slug: string; ch_project_id: string }>;
  const project = projects.find(candidate => candidate.slug === slug);
  if (project === undefined) throw new Error(`project ${slug} is missing`);
  const pinned = cli(binary, config, "bootstrap", "api-token", "create", "--org", slug, "--actor", "platform", "--scopes", ALL_SCOPES, "--role", "owner", "--project", project.id);
  const token = /^token=(.+)$/m.exec(pinned)?.[1];
  if (token === undefined) throw new Error("bootstrap api-token create printed no token");
  const credential = await api(admin, "POST", `/api/v1/projects/${project.id}/edge-credentials`, 201, { name: "e2e-b" }) as { secret: string };
  process.env.TURMERIC_E2E_PROJECT_B_ID = project.id;
  process.env.TURMERIC_E2E_PROJECT_B_CH = project.ch_project_id;
  process.env.TURMERIC_E2E_PROJECT_B_API_TOKEN = token;
  process.env.TURMERIC_E2E_PROJECT_B_EDGE_CREDENTIAL = credential.secret;
  return { id: project.id, credential: credential.secret };
}

// clickhouse-sync --rotate --project replaces one project's read-only
// password and prints it once. Rotating A and B separately keeps the cutover
// bounded; only the latest pair is kept, in the process env the spec reads,
// never in a checked-in artifact or the retained logs. Routine sync preserves
// passwords; this harness needs known ones for its own ClickHouse checks.
function syncClickHouseUsers(binary: string, config: string) {
  const chProjectB = process.env.TURMERIC_E2E_PROJECT_B_CH;
  if (chProjectB === undefined) throw new Error("project B is missing its ch_project_id");
  const printed = [PROJECT.chProjectId, chProjectB]
    .map(chProjectId => cli(binary, config, "bootstrap", "clickhouse-sync", "--rotate", "--project", chProjectId))
    .join("");
  const blocks = printed.split(/(?=^project_id=)/m).filter(block => block.startsWith("project_id="));
  for (const block of blocks) {
    const field = (name: string) => {
      const match = new RegExp(`^${name}=(.*)$`, "m").exec(block);
      if (match?.[1] === undefined || match[1] === "") throw new Error(`clickhouse-sync printed no ${name}`);
      return match[1];
    };
    const chProjectId = field("ch_project_id");
    const suffix = chProjectId === PROJECT.chProjectId ? "A"
      : chProjectId === process.env.TURMERIC_E2E_PROJECT_B_CH ? "B" : undefined;
    if (suffix === undefined) continue;
    process.env[`TURMERIC_E2E_CH_USER_${suffix}`] = field("clickhouse_user");
    process.env[`TURMERIC_E2E_CH_PASSWORD_${suffix}`] = field("clickhouse_password");
  }
  if (process.env.TURMERIC_E2E_CH_USER_A === undefined || process.env.TURMERIC_E2E_CH_USER_B === undefined) {
    throw new Error("clickhouse-sync did not provision both projects");
  }
}
