// Full control-plane HTTP -> ingest -> JetStream -> worker -> ClickHouse acceptance.
import assert from "node:assert/strict";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, writeFileSync, rmSync, openSync, closeSync, mkdirSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { createMemoryOutbox } from "../sdk/browser/src/outbox.ts";
import { createTransport } from "../sdk/browser/src/transport.ts";

for (const name of ["TURMERIC_DATABASE_URL", "TURMERIC_NATS_URL", "TURMERIC_CLICKHOUSE_URL"]) {
  assert(process.env[name], `${name} is required; this acceptance never skips services`);
}
assert.equal(process.env.TURMERIC_REQUIRE_SERVICES, "1");
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "..");
const binary = process.env.TURMERIC_BIN ?? resolve(root, process.env.CARGO_TARGET_DIR ?? "target", "debug/turmeric");
const dir = mkdtempSync(resolve(tmpdir(), "turmeric-data-path-"));
const config = resolve(dir, "turmeric.toml");
const suffix = randomUUID();
const api = "http://127.0.0.1:18082";
const ingest = "http://127.0.0.1:18081";
const children: ChildProcess[] = [];
const failures: string[] = [];
mkdirSync(resolve(here, "logs"), { recursive: true });
writeFileSync(config, `
[control]
[nats]
stream_replicas = 1
[ingest]
listen = "127.0.0.1:18081"
max_raw_bytes = 524288
[api]
listen = "127.0.0.1:18082"
`);
function cli(...args: string[]) {
  return execFileSync(binary, ["--config", config, ...args], { encoding: "utf8", timeout: 60000 });
}
function field(text: string, key: string) {
  const line = text.split("\n").find(line => line.startsWith(`${key}=`));
  assert(line, `missing CLI field ${key}`);
  return line.slice(key.length + 1);
}
function start(role: string) {
  const fd = openSync(resolve(here, "logs", `data-path-${role}.log`), "w");
  const child = spawn(binary, ["--config", config, role], { stdio: ["ignore", fd, fd] });
  closeSync(fd);
  child.on("error", error => failures.push(`${role}: ${error.message}`));
  child.on("exit", (code, signal) => failures.push(`${role} exited: ${code ?? signal}`));
  children.push(child);
}
async function until(check: () => Promise<boolean>, timeout: number, label: string) {
  const deadline = Date.now() + timeout;
  for (;;) {
    assert.equal(failures.length, 0, failures.join("; "));
    if (await check()) return;
    assert(Date.now() < deadline, `${label} timed out; see e2e/logs/data-path-*.log`);
    await delay(250);
  }
}
async function http(method: string, path: string, token: string, status: number, body?: unknown) {
  const response = await fetch(api + path, {
    method, headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, status, `${method} ${path}`);
  return status === 204 ? undefined : await response.json();
}
interface Project {
  id: string; ch: string; origin: string; session: string; kid: string; key: string;
  days: number; networkDays: number; user: string; password: string;
}
function mint(project: Project, signing = project) {
  const now = Math.floor(Date.now() / 1000);
  const payload = Buffer.from(JSON.stringify({ kid: signing.kid, project: project.ch, origin: project.origin,
    session_id: project.session, user: null, iat: now, exp: now + 3600 })).toString("base64url");
  const signed = `tmt1.${payload}`;
  return `${signed}.${createHmac("sha256", Buffer.from(signing.key, "base64url")).update(signed).digest("base64url")}`;
}
async function query(project: Project, sql: string): Promise<any[]> {
  const response = await fetch(process.env.TURMERIC_CLICKHOUSE_URL!, {
    method: "POST", headers: { "X-ClickHouse-User": project.user, "X-ClickHouse-Key": project.password },
    body: `${sql} FORMAT JSONEachRow`, signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 200, "read-only ClickHouse query");
  const text = (await response.text()).trim();
  return text ? text.split("\n").map(line => JSON.parse(line)) : [];
}
async function batch(project: Project, token: string, status = 200) {
  const ts = new Date(Math.floor(Date.now() / 1000) * 1000).toISOString();
  const common = { uuid: randomUUID(), ts, distinct_id: "acceptance-anonymous", session_id: project.session };
  const response = await fetch(`${ingest}/_turmeric/e?t=${token}`, {
    method: "POST", headers: { Origin: project.origin, "Content-Type": "application/json" },
    body: JSON.stringify({ batch_id: randomUUID(), sent_at: ts, attempt: 1,
      sdk: { name: "turmeric-js", version: "0.1.0" },
      events: [{ ...common, event: "acceptance", properties: {} }],
      network: [{ ...common, uuid: randomUUID(), method: "GET", url: `${project.origin}/resource`,
        initiator: "fetch", start: 0, duration: 1, timing: {}, request_headers: {}, response_headers: {} }],
    }), signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, status, "ingest batch");
}
// Over ingest's raw body limit, so it arrives only if the SDK splits it.
function largeBatch(project: Project, sessionId: string, count: number) {
  const ts = new Date(Math.floor(Date.now() / 1000) * 1000).toISOString();
  const common = () => ({ uuid: randomUUID(), ts, distinct_id: "acceptance-anonymous", session_id: sessionId });
  return { batch_id: randomUUID(), sent_at: ts, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: Array.from({ length: count }, () => ({ ...common(), event: "acceptance",
      properties: { payload: randomBytes(3900).toString("base64") } })),
    network: [{ ...common(), method: "GET", url: `${project.origin}/resource`, initiator: "fetch" as const,
      start: 0, duration: 1, timing: {}, request_headers: {}, response_headers: {} }],
  };
}
async function sdkDelivery(project: Project, gzip: boolean) {
  const session = randomUUID();
  const large = largeBatch(project, session, 120);
  const size = Buffer.byteLength(JSON.stringify(large));
  assert(size >= 620000 && size <= 700000, `large batch is ${size} bytes`);
  const statuses: number[] = [];
  const outbox = createMemoryOutbox();
  await createTransport({
    ingestUrl: ingest, token: mint({ ...project, session }), origin: project.origin, outbox, gzip,
    fetch: async (url, init) => {
      const response = await fetch(url, { ...init, signal: AbortSignal.timeout(5000),
        headers: { ...init.headers as Record<string, string>, Origin: project.origin } });
      statuses.push(response.status);
      return response;
    },
  }).send(large);
  assert(statuses.length >= 2, `SDK posts with gzip ${gzip}: ${statuses}`);
  assert.deepEqual(statuses, statuses.map(() => 200), `SDK ingest statuses with gzip ${gzip}`);
  assert.deepEqual(await outbox.pending(), []);
  await until(async () => {
    const [row] = await query(project, `SELECT toUInt32(count()) AS rows, toUInt32(uniqExact(uuid)) AS uuids FROM turmeric.events WHERE session_id = '${session}'`);
    return row.rows === 120 && row.uuids === 120;
  }, 30000, `SDK split delivery with gzip ${gzip}`);
}
try {
  cli("migrate");
  const slug = `acceptance-${suffix}`;
  const org = field(cli("bootstrap", "org", "create", "--slug", slug), "org_id");
  const platform = field(cli("bootstrap", "api-token", "create", "--org", slug, "--actor", "platform",
    "--scopes", "projects:read,projects:write,definition:read,definition:write", "--role", "owner"), "token");
  start("api");
  start("ingest");
  for (const base of [api, ingest]) {
    await until(async () => {
      try { return (await fetch(`${base}/healthz`, { signal: AbortSignal.timeout(1000) })).ok; }
      catch { return false; }
    }, 60000, "HTTP readiness");
  }
  const projects: Project[] = [];
  for (const [label, days, networkDays] of [["a", 7, 2], ["b", 11, 5]] as const) {
    const ch = `acceptance-${label}-${suffix}`;
    const origin = `https://${label}.acceptance.test`;
    const made = await http("POST", `/api/v1/orgs/${org}/projects`, platform, 201, {
      slug: label, name: label, ch_project_id: ch, origins: [origin],
      settings: { retention_days: days, network_retention_days: networkDays },
    });
    const id = made.project.id;
    const credential = await http("POST", `/api/v1/projects/${id}/edge-credentials`, platform, 201, { name: "acceptance" });
    const response = await fetch(`${api}/api/v1/edge/config`, {
      headers: { Authorization: `Bearer ${credential.secret}`, "X-Turmeric-Project": id },
    });
    assert.equal(response.status, 200);
    const edge = await response.json();
    assert.equal(edge.project, ch);
    assert.deepEqual(edge.allowed_origins, [origin]);
    projects.push({ id, ch, origin, session: randomUUID(), kid: edge.signing_key.kid,
      key: edge.signing_key.key, days, networkDays, user: "", password: "" });
  }
  const [a, b] = projects as [Project, Project];
  assert.notEqual(a.key, b.key);
  const credentials = cli("bootstrap", "clickhouse-sync").split(/^project_id=/m).slice(1);
  for (const project of projects) {
    const block = credentials.find(block => block.startsWith(`${project.id}\n`));
    assert(block, "project read-only credentials provisioned");
    project.user = field(block, "clickhouse_user");
    project.password = field(block, "clickhouse_password");
  }
  start("worker");
  await batch(a, mint(a, b), 401);
  for (const project of projects) await batch(project, mint(project));
  for (const project of projects) {
    for (const [table, days] of [["events", project.days], ["network", project.networkDays]] as const) {
      await until(async () => (await query(project, `SELECT uuid FROM turmeric.${table} WHERE session_id IN ('${a.session}', '${b.session}')`)).length === 1,
        30000, `${table} ingestion`);
      const rows = await query(project, `SELECT project_id, session_id, toInt32(dateDiff('second', ts, expire_at)) AS ttl FROM turmeric.${table} WHERE session_id IN ('${a.session}', '${b.session}')`);
      assert.deepEqual(rows, [{ project_id: project.ch, session_id: project.session, ttl: days * 86400 }]);
      const foreign = project === a ? b : a;
      assert.deepEqual(await query(project, `SELECT uuid FROM turmeric.${table} WHERE project_id = '${foreign.ch}'`), []);
    }
  }
  for (const gzip of [false, true]) await sdkDelivery(a, gzip);
  const name = `virtual-${suffix}`;
  const definition = { matchers: [{ event: "acceptance", filters: [] }] };
  // A fresh name creates the definition (201). A precondition would fail on an
  // absent resource, so this PUT sends none.
  await http("PUT", `/api/v1/projects/${a.id}/definitions/virtual-events/${name}`, platform, 201, { definition, rows: {} });
  // Mutation occurs after the worker is live: exercise its scheduled poll, not startup backfill.
  await until(async () => (await query(a, `SELECT name FROM turmeric.virtual_events FINAL WHERE name = '${name}' AND deleted = 0`)).length === 1,
    65000, "virtual-event poll (60s plus query/scheduling allowance)");
  const mirrored = await query(a, `SELECT project_id, name, definition, deleted FROM turmeric.virtual_events FINAL WHERE name = '${name}'`);
  assert.equal(mirrored.length, 1);
  assert.equal(mirrored[0].project_id, a.ch);
  assert.equal(mirrored[0].name, name);
  assert.equal(mirrored[0].deleted, 0);
  assert.deepEqual(JSON.parse(mirrored[0].definition), definition);
  assert.deepEqual(await query(b, `SELECT name FROM turmeric.virtual_events FINAL WHERE name = '${name}'`), []);
  assert.deepEqual(await query(b, `SELECT name FROM turmeric.virtual_events FINAL WHERE project_id = '${a.ch}'`), []);
  console.log("data-path acceptance passed: HTTP projects, isolated batches, cross-signature 401, event/network retention, SDK split delivery, virtual-event mirror");
} finally {
  await Promise.all(children.map(async child => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise<void>(done => child.once("exit", () => done()));
    child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
    await exited;
    clearTimeout(timer);
  }));
  rmSync(dir, { recursive: true, force: true });
}
