// Original item 93 acceptance against the real API, ingest and worker.
// Ten events land, the eleventh is 429 with exactly ten ClickHouse rows, replay
// is capped on its own, network bodies are stripped, every degradation warning
// is present in the response, the counter and the warning row, usage sums are
// exact, and the previous UTC day still accepts.
import assert from "node:assert/strict";
import { createHmac, randomUUID } from "node:crypto";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, writeFileSync, rmSync, openSync, closeSync, mkdirSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";

for (const name of [
  "TURMERIC_DATABASE_URL",
  "TURMERIC_NATS_URL",
  "TURMERIC_CLICKHOUSE_URL",
  "TURMERIC_S3_ENDPOINT",
  "TURMERIC_S3_BUCKET",
  "TURMERIC_S3_REGION",
  "TURMERIC_S3_ACCESS_KEY_ID",
  "TURMERIC_S3_SECRET_ACCESS_KEY",
]) {
  assert(process.env[name], `${name} is required; this acceptance never skips services`);
}
assert.equal(process.env.TURMERIC_REQUIRE_SERVICES, "1");
process.env.TURMERIC_REPLAY_KEKS ??= "e2e=AUqmfKqmjjmvOBRJ5fhvLMtS5kgBJjHVSbOXXPycSsA";
process.env.TURMERIC_REPLAY_ACTIVE_KID ??= "e2e";

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "..");
const binary = process.env.TURMERIC_BIN ?? resolve(root, process.env.CARGO_TARGET_DIR ?? "target", "debug/turmeric");
const dir = mkdtempSync(resolve(tmpdir(), "turmeric-quota-path-"));
const config = resolve(dir, "turmeric.toml");
const suffix = randomUUID();
const api = "http://127.0.0.1:18084";
const ingest = "http://127.0.0.1:18083";
const children: ChildProcess[] = [];
const failures: string[] = [];
mkdirSync(resolve(here, "logs"), { recursive: true });
writeFileSync(config, `
[control]
[nats]
stream_replicas = 1
[object_storage]
endpoint = ${JSON.stringify(process.env.TURMERIC_S3_ENDPOINT)}
bucket = ${JSON.stringify(process.env.TURMERIC_S3_BUCKET)}
region = ${JSON.stringify(process.env.TURMERIC_S3_REGION)}
path_style = true
[ingest]
listen = "127.0.0.1:18083"
[api]
listen = "127.0.0.1:18084"
`);

// The usage route reads through the project's ClickHouse reader (spec §10), so
// the API starts on an empty manifest and reloads it after the project's reader
// is provisioned below.
const readersPath = resolve(dir, "readers.json");
writeFileSync(readersPath, '{"version":2,"projects":{},"restricted":{}}\n', { mode: 0o600 });
process.env.TURMERIC_CLICKHOUSE_READERS = readersPath;

const cli = (...args: string[]) => execFileSync(binary, ["--config", config, ...args], { encoding: "utf8", timeout: 60000 });
function start(role: string) {
  const fd = openSync(resolve(here, "logs", `quota-path-${role}.log`), "w");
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
    assert(Date.now() < deadline, `${label} timed out; see e2e/logs/quota-path-*.log`);
    await delay(250);
  }
}
async function http(method: string, path: string, token: string, status: number, body?: unknown) {
  const response = await fetch(api + path, {
    method, headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(5000),
  });
  const text = await response.text();
  assert.equal(response.status, status, `${method} ${path}: ${text}`);
  if (status === 204 || text.length === 0) return undefined;
  return JSON.parse(text);
}
async function post(url: string, origin: string, body: unknown, status: number) {
  const response = await fetch(url, {
    method: "POST", headers: { Origin: origin, "Content-Type": "application/json" },
    body: JSON.stringify(body), signal: AbortSignal.timeout(5000),
  });
  const text = await response.text();
  assert.equal(response.status, status, `${url} ${status}: ${text}`);
  return text.length === 0 ? {} : JSON.parse(text);
}
async function admin(sql: string): Promise<any[]> {
  const response = await fetch(process.env.TURMERIC_CLICKHOUSE_URL!, {
    method: "POST", headers: { "X-ClickHouse-User": "default" },
    body: `${sql} FORMAT JSONEachRow`, signal: AbortSignal.timeout(5000),
  });
  const text = await response.text();
  assert.equal(response.status, 200, text);
  const trimmed = text.trim();
  return trimmed ? trimmed.split("\n").map(line => JSON.parse(line)) : [];
}

try {
  cli("migrate");
  const slug = `quota-${suffix.slice(0, 8)}`;
  const created = cli("bootstrap", "org", "create", "--slug", slug);
  const orgLine = created.split("\n").find(line => line.startsWith("org_id="));
  assert(orgLine, "missing org_id");
  const org = orgLine.slice("org_id=".length);
  const issued = cli("bootstrap", "api-token", "create", "--org", slug, "--actor", "platform",
    "--scopes", "projects:read,projects:write,metering:read,audit:read", "--role", "owner");
  const tokenLine = issued.split("\n").find(line => line.startsWith("token="));
  assert(tokenLine, "missing token");
  const platform = tokenLine.slice("token=".length);
  start("api");
  start("ingest");
  start("worker");
  for (const base of [api, ingest]) {
    await until(async () => {
      try { return (await fetch(`${base}/healthz`, { signal: AbortSignal.timeout(1000) })).ok; }
      catch { return false; }
    }, 60000, "HTTP readiness");
  }
  const ch = `quota-${suffix}`;
  const origin = "https://quota.acceptance.test";
  const receipt = new Date();
  if (receipt.getUTCHours() < 12) receipt.setUTCHours(12, 0, 0, 0);
  const today = receipt.toISOString().slice(0, 10);
  const yesterdayDate = new Date(receipt.getTime() - 24 * 3600 * 1000);
  const yesterday = yesterdayDate.toISOString().slice(0, 10);
  const tomorrow = new Date(Date.UTC(receipt.getUTCFullYear(), receipt.getUTCMonth(), receipt.getUTCDate() + 1)).toISOString().slice(0, 10);
  const sent = receipt.toISOString();
  const at = (when: Date) => when.toISOString();
  const made = await http("POST", `/api/v1/orgs/${org}/projects`, platform, 201, {
    slug: "quota", name: "Quota", ch_project_id: ch, origins: [origin],
    settings: {
      max_events_per_day: 10,
      max_replay_bytes_per_day: 1,
      max_network_body_bytes_per_day: 4,
      max_console_records_per_day: 0,
    },
  });
  const id = made.project.id;
  const synced = cli("bootstrap", "clickhouse-sync", "--rotate", "--project", ch).split(/^project_id=/m).slice(1);
  const block = synced[0];
  assert(block, "project read-only credentials provisioned");
  const password = block.split("\n").find(line => line.startsWith("clickhouse_password="));
  assert(password, "missing clickhouse_password");
  writeFileSync(
    readersPath,
    `${JSON.stringify({
      version: 2,
      projects: { [ch]: { password: password.slice("clickhouse_password=".length) } },
      restricted: {},
    })}\n`,
    { mode: 0o600 },
  );
  const credential = await http("POST", `/api/v1/projects/${id}/edge-credentials`, platform, 201, { name: "quota" });
  const edgeResponse = await fetch(`${api}/api/v1/edge/config`, {
    headers: { Authorization: `Bearer ${credential.secret}`, "X-Turmeric-Project": id },
  });
  assert.equal(edgeResponse.status, 200);
  const edge = await edgeResponse.json();
  const session = randomUUID();
  const now = Math.floor(Date.now() / 1000);
  const payload = Buffer.from(JSON.stringify({
    kid: edge.signing_key.kid, project: ch, origin, session_id: session, user: null, iat: now, exp: now + 3600,
  })).toString("base64url");
  const signed = `tmt1.${payload}`;
  const token = `${signed}.${createHmac("sha256", Buffer.from(edge.signing_key.key, "base64url")).update(signed).digest("base64url")}`;
  const record = (ts: string) => ({ uuid: randomUUID(), ts, distinct_id: "quota", session_id: session });
  const rows = async (table: string) => Number((await admin(`SELECT count() AS n FROM turmeric.${table} WHERE project_id = '${ch}'`))[0].n);
  const warningRows = async (batch: string, reason: string) => Number((await admin(
    `SELECT count() AS n FROM turmeric.ingestion_warnings WHERE project_id = '${ch}' AND batch_id = '${batch}' AND reason = '${reason}'`,
  ))[0].n);

  const accepted = randomUUID();
  const acceptedBody = await post(`${ingest}/_turmeric/e?t=${token}`, origin, {
    batch_id: accepted, sent_at: sent, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: Array.from({ length: 10 }, () => ({ ...record(at(receipt)), event: "click", properties: {} })),
  }, 200);
  assert.equal(acceptedBody.warnings, undefined, JSON.stringify(acceptedBody));
  await until(async () => await rows("events") === 10, 30000, "ten events");

  const rejected = randomUUID();
  const rejectedBody = await post(`${ingest}/_turmeric/e?t=${token}`, origin, {
    batch_id: rejected, sent_at: sent, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: [{ ...record(at(receipt)), event: "click", properties: {} }],
  }, 429);
  assert.equal(rejectedBody.error, "quota_exceeded");
  assert.deepEqual(rejectedBody.warnings, ["events_rejected"]);
  await delay(500);
  assert.equal(await rows("events"), 10);
  await until(async () => await warningRows(rejected, "events_rejected") === 1, 30000, "events warning row");

  const networkId = randomUUID();
  const networkBatch = randomUUID();
  const networkBody = await post(`${ingest}/_turmeric/e?t=${token}`, origin, {
    batch_id: networkBatch, sent_at: sent, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: [],
    network: [{
      ...record(at(receipt)), uuid: networkId, method: "POST", url: `${origin}/orders`,
      status: 201, initiator: "fetch", start: 0, duration: 1, timing: {},
      request_headers: {}, response_headers: {},
      request_body: { body: "abcdef", truncated: false, original_size: 6 },
    }],
  }, 200);
  assert.deepEqual(networkBody.warnings, ["network_bodies_removed"]);
  await until(async () => await rows("network") === 1, 30000, "network metadata");
  const stored = await admin(`SELECT request_body FROM turmeric.network WHERE project_id = '${ch}' AND uuid = '${networkId}'`);
  assert.equal(stored[0]?.request_body, "null");
  await until(async () => await warningRows(networkBatch, "network_bodies_removed") === 1, 30000, "network warning row");

  const consoleBatch = randomUUID();
  const consoleBody = await post(`${ingest}/_turmeric/e?t=${token}`, origin, {
    batch_id: consoleBatch, sent_at: sent, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: [],
    errors: [
      { ...record(at(receipt)), kind: "console", level: "error", count: 1, message: "console", type: "Error", stack: [], args: [], url: `${origin}/app.js`, release: "1" },
      { ...record(at(receipt)), kind: "exception", level: "error", count: 1, message: "exception", type: "Error", stack: [], args: [], url: `${origin}/app.js`, release: "1" },
    ],
  }, 200);
  assert.deepEqual(consoleBody.warnings, ["console_dropped"]);
  await until(async () => await rows("errors") === 1, 30000, "exception kept");
  const kinds = await admin(`SELECT kind FROM turmeric.errors WHERE project_id = '${ch}'`);
  assert.deepEqual(kinds.map(row => row.kind), ["exception"]);
  await until(async () => await warningRows(consoleBatch, "console_dropped") === 1, 30000, "console warning row");

  const chunk = randomUUID();
  const replayBody = await post(`${ingest}/_turmeric/r?t=${token}`, origin, {
    session_id: session, seq: 0, chunk_id: chunk, first_ts: at(receipt), last_ts: at(receipt),
    sent_at: sent, events: [{ type: 2, data: { source: 1 } }],
  }, 429);
  assert.equal(replayBody.error, "quota_exceeded");
  assert.deepEqual(replayBody.warnings, ["replay_disabled"]);
  await delay(500);
  assert.equal(await rows("replay_index"), 0);
  assert.equal(await rows("events"), 10);
  await until(async () => await warningRows(chunk, "replay_disabled") === 1, 30000, "replay warning row");

  // The previous UTC day still has room. Receipt stays inside the clock horizon.
  const prior = randomUUID();
  const priorBody = await post(`${ingest}/_turmeric/e?t=${token}`, origin, {
    batch_id: prior, sent_at: sent, attempt: 1,
    sdk: { name: "turmeric-js", version: "0.1.0" },
    events: [{ ...record(at(yesterdayDate)), event: "click", properties: {} }],
  }, 200);
  assert.equal(priorBody.warnings, undefined, JSON.stringify(priorBody));
  await until(async () => await rows("events") === 11, 30000, "previous day event");
  // ClickHouse commits base-table and materialized-view parts separately;
  // wait for sessions_mv to publish the prior-day row before asserting usage.
  await until(async () => Number((await admin(
    `SELECT sum(sessions) AS n FROM turmeric.usage_session_daily WHERE project_id = '${ch}' AND day = toDate('${yesterday}')`,
  ))[0]?.n) === 1, 30000, "previous day session");

  await admin("OPTIMIZE TABLE turmeric.usage_daily FINAL");
  // usage_session_daily is a view: it merges at read time and cannot be optimized.
  const usage = await http("GET", `/api/v1/projects/${id}/usage?from=${yesterday}&to=${tomorrow}`, platform, 200);
  assert.equal(usage.from, yesterday);
  assert.equal(usage.to, tomorrow);
  const yesterdayRow = usage.days.find((row: { day: string }) => row.day === yesterday);
  const todayRow = usage.days.find((row: { day: string }) => row.day === today);
  assert.ok(yesterdayRow, JSON.stringify(usage));
  assert.ok(todayRow, JSON.stringify(usage));
  assert.equal(yesterdayRow.events, 1, JSON.stringify(usage));
  assert.equal(yesterdayRow.sessions, 1, JSON.stringify(usage));
  assert.equal(todayRow.events, 10, JSON.stringify(usage));
  assert.equal(todayRow.network_records, 1, JSON.stringify(usage));
  assert.equal(todayRow.network_body_bytes, 0, JSON.stringify(usage));
  assert.equal(todayRow.errors, 1, JSON.stringify(usage));
  assert.equal(todayRow.console_records, 0, JSON.stringify(usage));
  assert.equal(todayRow.replay_bytes_stored, 0, JSON.stringify(usage));
  assert.equal(todayRow.sessions, 0, JSON.stringify(usage));
  const audit = await http("GET", `/api/v1/orgs/${org}/audit?project=${id}`, platform, 200);
  assert.equal(audit.some((row: { action: string }) => row.action === "project.create"), true);
  console.log("quota acceptance passed: ten events, 429, stripped bodies, warning sinks, usage sums, day reset");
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
