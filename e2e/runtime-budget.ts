import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { mkdirSync, readdirSync, readFileSync, writeFileSync, openSync, closeSync } from "node:fs";
import { resolve } from "node:path";
import { connect } from "node:net";
import { randomUUID } from "node:crypto";
import { cpus, release } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { messages } from "./metrics";
import budgets from "./budgets.json";
import type { Server } from "bun";

interface StreamInfo {
  raw: Record<string, unknown>;
  config: { num_replicas: number };
  cluster: { leader: string; replicas: { current: boolean; offline: boolean }[] };
  state: { messages: number; subjects: Record<string, number> };
}
interface StoredMessage { message: { data: string; hdrs: string; seq: number } }
interface ExportEvidence { metrics: number; traces: number; cacheHit: number; cacheMiss: number }
interface CpuStatSnapshot { path: string; fields?: Record<string, number>; error?: string }
interface CpuStatEvidence { path: string; error?: string; before?: Record<string, number>; after?: Record<string, number>; delta?: Record<string, number> }
interface StallEvent { startedAtMs: number; endedAtMs: number; stallMs: number }
interface RequestSample { batchId: string; latencyMs: number; startedAtMs: number; headersAtMs: number; endedAtMs: number; headersMs: number; bodyMs: number }
type RequestAttribution = "cpu-throttled" | "scheduler-stall" | "client-event-loop" | "server-prepare" | "server-publish" | "server-validate" | "unexplained";
interface ServerTiming { validateUs?: number; prepareUs?: number; publishUs?: number; fingerprintUs?: number; lockWaitUs?: number; lockedUs?: number }
interface SlowRequest extends RequestSample { attribution: RequestAttribution; stalls: StallEvent[]; clientStalls: StallEvent[]; server?: ServerTiming; residualMs: number }
interface BurstEvidence {
  startedAt: string;
  endedAt: string;
  durationMs: number;
  cpuStat: CpuStatEvidence;
  cpuSeconds: Record<string, number>;
  natsCpuSeconds: number[];
  loadCpuSeconds: number;
  probeCpuSeconds: number;
  throttled: boolean;
  affinity: { roles: Record<string, string | null>; nats: (string | null)[]; load: string | null; probe: string | null };
  probe: { log: string; stalls: StallEvent[]; errors: string[] };
  servicesCpuSeconds: Record<string, number>;
  clientStalls: StallEvent[];
  receiver: { parseStalls: StallEvent[]; parseMs: number; parseMaxMs: number };
  slowRequests: SlowRequest[];
  thresholds: { slowRequestMs: number; stallMs: number };
  throttlingAttributedSlowRequests: number;
  clientEventLoopSlowRequests: number;
  serverAttributedSlowRequests: number;
  unexplainedSlowRequests: number;
}
interface ModeEvidence {
  telemetry: boolean;
  rssMiB: Record<string, number>;
  idleSamples: Record<string, number[]>;
  exporters: Record<string, ExportEvidence>;
  warmup?: { session: string; mappedErrorRows: number; cache?: ExportEvidence };
  topology?: StreamInfo;
  after?: StreamInfo;
  throughput?: { batches: number; events: number; seconds: number; ingestCpuSeconds: number; eventsPerSecond: number; eventsPerCpuSecond: number; p99Ms: number; latenciesMs: number[] };
  burst?: BurstEvidence;
  channelProof: { channel: string; sequence: number; batchId: string; headers: string }[];
}
function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("expected object");
  return value as Record<string, unknown>;
}

function optionalCpuLimit(path: string): string | null {
  try { return readFileSync(path, "utf8").trim(); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT" || (error as NodeJS.ErrnoException).code === "ENOTDIR") return null;
    throw error;
  }
}

function processAffinity(pid: number): string | null {
  try { return /^Cpus_allowed_list:\s*(\S+)/m.exec(readFileSync(`/proc/${pid}/status`, "utf8"))?.[1] ?? null; }
  catch { return null; }
}

function cpuStatCandidates(): string[] {
  const paths: string[] = [];
  try {
    for (const line of readFileSync("/proc/self/cgroup", "utf8").split("\n")) {
      const path = /^0::(.+)$/.exec(line)?.[1];
      if (path && path !== "/") paths.push(`/sys/fs/cgroup${path}/cpu.stat`);
    }
  } catch { /* the namespace-root path is still attempted */ }
  paths.push("/sys/fs/cgroup/cpu.stat");
  return [...new Set(paths)];
}

function cpuStatSnapshot(): CpuStatSnapshot {
  const attempts: string[] = [];
  for (const path of cpuStatCandidates()) {
    try {
      const fields: Record<string, number> = {};
      for (const line of readFileSync(path, "utf8").split("\n")) {
        const [key, value] = line.trim().split(/\s+/);
        if (key && value !== undefined && Number.isFinite(Number(value))) fields[key] = Number(value);
      }
      if (Object.keys(fields).length) return { path, fields };
      attempts.push(`${path}: no numeric fields`);
    } catch (error) {
      attempts.push(`${path}: ${(error as Error).message}`);
    }
  }
  return { path: "/sys/fs/cgroup/cpu.stat", error: attempts.join("; ") };
}

function cpuStatEvidence(before: CpuStatSnapshot, after: CpuStatSnapshot): CpuStatEvidence {
  if (before.fields && after.fields) {
    const delta: Record<string, number> = {};
    for (const key of new Set([...Object.keys(before.fields), ...Object.keys(after.fields)])) {
      const from = before.fields[key], to = after.fields[key];
      if (from !== undefined && to !== undefined) delta[key] = to - from;
    }
    return { path: before.path, before: before.fields, after: after.fields, delta };
  }
  return { path: before.path, error: after.error ?? before.error ?? "cpu.stat unavailable" };
}

const root = resolve(import.meta.dir, "..");
const out = resolve(import.meta.dir, "benchmark-results/runtime");
mkdirSync(out, { recursive: true });
const binary = process.env.TURMERIC_BIN ?? resolve(root, process.env.CARGO_TARGET_DIR ?? "target", "release/turmeric");
const children: ChildProcess[] = [];
const report: { workload: typeof budgets.runtime; p99TargetMs: number; environment: object; modes: ModeEvidence[]; failover?: object; passed?: boolean; error?: string } = { workload: budgets.runtime, p99TargetMs: budgets.ingestP99MsTarget,
  environment: { kernel: release(), cpu: cpus()[0]?.model, logicalCpus: cpus().length, cpuAffinity: processAffinity(process.pid),
    cgroupCpuMax: optionalCpuLimit("/sys/fs/cgroup/cpu.max"),
    cgroupV1CpuQuotaUs: optionalCpuLimit("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
    cgroupV1CpuPeriodUs: optionalCpuLimit("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    build: "release", topology: "three local file-backed JetStream nodes; shared host/storage" }, modes: [] };
const assert = (ok: unknown, message: string) => { if (!ok) throw new Error(message); };
async function poll<T>(fn: () => Promise<T>, valid: (value: T) => boolean, timeoutMs = budgets.pollTimeoutMs): Promise<T> {
  const end = Date.now() + timeoutMs;
  let last: unknown;
  do { try { const value = await fn(); if (valid(value)) return value; last = value; } catch (e) { last = e; } await delay(100); } while (Date.now() < end);
  throw new Error(`poll timeout: ${JSON.stringify(last)}`);
}
function start(name: string, command: string, args: string[], env = process.env) {
  const fd = openSync(resolve(out, `${name}.log`), "w");
  const child = spawn(command, args, { env, stdio: ["ignore", fd, fd] });
  closeSync(fd); children.push(child); return child;
}
async function stop(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const { promise: exited, resolve: done } = Promise.withResolvers<void>();
  child.once("exit", () => done());
  child.kill("SIGTERM"); const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
  await exited; clearTimeout(timer);
}
function startClientProbe() {
  const stalls: StallEvent[] = [];
  let stopped = false;
  const task = (async () => {
    while (!stopped) {
      const startedAtMs = Date.now(), startedAt = performance.now();
      await delay(1);
      const stallMs = performance.now() - startedAt - 1;
      if (stallMs >= 10) stalls.push({ startedAtMs, endedAtMs: Date.now(), stallMs });
    }
  })();
  return { stalls, stop: async () => { stopped = true; await task; } };
}
function startProbe(name: string) {
  const log = resolve(out, `${name}.log`);
  const fd = openSync(log, "w");
  const child = spawn(process.execPath, [resolve(import.meta.dir, "stall-probe.ts")], { stdio: ["ignore", fd, fd] });
  closeSync(fd); children.push(child); return { child, log };
}
function readProbe(log: string): { stalls: StallEvent[]; errors: string[] } {
  const stalls: StallEvent[] = [], errors: string[] = [];
  for (const line of readFileSync(log, "utf8").split("\n")) {
    if (!line) continue;
    try {
      const value = JSON.parse(line) as Partial<StallEvent>;
      if (typeof value.startedAtMs === "number" && typeof value.endedAtMs === "number" && typeof value.stallMs === "number") stalls.push(value as StallEvent);
      else errors.push(line);
    } catch { errors.push(line); }
  }
  return { stalls, errors };
}
function readIngestTimings(log: string): Map<string, ServerTiming> {
  const timings = new Map<string, ServerTiming>();
  for (const line of readFileSync(log, "utf8").split("\n")) {
    if (!line.includes('"ingest.')) continue;
    try {
      const value: unknown = JSON.parse(line);
      if (!value || typeof value !== "object" || !("fields" in value)) continue;
      const fields = value.fields;
      if (!fields || typeof fields !== "object") continue;
      // Tracing JSON is a flat object; each field is type-checked below.
      const record = fields as Record<string, unknown>;
      const batchId = record.batch_id, event = record.event;
      if (typeof batchId !== "string" || typeof event !== "string") continue;
      const timing = timings.get(batchId) ?? {};
      const number = (key: string) => typeof record[key] === "number" ? record[key] as number : undefined;
      if (event === "ingest.timing") {
        timing.validateUs = number("validate_us") ?? timing.validateUs;
        timing.prepareUs = number("prepare_us") ?? timing.prepareUs;
        timing.publishUs = number("publish_us") ?? timing.publishUs;
      } else if (event === "ingest.prepare.timing") {
        timing.fingerprintUs = number("fingerprint_us") ?? timing.fingerprintUs;
        timing.lockWaitUs = number("lock_wait_us") ?? timing.lockWaitUs;
        timing.lockedUs = number("locked_us") ?? timing.lockedUs;
      } else continue;
      timings.set(batchId, timing);
    } catch { /* other JSON log lines are not timings */ }
  }
  return timings;
}
// Minimal NATS request/reply client. JetStream API responses, not HTTP 200,
// establish the retained channel contents and quorum topology.
async function jsRequest(port: number, subject: string, body: object = {}) {
    const { promise, resolve: done, reject } = Promise.withResolvers<Record<string, unknown>>();
    const socket = connect(port, "127.0.0.1");
    const inbox = `_INBOX.${randomUUID().replaceAll("-", "")}`;
    let data = Buffer.alloc(0);
    const timer = setTimeout(() => socket.destroy(new Error(`NATS timeout ${subject}`)), 5000);
    socket.on("connect", () => {
      const payload = JSON.stringify(body);
      socket.write(`CONNECT {"verbose":false}\r\nSUB ${inbox} 1\r\nUNSUB 1 1\r\nPUB ${subject} ${inbox} ${Buffer.byteLength(payload)}\r\n${payload}\r\n`);
    });
    socket.on("error", e => { clearTimeout(timer); reject(e); });
    socket.on("data", chunk => {
      data = Buffer.concat([data, chunk]);
      for (;;) {
        const end = data.indexOf("\r\n"); if (end < 0) return;
        const line = data.subarray(0, end).toString();
        if (line.startsWith("MSG ")) {
          // A filtered stream info is larger than one socket chunk. Wait for
          // the declared payload instead of parsing the first fragment.
          const size = Number(line.split(" ").at(-1));
          const payloadStart = end + 2;
          if (data.length < payloadStart + size) return;
          const result = object(JSON.parse(data.subarray(payloadStart, payloadStart + size).toString()));
          clearTimeout(timer); socket.end(); if (result.error) reject(new Error(JSON.stringify(result))); else done(result); return;
        }
        if (line === "PING") socket.write("PONG\r\n");
        data = data.subarray(end + 2);
      }
    });
    return promise;
}
async function info(port = 4322): Promise<StreamInfo> {
  // Subject counts are omitted unless the request names a filter. `>` is
  // every subject; the reply is larger than one socket read, which jsRequest
  // waits out. The server also omits `subjects` when no subject matches the
  // filter, and an empty stream has none (topology runs before the first
  // publish), so a missing map is zero subjects there. A non-empty stream
  // reporting none means the filter was dropped from the request.
  const value = await jsRequest(port, "$JS.API.STREAM.INFO.TURMERIC_INGEST", { subjects_filter: ">" });
  const config = object(value.config), cluster = object(value.cluster), state = object(value.state);
  if (typeof config.num_replicas !== "number" || typeof cluster.leader !== "string" || !Array.isArray(cluster.replicas) || typeof state.messages !== "number") throw new Error("invalid stream info");
  if (state.subjects === undefined && state.messages > 0) throw new Error("stream info omitted subject counts");
  const subjects = object(state.subjects ?? {});
  const subjectCounts: Record<string, number> = {};
  for (const [subject, count] of Object.entries(subjects)) {
    if (typeof count !== "number") throw new Error("invalid stream subject count");
    subjectCounts[subject] = count;
  }
  const replicas = cluster.replicas.map(value => { const r = object(value); return { current: r.current === true, offline: r.offline === true }; });
  return { raw: value, config: { num_replicas: config.num_replicas }, cluster: { leader: cluster.leader, replicas }, state: { messages: state.messages, subjects: subjectCounts } };
}
async function stored(port: number, query: object): Promise<StoredMessage> {
  const value = await jsRequest(port, "$JS.API.STREAM.MSG.GET.TURMERIC_INGEST", query);
  const m = object(value.message);
  if (typeof m.data !== "string" || typeof m.hdrs !== "string" || typeof m.seq !== "number") throw new Error("invalid stored message");
  return { message: { data: m.data, hdrs: m.hdrs, seq: m.seq } };
}
async function topology(port = 4322) {
  return poll(() => info(port), i => i.config.num_replicas === 3 && i.cluster.replicas.length === 2 && i.cluster.replicas.every(r => r.current && !r.offline));
}
const sql = async (query: string) => {
  const response = await fetch(process.env.TURMERIC_CLICKHOUSE_URL!, { method: "POST", body: query });
  assert(response.ok, await response.clone().text()); return response.text();
};
const rss = (pid: number) => Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/^VmRSS:\s+(\d+)/m)![1]) / 1024;
const ticks = (pid: number) => { const f = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" "); return Number(f[11]) + Number(f[12]); };
function serviceCpuTicks(): Record<string, number> {
  const totals: Record<string, number> = {};
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    try {
      const comm = readFileSync(`/proc/${entry}/comm`, "utf8").trim();
      if (comm === "clickhouse" || comm === "postgres" || comm === "minio" || comm === "nats-server") {
        totals[comm] = (totals[comm] ?? 0) + ticks(Number(entry));
      }
    } catch { /* process exited between readdir and read */ }
  }
  return totals;
}
const clockTicks = Number(execFileSync("getconf", ["CLK_TCK"], { encoding: "utf8" }));
const nats: ChildProcess[] = [];
let receiver: Server<undefined> | undefined;
try {
  assert(process.env.TURMERIC_CLICKHOUSE_URL && process.env.TURMERIC_S3_ENDPOINT, "real storage service environment required");
  for (let i = 0; i < 3; i++) {
    const store = resolve(out, `nats-${i}-${randomUUID()}`); mkdirSync(store, { recursive: true });
    const nodeConfig = resolve(out, `nats-${i}.conf`);
    writeFileSync(nodeConfig, JSON.stringify({ server_name: `budget-${i}`, host: "127.0.0.1", port: 4322 + i, http_port: 8322 + i,
      jetstream: { store_dir: store }, cluster: { name: "budget", host: "127.0.0.1", port: 6322 + i, advertise: `127.0.0.1:${6322 + i}`, pool_size: -1,
        routes: [0, 1, 2].filter(n => n !== i).map(n => `nats://127.0.0.1:${6322 + n}`) } }));
    nats.push(start(`nats-${i}`, "nats-server", ["-c", nodeConfig]));
  }
  await Promise.all([8322, 8323, 8324].map(port => poll(async () => (await fetch(`http://127.0.0.1:${port}/healthz?js-enabled-only=true`)).ok, Boolean)));
  await poll(() => jsRequest(4322, "$JS.API.INFO"), value => !value.error);
  const received: Record<string, { metrics: number; traces: number; cacheHit: number; cacheMiss: number }> = {};
  const receiverStalls: StallEvent[] = [];
  // The OTLP receiver shares Bun's event loop with the latency client. Parsing
  // a large export here would pause every in-flight request, so buffer it and
  // drain only outside the measured window. The parse timing is recorded then,
  // the same stall attribution the in-handler parse used to record.
  const exported: { signal: "metrics" | "traces"; body: Buffer }[] = [];
  function drain() {
    while (exported.length > 0) {
      const { signal, body } = exported.shift()!;
      const parseStartedAtMs = Date.now(), parseStarted = performance.now();
      for (const resource of messages(body, 1)) {
        const resourceMessage = messages(resource, 1)[0]!;
        let name = "";
        for (const attr of messages(resourceMessage, 1)) if (messages(attr, 1)[0]?.toString() === "service.name") name = messages(messages(attr, 2)[0]!, 1)[0]?.toString() ?? "";
        const row = received[name] ??= { metrics: 0, traces: 0, cacheHit: 0, cacheMiss: 0 }; row[signal]++;
        if (signal === "metrics") for (const scope of messages(resource, 2)) for (const metric of messages(scope, 2)) {
          if (messages(metric, 1)[0]?.toString() !== "turmeric.symbolicate.cache") continue;
          for (const sum of messages(metric, 7)) for (const point of messages(sum, 1)) {
            const value = messages(point, 6)[0];
            for (const attr of messages(point, 7)) {
              const label = messages(messages(attr, 2)[0]!, 1)[0]?.toString();
              if (label === "hit") row.cacheHit = Number(value?.readBigInt64LE() ?? 0);
              if (label === "miss") row.cacheMiss = Number(value?.readBigInt64LE() ?? 0);
            }
          }
        }
      }
      const parseMs = performance.now() - parseStarted;
      if (parseMs >= 10) receiverStalls.push({ startedAtMs: parseStartedAtMs, endedAtMs: Date.now(), stallMs: parseMs });
    }
  }
  receiver = Bun.serve({ hostname: "127.0.0.1", port: 4318, async fetch(req) {
    const body = Buffer.from(await req.arrayBuffer());
    const signal = new URL(req.url).pathname.endsWith("metrics") ? "metrics" : "traces";
    exported.push({ signal, body });
    return new Response(null, { status: 200, headers: { "content-type": "application/x-protobuf" } });
  } });
  // The project is a database row. A unique slug and ClickHouse id keep repeat
  // runs isolated; the NATS subject, sourcemap path and token claims all use it.
  const project = `runtime-${randomUUID()}`;
  const config = resolve(out, "runtime.toml");
  writeFileSync(config, readFileSync(resolve(import.meta.dir, "turmeric.e2e.toml"), "utf8")
    .replace('stream_replicas = 1', 'stream_replicas = 3')
    .replaceAll('8081', '8181').replaceAll('8082', '8182'));
  const baseEnv: NodeJS.ProcessEnv = { ...process.env, TURMERIC_NATS_URL: "nats://127.0.0.1:4322", TURMERIC_INGEST_TIMING: "1", OTEL_METRIC_EXPORT_INTERVAL: "100", OTEL_BSP_SCHEDULE_DELAY: "100" };
  for (const key of Object.keys(baseEnv)) if (key.startsWith("OTEL_EXPORTER_OTLP")) delete baseEnv[key];
  const cli = (...args: string[]) => execFileSync(binary, ["--config", config, ...args], { env: baseEnv, encoding: "utf8" });
  execFileSync(binary, ["--config", config, "migrate"], { env: baseEnv, stdio: "inherit" });
  cli("bootstrap", "org", "create", "--slug", project);
  cli("bootstrap", "project", "create", "--org", project, "--slug", project, "--name", project, "--ch-project-id", project, "--origin", "http://127.0.0.1:4173");
  const apiToken = /^token=(.+)$/m.exec(cli("bootstrap", "api-token", "create", "--org", project, "--actor", "platform", "--scopes", "sourcemaps:write", "--role", "owner"))?.[1];
  if (apiToken === undefined) throw new Error("bootstrap api-token create printed no token");
  for (const telemetry of [false, true]) {
    for (const key of Object.keys(received)) delete received[key];
    exported.length = 0;
    const mode: ModeEvidence = { telemetry, rssMiB: {}, idleSamples: {}, exporters: {}, channelProof: [] }; report.modes.push(mode);
    const env: NodeJS.ProcessEnv = { ...baseEnv };
    if (telemetry) env.OTEL_EXPORTER_OTLP_ENDPOINT = "http://127.0.0.1:4318";
    const roles: Record<string, ChildProcess> = {};
    roles.ingest = start(`${telemetry}-ingest`, binary, ["--config", config, "ingest"], env);
    await poll(async () => (await fetch("http://127.0.0.1:8181/healthz")).ok, Boolean);
    await topology();
    for (const role of ["worker", "api"]) roles[role] = start(`${telemetry}-${role}`, binary, ["--config", config, role], env);
    await Promise.all([8181, 8182].map(port => poll(async () => (await fetch(`http://127.0.0.1:${port}/healthz`)).ok, Boolean)));
    mode.topology = await topology();
    const session = randomUUID();
    const token = execFileSync(binary, ["--config", config, "token", "mint", "--project", project, "--origin", "http://127.0.0.1:4173", "--session-id", session], { env, encoding: "utf8" }).trim();
    const map = readFileSync(resolve(root, "crates/turmeric-symbolicate/tests/fixtures/a/app.js.map"));
    const upload = await fetch(`http://127.0.0.1:8182/api/v1/projects/${project}/releases/runtime/sourcemaps/assets%2Fapp.js.map`, { method: "PUT", headers: { Authorization: `Bearer ${apiToken}` }, body: map.toString() });
    assert(upload.status === 204, `map upload ${upload.status}`);
    const ids: string[] = [];
    const column = readFileSync(resolve(root, "crates/turmeric-symbolicate/tests/fixtures/a/app.js"), "utf8").indexOf("checkout") + 1;
    async function send(count: number): Promise<RequestSample> {
      const batch_id = randomUUID(); ids.push(batch_id); const ts = new Date().toISOString();
      const base = () => ({ uuid: randomUUID(), ts, session_id: session, distinct_id: "synthetic-runtime" });
      const body = JSON.stringify({ batch_id, sent_at: ts, attempt: 1, sdk: { name: "runtime-budget", version: "1" },
        events: Array.from({ length: count }, () => ({ ...base(), event: "runtime-budget", properties: {} })),
        errors: [{ ...base(), kind: "exception", type: "TypeError", message: "synthetic", args: [], release: "runtime", url: "https://app.test/", stack: [{ url: "https://app.test/assets/app.js", function: "checkout", line: 1, column }] }] });
      const startedAtMs = Date.now(), start = performance.now();
      const response = await fetch(`http://127.0.0.1:8181/_turmeric/e?t=${encodeURIComponent(token)}`, { method: "POST", headers: { Origin: "http://127.0.0.1:4173", "content-type": "application/json" }, body });
      const headersAtMs = Date.now(), headersMs = performance.now() - start;
      await response.text(); assert(response.status === 200, `ingest ${response.status}`);
      const latencyMs = performance.now() - start;
      return { batchId: batch_id, latencyMs, startedAtMs, headersAtMs, endedAtMs: Date.now(), headersMs, bodyMs: latencyMs - headersMs };
    }
    for (let i = 0; i < budgets.runtime.warmBatches; i++) await send(1);
    const mapped = await poll(() => sql(`SELECT count() FROM turmeric.errors WHERE session_id='${session}' AND symbolicated_stack LIKE '%"original":{%'`), value => Number(value) === budgets.runtime.warmBatches, budgets.drainTimeoutMs);
    mode.warmup = { session, mappedErrorRows: Number(mapped) };
    // A cache hit has no second storage GET. The exported hit/miss counters
    // prove the shared worker cache in telemetry-on mode; off uses the same path.
    if (telemetry) await poll(async () => { drain(); return received["turmeric-worker"]; }, row => (row?.cacheHit ?? 0) > 0 && (row?.cacheMiss ?? 0) > 0);
    if (telemetry) mode.warmup.cache = structuredClone(received["turmeric-worker"]!);
    const clientProbe = startClientProbe();
    const probe = startProbe(`${telemetry}-stall-probe`);
    const before = await info();
    const cpuStatBefore = cpuStatSnapshot();
    const cpuBefore: Record<string, number> = {};
    for (const [role, child] of Object.entries(roles)) cpuBefore[role] = ticks(child.pid!);
    const natsCpuBefore = nats.map(child => ticks(child.pid!));
    const loadCpuBefore = ticks(process.pid);
    const servicesCpuBefore = serviceCpuTicks();
    const probeCpuBefore = ticks(probe.child.pid!);
    const startedAtMs = Date.now(), started = performance.now();
    const requests: RequestSample[] = []; let next = 0;
    await Promise.all(Array.from({ length: budgets.runtime.concurrency }, async () => { while (next++ < budgets.runtime.batches) requests.push(await send(budgets.runtime.eventsPerBatch)); }));
    const endedAtMs = Date.now();
    const seconds = (performance.now() - started) / 1000;
    await clientProbe.stop();
    const clientStalls = clientProbe.stalls.filter(stall => stall.startedAtMs <= endedAtMs && stall.endedAtMs >= startedAtMs);
    const timings = readIngestTimings(resolve(out, `${telemetry}-ingest.log`));
    const receiverDuringBurst = receiverStalls.filter(stall => stall.startedAtMs <= endedAtMs && stall.endedAtMs >= startedAtMs);
    const cpuStat = cpuStatEvidence(cpuStatBefore, cpuStatSnapshot());
    const roleCpuSeconds: Record<string, number> = {};
    for (const [role, child] of Object.entries(roles)) roleCpuSeconds[role] = (ticks(child.pid!) - cpuBefore[role]!) / clockTicks;
    const natsCpuSeconds = nats.map((child, i) => (ticks(child.pid!) - natsCpuBefore[i]!) / clockTicks);
    const servicesCpuSeconds: Record<string, number> = {};
    const servicesCpuAfter = serviceCpuTicks();
    for (const name of ["clickhouse", "postgres", "minio"]) servicesCpuSeconds[name] = ((servicesCpuAfter[name] ?? 0) - (servicesCpuBefore[name] ?? 0)) / clockTicks;
    const nodeNatsSeconds = natsCpuSeconds.reduce((sum, seconds) => sum + seconds, 0);
    servicesCpuSeconds.nats = Math.max(0, ((servicesCpuAfter["nats-server"] ?? 0) - (servicesCpuBefore["nats-server"] ?? 0)) / clockTicks - nodeNatsSeconds);
    const loadCpuSeconds = (ticks(process.pid) - loadCpuBefore) / clockTicks;
    const probeCpuSeconds = (ticks(probe.child.pid!) - probeCpuBefore) / clockTicks;
    const probeAffinity = processAffinity(probe.child.pid!);
    // Let an in-flight 1 ms probe sleep wake and record its overshoot before
    // SIGTERM: a throttled process cannot take the signal while descheduled.
    await delay(500);
    await stop(probe.child);
    const probeEvidence = readProbe(probe.log);
    const throttled = (cpuStat.delta?.nr_throttled ?? 0) > 0;
    const slowRequests: SlowRequest[] = requests.filter(request => request.latencyMs >= 50).map(request => {
      const stalls = probeEvidence.stalls.filter(stall => stall.startedAtMs <= request.endedAtMs && stall.endedAtMs >= request.startedAtMs);
      const client = [...clientStalls, ...receiverDuringBurst].filter(stall => stall.startedAtMs <= request.endedAtMs && stall.endedAtMs >= request.startedAtMs);
      const server = timings.get(request.batchId);
      const serverMs = server ? ((server.validateUs ?? 0) + (server.prepareUs ?? 0) + (server.publishUs ?? 0)) / 1000 : 0;
      const clientMs = client.reduce((max, stall) => Math.max(max, stall.stallMs), 0);
      const residualMs = Math.max(0, request.latencyMs - serverMs - clientMs);
      const prepareUs = server?.prepareUs ?? 0, publishUs = server?.publishUs ?? 0, validateUs = server?.validateUs ?? 0;
      const serverAttribution: RequestAttribution = publishUs >= prepareUs && publishUs >= validateUs ? "server-publish" : prepareUs >= validateUs ? "server-prepare" : "server-validate";
      const attribution: RequestAttribution = stalls.length ? (throttled ? "cpu-throttled" : "scheduler-stall")
        : serverMs >= 20 && serverMs + clientMs >= request.latencyMs / 2 ? serverAttribution
        : client.length ? "client-event-loop"
        : "unexplained";
      return { ...request, attribution, stalls, clientStalls: client, server, residualMs };
    });
    const latencies = requests.map(request => request.latencyMs).sort((a, b) => a - b);
    const cpuSeconds = roleCpuSeconds.ingest!;
    const affinity = {
      roles: Object.fromEntries(Object.entries(roles).map(([role, child]) => [role, processAffinity(child.pid!)])),
      nats: nats.map(child => processAffinity(child.pid!)),
      load: processAffinity(process.pid),
      probe: probeAffinity,
    };
    const receiverParseMs = receiverDuringBurst.reduce((sum, stall) => sum + stall.stallMs, 0);
    const receiverParseMaxMs = receiverDuringBurst.reduce((max, stall) => Math.max(max, stall.stallMs), 0);
    mode.burst = { startedAt: new Date(startedAtMs).toISOString(), endedAt: new Date(endedAtMs).toISOString(), durationMs: endedAtMs - startedAtMs,
      thresholds: { slowRequestMs: 50, stallMs: 50 },
      cpuStat, cpuSeconds: roleCpuSeconds, natsCpuSeconds, servicesCpuSeconds, loadCpuSeconds, probeCpuSeconds, throttled,
      affinity, probe: { log: probe.log.slice(out.length + 1), stalls: probeEvidence.stalls, errors: probeEvidence.errors },
      clientStalls, receiver: { parseStalls: receiverDuringBurst, parseMs: receiverParseMs, parseMaxMs: receiverParseMaxMs },
      slowRequests, throttlingAttributedSlowRequests: slowRequests.filter(request => request.attribution === "cpu-throttled").length,
      clientEventLoopSlowRequests: slowRequests.filter(request => request.attribution === "client-event-loop").length,
      serverAttributedSlowRequests: slowRequests.filter(request => request.attribution.startsWith("server-")).length,
      unexplainedSlowRequests: slowRequests.filter(request => request.attribution === "unexplained").length };
    mode.throughput = { batches: latencies.length, events: latencies.length * budgets.runtime.eventsPerBatch, seconds, ingestCpuSeconds: cpuSeconds,
      eventsPerSecond: latencies.length * budgets.runtime.eventsPerBatch / seconds, eventsPerCpuSecond: latencies.length * budgets.runtime.eventsPerBatch / cpuSeconds,
      p99Ms: latencies[Math.ceil(latencies.length * 0.99) - 1]!, latenciesMs: latencies };
    const after = await topology(); mode.after = after;
    // The legacy message-id probe stores a marker per channel while it runs.
    // Count only this project's channel subjects so the assertion still proves
    // two retained channels per acknowledged batch.
    const channelMessages = (i: StreamInfo) =>
      (i.state.subjects[`turmeric.ingest.${project}.events`] ?? 0) +
      (i.state.subjects[`turmeric.ingest.${project}.errors`] ?? 0);
    assert(channelMessages(after) - channelMessages(before) === budgets.runtime.batches * 2, "two retained channels per acknowledged batch");
    mode.channelProof = [];
    for (const channel of ["events", "errors"]) {
      const msg = await stored(4322, { last_by_subj: `turmeric.ingest.${project}.${channel}` });
      const payload = object(JSON.parse(Buffer.from(msg.message.data, "base64").toString()));
      if (typeof payload.batch_id !== "string") throw new Error("missing channel batch id");
      const headers = Buffer.from(msg.message.hdrs, "base64").toString();
      assert(ids.includes(payload.batch_id) && headers.includes(`${project}:${payload.batch_id}:${channel}:v2`), "channel dedupe id");
      mode.channelProof.push({ channel, sequence: msg.message.seq, batchId: payload.batch_id, headers });
    }
    await poll(() => sql(`SELECT count() FROM turmeric.errors WHERE session_id='${session}'`), value => Number(value) === ids.length, budgets.drainTimeoutMs);
    if (telemetry) await poll(async () => { drain(); return received; }, rows => ["turmeric-ingest", "turmeric-worker", "turmeric-api"].every(role => (rows[role]?.metrics ?? 0) > 0) && (rows["turmeric-worker"]?.traces ?? 0) > 0);
    for (let i = 0; i < budgets.runtime.idleSamples; i++) {
      await delay(budgets.runtime.idleSampleMs);
      for (const [role, child] of Object.entries(roles)) (mode.idleSamples[role] ??= []).push(rss(child.pid!));
    }
    drain();
    mode.exporters = structuredClone(received);
    for (const role of Object.keys(roles)) mode.rssMiB[role] = Math.max(...mode.idleSamples[role]!);
    await Promise.all(Object.values(roles).map(stop));
    const finalTimings = readIngestTimings(resolve(out, `${telemetry}-ingest.log`));
    for (const slow of mode.burst?.slowRequests ?? []) {
      const server = finalTimings.get(slow.batchId);
      if (server) slow.server = server;
    }
    if (!telemetry) { drain(); assert(Object.keys(received).length === 0, "telemetry-off must export nothing"); }
  }
  const original = await topology();
  const leaderIndex = Number(original.cluster.leader.replace("budget-", ""));
  const { promise: crashed, resolve: crashDone } = Promise.withResolvers<void>();
  children[leaderIndex]!.once("exit", () => crashDone());
  children[leaderIndex]!.kill("SIGKILL");
  await crashed;
  const survivorPort = 4322 + (leaderIndex + 1) % 3;
  const surviving = await poll(() => info(survivorPort), i => Boolean(i.cluster.leader) && i.cluster.leader !== original.cluster.leader);
  report.failover = { previousLeader: original.cluster.leader, surviving };
  for (const proof of report.modes.at(-1)!.channelProof) {
    const message = await stored(survivorPort, { seq: proof.sequence });
    assert(object(JSON.parse(Buffer.from(message.message.data, "base64").toString())).batch_id === proof.batchId, "acknowledged channel survives leader loss");
  }
  report.failover = { previousLeader: original.cluster.leader, surviving, acknowledgedChannelsReadable: true };
  for (const mode of report.modes) {
    assert(Object.values(mode.rssMiB).every(value => value < budgets.idleRoleRssMiB), "warmed idle RSS budget");
    assert(mode.throughput!.p99Ms <= budgets.ingestP99MsTarget, "p99 latency target");
  }
  report.passed = true;
} catch (error) { report.error = String(error); throw error; }
finally {
  writeFileSync(resolve(out, "report.json"), JSON.stringify(report, null, 2));
  receiver?.stop(true); await Promise.all(children.map(stop));
  console.log(JSON.stringify(report, null, 2));
}
