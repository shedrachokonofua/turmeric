#!/usr/bin/env bun
// The rust-test job: `cargo test --workspace --locked`, run as one compile and
// then the test executables spread over N complete, independent service stacks
// (Postgres, NATS, ClickHouse, MinIO on their own ports and data directories)
// started inside the job from the CI image's binaries.
//
// Why this is isolated by construction: every service address the tests use
// comes from TURMERIC_* environment variables, and the tests that mutate shared
// service state (the ClickHouse quota and users, the NATS stream) rely on Cargo
// running binaries one at a time. Here each stack runs its executables one at a
// time, and no two stacks share a service, so nothing a binary does can reach
// another stack's data.
//
// Coverage equals `cargo test --workspace --locked`:
//   * every test target Cargo would run (lib, bin, integration test targets of
//     every workspace member) is taken from `cargo metadata`, and the build must
//     produce exactly that set of executables, or the job fails;
//   * every one of them is scheduled and must report a result, or the job fails;
//   * doctests run through `cargo test --doc --workspace`, as the last unit.
// A target added to the workspace later is picked up with no change here; it
// only lacks a duration estimate and so runs early.
//
// Scheduling: stacks pull the next executable from one queue ordered by
// estimated duration (ci/rust-test-weights.json, seconds), longest first. A
// stale estimate only changes the order, never what runs.
//
// Usage: bun ci/rust-test.ts            (settings below are environment knobs)
//   RUST_TEST_STACKS       stacks (default 4)
//   RUST_TEST_THREADS_PER_STACK  libtest threads per executable (default 4)
//   RUST_TEST_KEEP_GOING=1 keep running after a failure (default: stop
//                          dispatching new executables, finish running ones)
//   RUST_TEST_UNIT_TIMEOUT per-executable timeout in seconds (default 1500)
//   RUST_TEST_ONLY         comma list of substrings: run only matching units
//                          (diagnostics only; the coverage check is skipped
//                          for the units that were filtered out)
//   RUST_TEST_OUT          output directory (default rust-test-results)
import { spawn, spawnSync, type Subprocess } from "bun";
import {
  appendFileSync,
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";

const env = process.env;
const ROOT = process.cwd();
const OUT = resolve(env.RUST_TEST_OUT ?? "rust-test-results");
const STACKS = Number(env.RUST_TEST_STACKS ?? 4);
const THREADS = Number(env.RUST_TEST_THREADS_PER_STACK ?? 4);
const KEEP_GOING = env.RUST_TEST_KEEP_GOING === "1";
const UNIT_TIMEOUT_S = Number(env.RUST_TEST_UNIT_TIMEOUT ?? 1500);
const ONLY = (env.RUST_TEST_ONLY ?? "").split(",").map((s) => s.trim()).filter(Boolean);
const STACK_ROOT = env.RUST_TEST_STACK_ROOT ?? "/tmp";
const WEIGHTS_FILE = join(dirname(new URL(import.meta.url).pathname), "rust-test-weights.json");
// Per-stack ClickHouse memory cap: the server refuses work above it instead of
// letting the kernel OOM-kill the job.
const CH_MEMORY_BYTES = Number(env.RUST_TEST_CLICKHOUSE_MEMORY_BYTES ?? 3_200_000_000);

const t0 = Date.now();
const secs = () => ((Date.now() - t0) / 1000).toFixed(1);
const log = (message: string) => console.log(`[${secs()}s] ${message}`);

export type Unit = { id: string; exe: string; cwd: string; weight: number; doc?: boolean };
type Result = {
  id: string;
  stack: number;
  seconds: number;
  exit: number | null;
  timedOut: boolean;
  passed: string[];
  failed: string[];
  ignored: string[];
  counts: { passed: number; failed: number; ignored: number };
  log: string;
};

// ---------------------------------------------------------------- planning

/** Longest-first order; units without an estimate count as the slowest known. */
export function order(units: Unit[]): Unit[] {
  return [...units].sort((a, b) => b.weight - a.weight || a.id.localeCompare(b.id));
}

type MetadataTarget = { name: string; kind: string[]; src_path: string; test: boolean };
type Metadata = {
  workspace_members: string[];
  packages: { id: string; name: string; targets: MetadataTarget[] }[];
};
type Artifact = {
  reason: string;
  executable?: string | null;
  manifest_path: string;
  profile?: { test?: boolean };
  target: { name: string; kind: string[]; src_path: string };
};

/** Test targets `cargo test` runs, from `cargo metadata`: libs and bins with
 * `test = true` and every integration test target. Keyed by source path. */
export function expectedTargets(metadata: Metadata): Map<string, string> {
  const wanted = new Map<string, string>();
  const members = new Set(metadata.workspace_members);
  for (const pkg of metadata.packages) {
    if (!members.has(pkg.id)) continue;
    for (const target of pkg.targets) {
      const kinds = target.kind;
      if (kinds.includes("custom-build") || kinds.includes("example") || kinds.includes("bench")) continue;
      if (!target.test) continue;
      wanted.set(target.src_path, unitId(pkg.name, kinds, target.name));
    }
  }
  return wanted;
}

export function unitId(pkg: string, kinds: string[], name: string): string {
  const kind = kinds.includes("test") ? "test" : kinds.includes("bin") ? "bin" : "lib";
  return kind === "lib" ? `${pkg}:lib` : `${pkg}:${kind}:${name}`;
}

async function build(): Promise<{ units: Unit[]; missing: string[] }> {
  log("cargo metadata");
  const meta = spawnSync(["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"], {
    cwd: ROOT,
    stderr: "inherit",
    env,
  });
  if (meta.exitCode !== 0) throw new Error(`cargo metadata exited ${meta.exitCode}`);
  const wanted = expectedTargets(JSON.parse(meta.stdout.toString()) as Metadata);
  const weights: Record<string, number> = existsSync(WEIGHTS_FILE)
    ? JSON.parse(readFileSync(WEIGHTS_FILE, "utf8"))
    : {};
  const slowest = Math.max(1, ...Object.values(weights));

  log("cargo test --workspace --locked --no-run");
  const cargo = spawn(
    ["cargo", "test", "--workspace", "--locked", "--no-run", "--message-format=json-render-diagnostics"],
    { cwd: ROOT, stdout: "pipe", stderr: "inherit", env },
  );
  // Test executables Cargo built, by source path. Bins are also built without
  // the test profile for CARGO_BIN_EXE; only the test-profile artifact counts.
  const built = new Map<string, { exe: string; cwd: string }>();
  const take = (line: string) => {
    if (!line.startsWith("{")) return;
    let message: Artifact;
    try {
      message = JSON.parse(line) as Artifact;
    } catch {
      return;
    }
    if (message.reason !== "compiler-artifact" || !message.profile?.test || !message.executable) return;
    const kinds = message.target.kind;
    if (kinds.includes("example") || kinds.includes("bench")) return;
    built.set(message.target.src_path, { exe: message.executable, cwd: dirname(message.manifest_path) });
  };
  const decoder = new TextDecoder();
  let buffer = "";
  for await (const chunk of cargo.stdout as unknown as AsyncIterable<Uint8Array>) {
    buffer += decoder.decode(chunk, { stream: true });
    let newline = buffer.indexOf("\n");
    while (newline >= 0) {
      take(buffer.slice(0, newline));
      buffer = buffer.slice(newline + 1);
      newline = buffer.indexOf("\n");
    }
  }
  take(buffer);
  if ((await cargo.exited) !== 0) throw new Error("cargo test --no-run failed");

  // The built set must equal the set `cargo metadata` says `cargo test` runs.
  const missing: string[] = [];
  const units: Unit[] = [];
  for (const [src, id] of wanted) {
    const artifact = built.get(src);
    if (!artifact) {
      missing.push(id);
      continue;
    }
    units.push({ id, exe: artifact.exe, cwd: artifact.cwd, weight: weights[id] ?? slowest });
  }
  for (const src of built.keys()) {
    if (!wanted.has(src)) missing.push(`built but not a workspace test target: ${src}`);
  }
  units.push({ id: "doctests", exe: "cargo", cwd: ROOT, weight: weights.doctests ?? slowest, doc: true });
  return { units, missing };
}

// ---------------------------------------------------------------- services

type Ports = {
  pg: number;
  nats: number;
  natsMonitor: number;
  chHttp: number;
  chTcp: number;
  chInterserver: number;
  chMysql: number;
  chPostgres: number;
  minio: number;
  minioConsole: number;
};

type Stack = {
  index: number;
  dir: string;
  ports: Ports;
  env: Record<string, string>;
  procs: { name: string; proc: Subprocess; log: string }[];
};

// 20000+: below the kernel's ephemeral range (32768+) that the tests' private
// servers draw from, and clear of the default service ports.
export function portsFor(index: number): Ports {
  const base = 20000 + index * 100;
  return {
    pg: base,
    nats: base + 1,
    natsMonitor: base + 2,
    chHttp: base + 3,
    chTcp: base + 4,
    chInterserver: base + 5,
    chMysql: base + 6,
    chPostgres: base + 7,
    minio: base + 8,
    minioConsole: base + 9,
  };
}

function stackEnv(ports: Ports): Record<string, string> {
  return {
    TURMERIC_DATABASE_URL: `postgres://turmeric@127.0.0.1:${ports.pg}/turmeric`,
    TURMERIC_NATS_URL: `nats://127.0.0.1:${ports.nats}`,
    TURMERIC_CLICKHOUSE_URL: `http://127.0.0.1:${ports.chHttp}`,
    TURMERIC_CLICKHOUSE_NATIVE_PORT: String(ports.chTcp),
    TURMERIC_S3_ENDPOINT: `http://127.0.0.1:${ports.minio}`,
    TURMERIC_S3_BUCKET: "turmeric-ci",
    TURMERIC_S3_REGION: "us-east-1",
    TURMERIC_S3_ACCESS_KEY_ID: "minio",
    TURMERIC_S3_SECRET_ACCESS_KEY: "minio-secret",
    TURMERIC_REQUIRE_SERVICES: "1",
    // The container sees the host's CPUs; every runtime sizes its pools from
    // that unless told otherwise.
    RUST_TEST_THREADS: String(THREADS),
    TOKIO_WORKER_THREADS: "2",
    RAYON_NUM_THREADS: "2",
  };
}

const sleep = Bun.sleep;

async function waitFor(what: string, check: () => Promise<boolean>, seconds: number, logFile: string) {
  const deadline = Date.now() + seconds * 1000;
  while (Date.now() < deadline) {
    if (await check().catch(() => false)) return;
    await sleep(200);
  }
  const tail = existsSync(logFile) ? readFileSync(logFile, "utf8").split("\n").slice(-40).join("\n") : "(no log)";
  throw new Error(`${what} not ready after ${seconds}s; ${logFile}:\n${tail}`);
}

const ok = (url: string) => async () => (await fetch(url)).ok;

function exec(cmd: string[], logFile: string, extraEnv: Record<string, string> = {}): Promise<number> {
  const proc = spawn(["sh", "-c", 'log=$1; shift; exec "$@" >>"$log" 2>&1', "sh", logFile, ...cmd], {
    env: { ...env, ...extraEnv },
  });
  return proc.exited;
}

function daemon(stack: Stack, name: string, cmd: string[], cwd: string, extraEnv: Record<string, string> = {}) {
  const logFile = join(stack.dir, `${name}.log`);
  const proc = spawn(["sh", "-c", 'log=$1; shift; exec "$@" >>"$log" 2>&1', "sh", logFile, ...cmd], {
    cwd,
    env: { ...env, ...extraEnv },
  });
  stack.procs.push({ name, proc, log: logFile });
  return logFile;
}

// ClickHouse sizes its thread pools (and with them its working memory) from the
// CPUs it is allowed to run on. The container reports the host's 16-32 CPUs
// while the pod's quota is a few, so each server is pinned to a window of
// CH_CPUS of the CPUs this job may use; windows rotate so stacks do not all
// share the first ones. Pinning only sets what the server sees: the pod's CFS
// quota still bounds the total.
const CH_CPUS = Number(env.RUST_TEST_CLICKHOUSE_CPUS ?? 4);
function allowedCpus(): number[] {
  try {
    const line = readFileSync("/proc/self/status", "utf8").match(/Cpus_allowed_list:\s*(\S+)/)?.[1] ?? "";
    return line.split(",").flatMap((range) => {
      const [from, to = from] = range.split("-").map(Number);
      return Array.from({ length: to - from + 1 }, (_, i) => from + i);
    });
  } catch {
    return [];
  }
}
function clickhouseCpus(index: number): string[] {
  const cpus = allowedCpus();
  if (cpus.length <= CH_CPUS || CH_CPUS <= 0) return [];
  const window = Array.from({ length: CH_CPUS }, (_, i) => cpus[(index * CH_CPUS + i) % cpus.length]);
  return ["taskset", "-c", window.join(",")];
}

async function startStack(index: number): Promise<Stack> {
  const dir = join(STACK_ROOT, `stack-${index}`);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  // initdb/postgres run as the image's postgres user when the job is root.
  chmodSync(dir, 0o777);
  const ports = portsFor(index);
  const stack: Stack = { index, dir, ports, env: stackEnv(ports), procs: [] };
  const pgLog = join(dir, "initdb.log");
  const pgData = join(dir, "pg");
  const initdb = await exec(
    ["deploy/ci/postgres.sh", "initdb", "-D", pgData, "-U", "turmeric", "--auth=trust"],
    pgLog,
  );
  if (initdb !== 0) throw new Error(`stack ${index}: initdb failed:\n${readFileSync(pgLog, "utf8")}`);

  // The cluster is throwaway: durability buys nothing, so fsync is off. Limits
  // stay at Postgres defaults except where a stack's share of the machine
  // needs them (no JIT, small shared buffers).
  const pgServer = daemon(
    stack,
    "postgres",
    [
      "deploy/ci/postgres.sh",
      "postgres",
      "-D", pgData,
      "-h", "127.0.0.1",
      "-p", String(ports.pg),
      "-k", dir,
      "-c", "jit=off",
      "-c", "fsync=off",
      "-c", "synchronous_commit=off",
      "-c", "full_page_writes=off",
      "-c", "shared_buffers=64MB",
    ],
    ROOT,
  );
  const natsDir = join(dir, "nats");
  mkdirSync(natsDir, { recursive: true });
  const natsLog = daemon(
    stack,
    "nats",
    ["nats-server", "-js", "-sd", natsDir, "-a", "127.0.0.1", "-p", String(ports.nats), "-m", String(ports.natsMonitor)],
    ROOT,
  );
  const chDir = join(dir, "clickhouse");
  mkdirSync(join(chDir, "data"), { recursive: true });
  const chLog = daemon(
    stack,
    "clickhouse",
    [
      ...clickhouseCpus(index),
      "clickhouse",
      "server",
      "--",
      `--path=${join(chDir, "data")}`,
      `--tcp_port=${ports.chTcp}`,
      `--http_port=${ports.chHttp}`,
      `--interserver_http_port=${ports.chInterserver}`,
      `--mysql_port=${ports.chMysql}`,
      `--postgresql_port=${ports.chPostgres}`,
      "--listen_host=127.0.0.1",
      `--max_server_memory_usage=${CH_MEMORY_BYTES}`,
      "--background_schedule_pool_size=8",
      "--background_common_pool_size=4",
      "--mark_cache_size=67108864",
      "--uncompressed_cache_size=0",
      "--logger.level=warning",
    ],
    chDir,
  );
  const minioDir = join(dir, "minio");
  mkdirSync(minioDir, { recursive: true });
  const minioLog = daemon(
    stack,
    "minio",
    ["minio", "server", minioDir, "--address", `127.0.0.1:${ports.minio}`, "--console-address", `127.0.0.1:${ports.minioConsole}`],
    ROOT,
    { MINIO_ROOT_USER: "minio", MINIO_ROOT_PASSWORD: "minio-secret" },
  );

  await Promise.all([
    waitFor(`stack ${index} postgres`, async () => {
      const code = await exec(["pg_isready", "-h", "127.0.0.1", "-p", String(ports.pg), "-U", "turmeric"], "/dev/null");
      return code === 0;
    }, 60, pgServer).then(async () => {
      const code = await exec(
        ["createdb", "-h", "127.0.0.1", "-p", String(ports.pg), "-U", "turmeric", "turmeric"],
        join(dir, "createdb.log"),
      );
      if (code !== 0) throw new Error(`stack ${index}: createdb failed:\n${readFileSync(join(dir, "createdb.log"), "utf8")}`);
    }),
    waitFor(`stack ${index} nats`, ok(`http://127.0.0.1:${ports.natsMonitor}/healthz?js-enabled-only=true`), 60, natsLog),
    waitFor(`stack ${index} clickhouse`, ok(`http://127.0.0.1:${ports.chHttp}/ping`), 90, chLog),
    waitFor(`stack ${index} minio`, ok(`http://127.0.0.1:${ports.minio}/minio/health/ready`), 60, minioLog).then(async () => {
      // MinIO answers ready before mc is accepted ("Server not initialized
      // yet"): retry the alias, then make the bucket.
      const mc = ["mc", "--config-dir", join(dir, "mc")];
      let aliased = false;
      for (let attempt = 0; attempt < 30 && !aliased; attempt++) {
        aliased =
          (await exec([...mc, "alias", "set", "ci", `http://127.0.0.1:${ports.minio}`, "minio", "minio-secret"], "/dev/null")) === 0;
        if (!aliased) await sleep(1000);
      }
      if (!aliased) throw new Error(`stack ${index}: mc could not reach minio`);
      if ((await exec([...mc, "mb", "--ignore-existing", "ci/turmeric-ci"], join(dir, "mc.log"))) !== 0)
        throw new Error(`stack ${index}: mc mb failed:\n${readFileSync(join(dir, "mc.log"), "utf8")}`);
    }),
  ]);
  return stack;
}

// ------------------------------------------------------------- measurement

const CGROUP = "/sys/fs/cgroup";
const readNumber = (file: string): number | null => {
  try {
    const text = readFileSync(file, "utf8").trim();
    return text === "max" ? null : Number(text);
  } catch {
    return null;
  }
};
const cpuStat = (): Record<string, number> => {
  try {
    return Object.fromEntries(
      readFileSync(join(CGROUP, "cpu.stat"), "utf8")
        .trim()
        .split("\n")
        .map((line) => line.split(" ") as [string, string])
        .map(([key, value]) => [key, Number(value)]),
    );
  } catch {
    return {};
  }
};
/** Sum of every process's resident set: the fallback when the container's
 * cgroup exposes no memory counter. Counts shared pages once per process, so it
 * overstates a little. */
const rssTotal = (): number => {
  let total = 0;
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    try {
      const match = readFileSync(`/proc/${entry}/status`, "utf8").match(/VmRSS:\s+(\d+) kB/);
      if (match) total += Number(match[1]) * 1024;
    } catch {
      // the process exited
    }
  }
  return total;
};
const memoryNow = () =>
  readNumber(join(CGROUP, "memory.current")) ??
  readNumber("/sys/fs/cgroup/memory/memory.usage_in_bytes") ??
  rssTotal();
let peakMemory = 0;
const sampler = setInterval(() => {
  const now = memoryNow();
  if (now && now > peakMemory) peakMemory = now;
}, 1000);
sampler.unref();
const cpuAtStart = cpuStat();

function hwm(pid: number): number {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = status.match(/VmHWM:\s+(\d+) kB/);
    return match ? Number(match[1]) * 1024 : 0;
  } catch {
    return 0;
  }
}

function childrenOf(pid: number): number[] {
  const out: number[] = [];
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    try {
      const stat = readFileSync(`/proc/${entry}/stat`, "utf8");
      const ppid = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1]);
      if (ppid === pid) out.push(Number(entry));
    } catch {}
  }
  return out;
}

function serviceMemory(stack: Stack): string {
  const parts: string[] = [];
  for (const { name, proc } of stack.procs) {
    // `sh -c exec` leaves the service as the same pid; Postgres' backends are
    // its children (and runuser's).
    const stack_ = [proc.pid];
    for (const child of childrenOf(proc.pid)) stack_.push(child, ...childrenOf(child));
    const total = stack_.reduce((sum, pid) => sum + hwm(pid), 0);
    parts.push(`${name} ${(total / 1048576).toFixed(0)}M`);
  }
  return parts.join(", ");
}

// ------------------------------------------------------------------ running

function parseLibtest(text: string) {
  const passed: string[] = [];
  const failed: string[] = [];
  const ignored: string[] = [];
  const counts = { passed: 0, failed: 0, ignored: 0 };
  for (const line of text.split("\n")) {
    const test = line.match(/^test (.+?) \.\.\. (ok|FAILED|ignored)/);
    if (test) {
      (test[2] === "ok" ? passed : test[2] === "FAILED" ? failed : ignored).push(test[1]);
      continue;
    }
    const summary = line.match(/^test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored/);
    if (summary) {
      counts.passed += Number(summary[1]);
      counts.failed += Number(summary[2]);
      counts.ignored += Number(summary[3]);
    }
  }
  return { passed, failed, ignored, counts };
}

const safe = (id: string) => id.replace(/[^A-Za-z0-9_.-]/g, "_");

async function runUnit(stack: Stack, unit: Unit): Promise<Result> {
  const logFile = join(OUT, "logs", `${safe(unit.id)}.log`);
  const started = Date.now();
  const cmd = unit.doc ? ["cargo", "test", "--doc", "--workspace", "--locked"] : [unit.exe];
  const proc = spawn(["sh", "-c", 'log=$1; shift; exec "$@" >"$log" 2>&1', "sh", logFile, ...cmd], {
    cwd: unit.cwd,
    env: { ...env, ...stack.env, CARGO_MANIFEST_DIR: unit.cwd },
  });
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    proc.kill("SIGKILL");
  }, UNIT_TIMEOUT_S * 1000);
  const exit = await proc.exited;
  clearTimeout(timer);
  const text = readFileSync(logFile, "utf8");
  const parsed = parseLibtest(text);
  return {
    id: unit.id,
    stack: stack.index,
    seconds: (Date.now() - started) / 1000,
    exit,
    timedOut,
    log: logFile,
    ...parsed,
  };
}

function tail(file: string, lines: number): string {
  return readFileSync(file, "utf8").split("\n").slice(-lines).join("\n").trimEnd();
}

async function main() {
  mkdirSync(join(OUT, "logs"), { recursive: true });
  log(`stacks=${STACKS} threads/stack=${THREADS} cpus=${navigator.hardwareConcurrency}`);

  // Services start while Cargo compiles; the two overlap.
  const stacksPromise = Promise.all(Array.from({ length: STACKS }, (_, i) => startStack(i)));
  stacksPromise.catch(() => {});
  const planned = await build();
  const { missing } = planned;
  let units = planned.units;
  if (missing.length) {
    console.error(`FAIL: workspace test targets with no built test executable (or unexpected ones):\n  ${missing.join("\n  ")}`);
    process.exit(1);
  }
  if (ONLY.length) units = units.filter((u) => ONLY.some((needle) => u.id.includes(needle)));
  const stacks = await stacksPromise;
  log(`built ${units.length} test executables; services up on ${STACKS} stacks`);
  const compiled = Date.now();

  const queue = order(units);
  const results: Result[] = [];
  const busy = new Array(STACKS).fill(0);
  let failedFast = false;
  await Promise.all(
    stacks.map(async (stack) => {
      for (;;) {
        if (failedFast && !KEEP_GOING) return;
        const unit = queue.shift();
        if (!unit) return;
        const result = await runUnit(stack, unit);
        busy[stack.index] += result.seconds;
        results.push(result);
        const good = result.exit === 0 && !result.timedOut;
        log(
          `stack ${stack.index} ${good ? "ok  " : "FAIL"} ${unit.id} ${result.seconds.toFixed(1)}s ` +
            `(${result.counts.passed} passed, ${result.counts.failed} failed, ${result.counts.ignored} ignored)`,
        );
        if (!good) failedFast = true;
      }
    }),
  );
  clearInterval(sampler);
  const testSeconds = (Date.now() - compiled) / 1000;

  // Every planned unit must have a result, or something was skipped.
  const notRun = failedFast && !KEEP_GOING ? [] : units.filter((u) => !results.some((r) => r.id === u.id));
  const failures = results.filter((r) => r.exit !== 0 || r.timedOut);

  // Artifacts: per-unit logs plus one machine-readable record to diff test sets.
  const stats = {
    node: spawnSync(["sh", "-c", "hostname; grep -m1 'model name' /proc/cpuinfo; cat /sys/devices/system/clocksource/clocksource0/current_clocksource"]).stdout.toString().trim(),
    stacks: STACKS,
    threadsPerStack: THREADS,
    buildSeconds: (compiled - t0) / 1000,
    testSeconds,
    peakMemoryBytes: peakMemory,
    memoryPeakFile: readNumber(join(CGROUP, "memory.peak")),
    memoryLimit: readNumber(join(CGROUP, "memory.max")),
    cpuUsageSeconds: ((cpuStat().usage_usec ?? 0) - (cpuAtStart.usage_usec ?? 0)) / 1e6,
    cpuThrottledSeconds: ((cpuStat().throttled_usec ?? 0) - (cpuAtStart.throttled_usec ?? 0)) / 1e6,
    busy,
    serviceMemory: stacks.map(serviceMemory),
  };
  writeFileSync(
    join(OUT, "results.json"),
    JSON.stringify({ stats, results: results.map(({ log: _log, ...r }) => r) }, null, 1),
  );
  const timings = Object.fromEntries(results.filter((r) => r.exit === 0).map((r) => [r.id, Math.round(r.seconds)]));
  writeFileSync(join(OUT, "timings.json"), JSON.stringify(timings, null, 1));
  for (const stack of stacks) {
    for (const { name, log: file } of stack.procs) {
      if (existsSync(file)) appendFileSync(join(OUT, "logs", `stack${stack.index}-${name}.log`), readFileSync(file));
    }
  }

  // Final summary, written for a reader that sees only the last lines.
  const lines: string[] = [];
  const total = results.reduce((n, r) => n + r.counts.passed + r.counts.failed, 0);
  const slow = [...results].sort((a, b) => b.seconds - a.seconds).slice(0, 5);
  lines.push(
    `---- rust-test summary: ${results.length}/${units.length} executables, ${total} tests, ` +
      `build ${stats.buildSeconds.toFixed(0)}s, tests ${testSeconds.toFixed(0)}s, ` +
      `stack busy ${busy.map((b) => b.toFixed(0)).join("/")}s`,
  );
  lines.push(`peak memory ${(peakMemory / 1073741824).toFixed(2)} GiB (cgroup peak ${stats.memoryPeakFile ? (stats.memoryPeakFile / 1073741824).toFixed(2) : "n/a"}), cpu ${stats.cpuUsageSeconds.toFixed(0)}s, throttled ${stats.cpuThrottledSeconds.toFixed(0)}s`);
  lines.push(`slowest: ${slow.map((r) => `${r.id} ${r.seconds.toFixed(0)}s`).join(", ")}`);
  if (notRun.length) lines.push(`NOT RUN: ${notRun.map((u) => u.id).join(", ")}`);
  console.log(lines.join("\n"));

  if (failures.length || notRun.length) {
    const out: string[] = [];
    for (const failure of failures) {
      out.push(
        `FAILED stack ${failure.stack}: ${failure.id}` +
          (failure.timedOut ? ` (timed out after ${UNIT_TIMEOUT_S}s)` : ` (exit ${failure.exit})`) +
          (failure.failed.length ? `; failing tests: ${failure.failed.slice(0, 12).join(", ")}` : ""),
      );
    }
    const first = failures[0];
    if (first) {
      out.push(`---- tail of ${first.id} (stack ${first.stack}), full log in artifacts ${first.log}`);
      out.push(tail(first.log, failures.length > 1 ? 30 : 45));
    }
    console.log(out.join("\n"));
    process.exit(1);
  }
  process.exit(0);
}

if (import.meta.main) {
  main().catch((error) => {
    console.error(String(error?.stack ?? error));
    process.exit(1);
  });
}
