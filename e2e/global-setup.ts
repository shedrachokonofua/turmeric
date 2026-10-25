import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { mkdirSync, openSync, closeSync, existsSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { startHarnessServers } from "./server";

export default async function globalSetup() {
  if (process.env.TURMERIC_ASSET_SMOKE === "1") return await startHarnessServers();
  if (
    !process.env.TURMERIC_NATS_URL ||
    !process.env.TURMERIC_CLICKHOUSE_URL ||
    !process.env.TURMERIC_S3_ENDPOINT
  ) {
    const message = "TURMERIC_NATS_URL/TURMERIC_CLICKHOUSE_URL/TURMERIC_S3_ENDPOINT not set";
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
  const caddyfile = resolve(root, "edge/caddy/testdata/Caddyfile.e2e");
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
  try {
    // Fixture-only KEK, inherited by ingest and API; production keys stay external.
    process.env.TURMERIC_REPLAY_KEKS ??= "e2e=AUqmfKqmjjmvOBRJ5fhvLMtS5kgBJjHVSbOXXPycSsA";
    process.env.TURMERIC_REPLAY_ACTIVE_KID ??= "e2e";
    closeServers = await startHarnessServers();
    execFileSync(binary, ["--config", config, "migrate"], { stdio: "inherit", timeout: 60000 });
    mkdirSync(resolve(dir, "logs"), { recursive: true });
    for (const role of ["ingest", "worker", "api"]) {
      const fd = openSync(resolve(dir, "logs", `turmeric-${role}.log`), "w");
      const env = role === "ingest" ? { ...process.env, OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: "http://127.0.0.1:4173/__metrics", OTEL_METRIC_EXPORT_INTERVAL: "100" } : process.env;
      const child = spawn(binary, ["--config", config, role], { stdio: ["ignore", fd, fd], env });
      closeSync(fd);
      child.on("error", error => failures.push(`${role}: ${error.message}`));
      child.on("exit", (code, signal) => failures.push(`${role} exited: ${code ?? signal}`));
      children.push(child);
    }
    for (const port of [8081, 8082]) {
      const deadline = Date.now() + 60000;
      for (;;) {
        if (failures.length) throw new Error(failures.join("; "));
        try {
          const response = await fetch(`http://127.0.0.1:${port}/healthz`, { signal: AbortSignal.timeout(1000) });
          if (response.ok) break;
        } catch { /* Readiness is bounded by the deadline and child exit checks. */ }
        if (Date.now() > deadline) throw new Error(`healthz timeout on ${port}; see e2e/logs`);
        await delay(100);
      }
    }
    process.env.TURMERIC_E2E_TOKEN = execFileSync(binary, ["--config", config, "token", "mint", "--origin", "http://127.0.0.1:4173", "--session-id", randomUUID()], { encoding: "utf8", timeout: 10000 }).trim();
    for (const mode of ["enabled", "failure", "disabled", "cookieless"]) {
      process.env[`TURMERIC_E2E_TOKEN_${mode}`] = execFileSync(binary, ["--config", config, "token", "mint", "--origin", "http://127.0.0.1:4173", "--session-id", randomUUID()], { encoding: "utf8", timeout: 10000 }).trim();
    }
    if (caddyBin !== undefined && caddyAvailable) {
      const fd = openSync(resolve(dir, "logs", "caddy.log"), "w");
      const caddy = spawn(caddyBin, ["run", "--config", caddyfile, "--adapter", "caddyfile"], { stdio: ["ignore", fd, fd] });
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
