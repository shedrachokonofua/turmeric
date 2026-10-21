import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { mkdirSync, openSync, closeSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { startFixtureServer } from "./server";

export default async function globalSetup() {
  if (!process.env.TURMERIC_NATS_URL || !process.env.TURMERIC_CLICKHOUSE_URL) {
    const message = "TURMERIC_NATS_URL/TURMERIC_CLICKHOUSE_URL not set";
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
  const children: ChildProcess[] = [];
  const failures: string[] = [];
  let closeServer: (() => Promise<void>) | undefined;
  const teardown = async () => {
    await closeServer?.();
    await Promise.all(children.map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = new Promise<void>(done => child.once("exit", () => done()));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
      await exited;
      clearTimeout(timer);
    }));
  };
  try {
    execFileSync(binary, ["--config", config, "migrate"], { stdio: "inherit", timeout: 60000 });
    mkdirSync(resolve(dir, "logs"), { recursive: true });
    for (const role of ["ingest", "worker", "api"]) {
      const fd = openSync(resolve(dir, "logs", `turmeric-${role}.log`), "w");
      const child = spawn(binary, ["--config", config, role], { stdio: ["ignore", fd, fd] });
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
    closeServer = await startFixtureServer();
    return teardown;
  } catch (error) {
    await teardown();
    throw error;
  }
}
