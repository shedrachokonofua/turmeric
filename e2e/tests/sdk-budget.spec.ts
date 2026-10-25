import { test, expect } from "@playwright/test";
import { mkdir, writeFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { gzipSync } from "node:zlib";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import type { SdkBudgetReport } from "../../sdk/browser/scripts/budget";

test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real Caddy required");

test("current deployed manifest satisfies classic and ESM graph budgets", async ({ request }, info) => {
  const dist = fileURLToPath(new URL("../../sdk/browser/dist/", import.meta.url));
  // Playwright runs in Node; graph scanning uses Bun.Transpiler.
  const measured = spawnSync("bun", [resolve(dist, "../scripts/size.ts")], { encoding: "utf8" });
  if (measured.error) throw measured.error;
  const report: SdkBudgetReport = JSON.parse(measured.stdout);
  const deployed: Record<string, { raw: number; gzip: number }> = {};
  const out = fileURLToPath(new URL("../benchmark-results/sdk/", import.meta.url));
  await mkdir(out, { recursive: true });
  // Persist before assertions so an overrun still leaves its exact graph.
  await writeFile(resolve(out, "graph.json"), JSON.stringify(report, null, 2));
  for (const result of Object.values(report.measurements)) {
    for (const name of [...result.startup, ...result.lazy, ...result.recorder]) {
      await writeFile(resolve(out, name), readFileSync(resolve(dist, name)));
    }
  }
  for (const name of report.manifest.outputs) {
    const response = await request.get(`http://127.0.0.1:4174/_turmeric/s/${name}`, { headers: { Cookie: "stub_auth=1" } });
    expect(response.status()).toBe(200);
    const bytes = await response.body();
    expect(bytes.equals(readFileSync(resolve(dist, name)))).toBe(true);
    deployed[name] = { raw: bytes.length, gzip: gzipSync(bytes).length };
    await writeFile(resolve(out, name), bytes);
  }
  await writeFile(resolve(out, "deployed.json"), JSON.stringify(deployed, null, 2));
  await info.attach("sdk-graph", { body: JSON.stringify({ ...report, deployed }, null, 2), contentType: "application/json" });
  expect(report.violations).toEqual([]);
  expect(measured.status, measured.stderr).toBe(0);
});
