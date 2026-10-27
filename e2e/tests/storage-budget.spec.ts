import { test, expect } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { randomUUID, createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import budgets from "../budgets.json" with { type: "json" };
import { PROJECT } from "../project";
import { setTimeout as delay } from "node:timers/promises";
import { resolve } from "node:path";

interface ReplayIndex { session_id: string; object_key: string; raw_bytes: number; bytes: number; asset_refs: string[] }
interface TableSize { rows: number; compressedBytes: number; uncompressedBytes: number; diskBytes: number }

const edge = "http://127.0.0.1:4174";
const api = "http://127.0.0.1:8082/api/v1/projects/e2e/sessions";
const headers = { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` };
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");
async function sql<T = Record<string, number>>(query: string): Promise<T[]> {
  const response = await fetch(process.env.TURMERIC_CLICKHOUSE_URL!, { method: "POST", body: `${query} FORMAT JSONEachRow` });
  expect(response.ok, await response.clone().text()).toBe(true);
  return (await response.text()).trim().split("\n").filter(Boolean).map(line => JSON.parse(line));
}
async function counters(): Promise<Record<string, number>> {
  const response = await fetch("http://127.0.0.1:4173/__metrics");
  expect(response.ok).toBe(true);
  const values = await response.json();
  return Object.fromEntries(["raw", "stored", "deduped"].map(name => [name, values[`turmeric.replay.bytes_${name}`] ?? 0]));
}
function objects(prefix: string): Array<{ key: string; size: number }> {
  return execFileSync("mc", ["ls", "--recursive", "--json", `budget/${process.env.TURMERIC_S3_BUCKET}/${prefix}`], { encoding: "utf8" })
    .trim().split("\n").filter(Boolean).map(line => JSON.parse(line)).map(row => ({ key: row.key, size: row.size }));
}

test("real-service storage per 1000 sessions and one-copy shared assets", async ({ browser }, testInfo) => {
  test.setTimeout(budgets.benchmarkTimeoutMs);
  const run = randomUUID().replaceAll("-", "");
  const sessions: string[] = [];
  const chunks = new Map<string, { url: string; body: Buffer; raw: number; session: string }>();
  const report: { schema: number; run: string; budgets: typeof budgets; status: string; sessions: string[]; chunks: ReplayIndex[]; serviceTopology: string; replay?: unknown; duplicateRetry?: unknown; clickhouse: Partial<Record<"events" | "network", TableSize>>; per1000Sessions?: Record<string, number> } = { schema: 1, run, budgets, status: "failed", sessions, chunks: [], clickhouse: {}, serviceTopology: "single-replica NATS, ClickHouse, MinIO; deployed Caddy/ingest/worker/API" };
  execFileSync("mc", ["alias", "set", "budget", process.env.TURMERIC_S3_ENDPOINT!, process.env.TURMERIC_S3_ACCESS_KEY_ID!, process.env.TURMERIC_S3_SECRET_ACCESS_KEY!]);
  const before = await counters();
  const initialAssets = objects("assets/e2e/");
  try {
    for (let i = 0; i < budgets.sessions; i++) {
      const context = await browser.newContext();
      try {
        await context.addCookies([{ name: "stub_auth", value: "1", url: edge }, { name: "turmeric_consent", value: "analytics,replay,network", url: edge }]);
        const page = await context.newPage();
        await page.route("**/_turmeric/r?*", async route => {
          const req = route.request(), body = req.postDataBuffer()!;
          const raw = new URL(req.url()).searchParams.get("c") === "gzip" ? gunzipSync(body) : body;
          const chunk = JSON.parse(raw.toString());
          chunks.set(chunk.chunk_id, { url: req.url(), body, raw: raw.length, session: chunk.session_id });
          await route.fulfill({ response: await route.fetch() });
        });
        await page.goto(`${edge}/capture?budget=${run}`);
        await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined && Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
        sessions.push(await page.evaluate(() => window.turmeric.instance!.getSessionId()));
        await page.waitForTimeout(budgets.settleMs);
        await page.locator("#api").click();
        await expect(async () => {
          await page.evaluate(() => window.turmeric.instance!.flush());
          const rows = await sql(`SELECT count() n FROM turmeric.network WHERE project_id='e2e' AND session_id='${sessions.at(-1)}' AND path='/capture-api'`);
          expect(Number(rows[0]!.n)).toBe(1);
        }).toPass({ timeout: budgets.pollTimeoutMs });
        await page.evaluate(() => { dispatchEvent(new PageTransitionEvent("pagehide")); window.turmeric.instance!.flush(); });
        await expect(async () => {
          const response = await fetch(`${api}/${sessions.at(-1)}/replay`, { headers });
          expect(response.status).toBe(200);
          expect(response.headers.get("x-replay-gaps")).toBeNull();
          const body = await response.text();
          expect(body.endsWith("\n")).toBe(true);
          expect(body).toContain("data:image/svg+xml;base64,");
          expect(body).toContain("data:font/woff2;base64,");
        }).toPass({ timeout: budgets.pollTimeoutMs });
        // Stop producers before measuring; native final delivery is covered by replay.spec.ts.
        await page.route("**/_turmeric/r?*", route => route.abort());
      } finally { await context.close(); }
    }
    const where = `project_id='e2e' AND session_id IN (${sessions.map(s => `'${s}'`).join(",")})`;
    let index: ReplayIndex[] = [];
    await expect(async () => {
      index = await sql<ReplayIndex>(`SELECT session_id, object_key, raw_bytes, bytes, asset_refs FROM turmeric.replay_index WHERE ${where}`);
      expect(new Set(index.map(row => row.session_id)).size).toBe(budgets.sessions);
      expect(index).toHaveLength(chunks.size);
      expect((await sql(`SELECT count() n FROM turmeric.network WHERE ${where} AND path='/capture-api'`))[0]!.n).toBe(budgets.sessions);
    }).toPass({ timeout: budgets.pollTimeoutMs });
    const assets = objects("assets/e2e/");
    const newAssets = assets.filter(a => !initialAssets.some(b => b.key === a.key));
    const refs = new Map<string, Set<string>>();
    for (const row of index) for (const ref of row.asset_refs) {
      if (!refs.has(ref)) refs.set(ref, new Set());
      refs.get(ref)!.add(row.session_id);
    }
    const shared = [...refs].filter(([, owners]) => owners.size === budgets.sessions);
    // Font, image, stylesheet must each cross the extraction threshold.
    expect(shared.length).toBeGreaterThanOrEqual(3);
    for (const [ref] of shared) {
      const hash = ref.split("/").at(-1)!;
      expect(assets.filter(a => a.key.endsWith(hash))).toHaveLength(1);
      const response = await fetch(`${api}/${sessions[0]}/replay/assets/${hash}`, { headers });
      expect(response.status).toBe(200);
      const bytes = Buffer.from(await response.arrayBuffer());
      expect(bytes.length).toBeGreaterThanOrEqual(budgets.sharedAssetMinBytes);
      expect(createHash("sha256").update(bytes).digest("hex")).toBe(hash);
    }
    const storedObjects = sessions.flatMap(s => objects(`replay/e2e/${s}/`));
    const ciphertext = storedObjects.filter(o => !o.key.endsWith("/key") && o.key !== "key");
    expect(ciphertext).toHaveLength(index.length);
    const raw = index.reduce((n, row) => n + Number(row.raw_bytes), 0);
    expect(raw).toBe([...chunks.values()].reduce((n, chunk) => n + chunk.raw, 0));
    const assetBytes = newAssets.reduce((n, a) => n + a.size, 0);
    const stored = ciphertext.reduce((n, o) => n + o.size, 0) + assetBytes;
    let measured: Record<string, number> = {};
    await expect(async () => {
      const after = await counters();
      measured = Object.fromEntries(Object.keys(after).map(k => [k, after[k]! - before[k]!]));
      expect(measured.raw).toBe(raw);
      expect(measured.stored).toBe(stored);
    }).toPass({ timeout: budgets.pollTimeoutMs });
    const expectedDeduped = index.reduce((n, row) => n + row.asset_refs.reduce((sum: number, ref: string) => sum + assets.find(a => a.key.endsWith(ref.split("/").at(-1)!))!.size, 0), 0) - assetBytes;
    expect(measured.deduped).toBe(expectedDeduped);
    report.replay = { ...measured, ciphertextBytes: stored - assetBytes, newlyStoredAssetBytes: assetBytes, keyEnvelopeBytes: storedObjects.reduce((n, o) => n + o.size, 0) - (stored - assetBytes), shared: shared.map(([ref, owners]) => ({ ref, sessions: owners.size, copies: 1 })), objects: storedObjects, assets: newAssets };
    const retryBefore = await counters();
    const objectBefore = objects("replay/e2e/");
    for (const chunk of chunks.values()) {
      const binary = process.env.TURMERIC_BIN ?? resolve("..", process.env.CARGO_TARGET_DIR ?? "target", "debug/turmeric");
      const token = execFileSync(binary, ["--config", "turmeric.e2e.toml", "token", "mint", "--project", PROJECT.slug, "--origin", edge, "--session-id", chunk.session], { encoding: "utf8" }).trim();
      const url = new URL(chunk.url);
      url.searchParams.set("t", token);
      const response = await fetch(url, { method: "POST", headers: { Origin: edge, Cookie: "stub_auth=1", "Content-Type": "application/json" }, body: new Uint8Array(chunk.body) });
      expect(response.status).toBe(200);
    }
    await delay(budgets.settleMs);
    expect(await counters()).toEqual(retryBefore);
    expect(objects("replay/e2e/")).toEqual(objectBefore);
    expect(objects("assets/e2e/")).toEqual(assets);
    report.duplicateRetry = { chunks: chunks.size, delta: { raw: 0, stored: 0, deduped: 0 } };
    report.clickhouse = {};
    for (const table of ["events", "network"] as const) {
      const name = `budget_${table}_${run}`;
      try {
        await sql(`CREATE TABLE turmeric.${name} AS turmeric.${table}`);
        await sql(`INSERT INTO turmeric.${name} SELECT * FROM turmeric.${table} WHERE ${where}`);
        const size = (await sql<TableSize>(`SELECT sum(rows) rows, sum(data_compressed_bytes) compressedBytes, sum(data_uncompressed_bytes) uncompressedBytes, sum(bytes_on_disk) diskBytes FROM system.parts WHERE active AND database='turmeric' AND table='${name}'`))[0]!;
        expect(Number(size.rows)).toBeGreaterThan(0);
        report.clickhouse[table] = size;
      } finally { await sql(`DROP TABLE IF EXISTS turmeric.${name} SYNC`); }
    }
    const factor = budgets.normalizationSessions / sessions.length;
    report.per1000Sessions = { replayRawBytes: raw * factor, replayStoredBytes: stored * factor, replayDedupedBytes: measured.deduped! * factor, eventsDiskBytes: Number(report.clickhouse.events!.diskBytes) * factor, networkDiskBytes: Number(report.clickhouse.network!.diskBytes) * factor };
    report.chunks = index;
    report.status = "passed";
  } finally {
    await mkdir("benchmark-results", { recursive: true });
    const path = `benchmark-results/storage-${run}.json`;
    await writeFile(path, JSON.stringify(report, null, 2) + "\n");
    await testInfo.attach("storage-budget", { path, contentType: "application/json" });
    console.log(JSON.stringify(report));
  }
});
