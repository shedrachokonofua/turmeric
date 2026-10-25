import { test, expect, type Page } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import type { ReplayChunk } from "../../sdk/browser/src/replay-outbox";

const manifest = JSON.parse(await readFile(new URL("../../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
const edge = "http://127.0.0.1:4174";
const api = "http://127.0.0.1:8082/api/v1/projects/e2e/sessions";
const headers = { Authorization: "Bearer e2e-api-token" };
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");

async function start(page: Page, consent = "analytics,replay", query = "") {
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: consent, url: edge },
  ]);
  await page.goto(`${edge}/replay${query}`);
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
  return page.evaluate(() => window.turmeric.instance!.getSessionId());
}

async function pending(page: Page, session: string) {
  return page.evaluate(async session => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const req = indexedDB.open("turmeric-replay");
      req.onsuccess = () => resolve(req.result); req.onerror = () => reject(req.error);
    });
    try {
      return await new Promise<ReplayChunk[]>((resolve, reject) => {
        const req = db.transaction("chunks").objectStore("chunks").getAll();
        req.onsuccess = () => resolve(req.result.map(entry => entry.chunk).filter(chunk => chunk.session_id === session));
        req.onerror = () => reject(req.error);
      });
    } finally { db.close(); }
  }, session);
}

// Consume the entire stream: response.text() rejects truncated HTTP bodies.
// Never accept a parsed prefix or a stream declaring missing sequences.
async function restored(session: string) {
  const response = await fetch(`${api}/${session}/replay`, { headers });
  expect(response.status).toBe(200);
  expect(response.headers.get("content-type")).toContain("application/x-ndjson");
  expect(response.headers.get("x-replay-gaps")).toBeNull();
  expect(response.headers.get("x-replay-gaps-truncated")).toBeNull();
  const body = await response.text();
  expect(body.endsWith("\n")).toBe(true);
  return body.trimEnd().split("\n").map(line => JSON.parse(line));
}

for (const csp of ["nonce", "hash"]) {
  test(`deployed ${csp} CSP restores rrweb, worker gzip, retry identity, rotation, finalization and shred`, async ({ page, request }) => {
    test.setTimeout(120_000);
    const workers: string[] = [];
    page.on("worker", worker => workers.push(worker.url()));
    const uploads: ReplayChunk[] = [];
    let loseAck = true;
    await page.route("**/_turmeric/r?*", async route => {
      const req = route.request();
      const bytes = req.postDataBuffer()!;
      const gzip = new URL(req.url()).searchParams.get("c") === "gzip";
      if (uploads.length === 0) expect(gzip).toBe(true);
      uploads.push(JSON.parse((gzip ? gunzipSync(bytes) : bytes).toString()));
      const response = await route.fetch();
      if (loseAck) {
        loseAck = false;
        expect(response.status()).toBe(200);
        expect((await pending(page, uploads[0]!.session_id)).some(chunk => chunk.chunk_id === uploads[0]!.chunk_id)).toBe(true);
        await route.fulfill({ status: 503, body: "simulated lost acknowledgement" });
      } else await route.fulfill({ response });
    });
    const session = await start(page, "analytics,replay", `?csp=${csp}`);
    await expect.poll(() => page.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
    await page.waitForTimeout(200);
    await page.locator("#mutable").evaluate(node => { node.textContent = "mutation-visible"; });
    await page.locator("#private-input").fill("MUTATED_INPUT_SECRET");
    await page.waitForTimeout(100);
    await page.evaluate(() => window.turmeric.instance!.flush());
    await expect.poll(() => workers).toContain(`${edge}/_turmeric/s/${manifest.assets["replay-gzip"]}`);
    await expect.poll(() => uploads.length).toBeGreaterThanOrEqual(2);
    expect(uploads[1]!.chunk_id).toBe(uploads[0]!.chunk_id);
    expect(uploads[1]!.seq).toBe(uploads[0]!.seq);
    await expect.poll(() => pending(page, session)).toEqual([]);
    let events: Array<{ type: number; data: unknown }> = [];
    await expect(async () => {
      events = await restored(session);
      expect(events.some(event => event.type === 2)).toBe(true);
      expect(JSON.stringify(events)).toContain("mutation-visible");
    }).toPass({ timeout: 30_000 });
    const snapshot = events.find(event => event.type === 2)!.data as { node: unknown };
    function inputId(node: unknown): number | undefined {
      if (!node || typeof node !== "object") return;
      if ("attributes" in node && node.attributes && typeof node.attributes === "object" &&
        "id" in node.attributes && node.attributes.id === "private-input" && "id" in node && typeof node.id === "number") return node.id;
      for (const child of "childNodes" in node && Array.isArray(node.childNodes) ? node.childNodes : []) {
        const id = inputId(child);
        if (id !== undefined) return id;
      }
    }
    const id = inputId(snapshot.node);
    expect(id).toBeDefined();
    expect(events).toContainEqual(expect.objectContaining({ type: 3, data: expect.objectContaining({
      source: 5, id, text: "*".repeat("MUTATED_INPUT_SECRET".length),
    }) }));
    expect(JSON.stringify(events)).toContain("snapshot-visible");
    expect(JSON.stringify(events)).not.toMatch(/MASK_SECRET|BLOCK_SECRET|INPUT_SECRET|TEXTAREA_SECRET|MUTATED_INPUT_SECRET/);
    expect(JSON.stringify(events)).not.toContain("assets/e2e/");
    // End retry interception before navigation: only Chromium's native
    // beacon/keepalive may deliver the final mutation to the real edge.
    await page.unroute("**/_turmeric/r?*");

    await page.locator("#mutable").evaluate(node => { node.textContent = "final-pagehide-visible"; });
    await page.waitForTimeout(100);
    await page.goto("http://127.0.0.1:4175/");
    await expect(async () => expect(JSON.stringify(await restored(session))).toContain("final-pagehide-visible")).toPass({ timeout: 30_000 });

    await page.goto(`${edge}/replay`);
    await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
    await page.evaluate(() => window.turmeric.instance!.reset());
    const rotated = await page.evaluate(() => window.turmeric.instance!.getSessionId());
    expect(rotated).not.toBe(session);
    await expect(async () => {
      await page.evaluate(() => window.turmeric.instance!.flush());
      const next = await restored(rotated);
      expect(next.some(event => event.type === 2)).toBe(true);
      const snapshot = next.findIndex(event => event.type === 2);
      expect(next.slice(0, snapshot).some(event => event.type === 3)).toBe(false);
    }).toPass({ timeout: 30_000 });

    // The real rrweb inline stylesheet is extracted by ingest; inspect its
    // index reference only to exercise the existing authenticated asset route.
    const ch = await fetch(`${process.env.TURMERIC_CLICKHOUSE_URL}/?query=${encodeURIComponent(`SELECT arrayJoin(asset_refs) AS ref FROM turmeric.replay_index WHERE project_id='e2e' AND session_id='${rotated}' FORMAT JSONEachRow`)}`);
    expect(ch.ok).toBe(true);
    const refs = (await ch.text()).trim().split("\n").filter(Boolean).map(line => JSON.parse(line).ref as string);
    expect(refs.length).toBeGreaterThan(0);
    const asset = `${api}/${rotated}/replay/assets/${refs[0]!.split("/").at(-1)}`;
    expect((await request.get(asset, { headers })).status()).toBe(200);
    expect((await request.delete(`${api}/${rotated}/replay`, { headers })).status()).toBe(204);
    expect((await request.get(`${api}/${rotated}/replay`, { headers })).status()).toBe(404);
    expect((await request.get(asset, { headers })).status()).toBe(404);
    const terminal = page.waitForResponse(response => response.url().includes("/_turmeric/r?") && response.status() === 410);
    await page.locator("#mutable").evaluate(node => { node.textContent = "after-shred"; });
    await page.waitForTimeout(100);
    await page.evaluate(() => window.turmeric.instance!.flush());
    await terminal;
    await expect.poll(() => pending(page, rotated)).toEqual([]);
    console.log(JSON.stringify({ csp, restoredEvents: events.length, retryChunk: uploads[0]!.chunk_id, rotated, assetRefs: refs, finalization: "pagehide", shred: 410 }));
  });
}

for (const consent of ["analytics", "none", ""]) {
  test(`deployed consent ${consent || "undecided"} requests no recorder or worker`, async ({ page }) => {
    const assets: string[] = [];
    page.on("request", req => assets.push(req.url()));
    await page.context().addCookies([{ name: "stub_auth", value: "1", url: edge }]);
    if (consent) await page.context().addCookies([{ name: "turmeric_consent", value: consent, url: edge }]);
    await page.goto(`${edge}/replay`);
    await page.waitForTimeout(1000);
    expect(assets.some(url => url.endsWith(manifest.assets.recorder))).toBe(false);
    expect(assets.some(url => url.endsWith(manifest.assets["replay-gzip"]))).toBe(false);
  });
}

test("deployed blocked recorder reports replay_blocked through the event API", async ({ page, request }) => {
  await page.route(`**/${manifest.assets.recorder}`, route => route.abort());
  const session = await start(page);
  await expect(async () => {
    await page.evaluate(() => window.turmeric.instance!.flush());
    const response = await request.get(`http://127.0.0.1:8082/api/v1/events?session_id=${session}&limit=500`, { headers });
    const body: unknown = await response.json();
    if (!body || typeof body !== "object" || !("events" in body) || !Array.isArray(body.events)) throw new Error("invalid events response");
    expect(body.events.some((event: unknown) => event !== null && typeof event === "object" && "event" in event && event.event === "$replay_blocked")).toBe(true);
  }).toPass({ timeout: 30_000 });
});

test("worker-src none falls back to gzip without loading a worker", async ({ page }) => {
  const workers: string[] = [];
  page.on("worker", worker => workers.push(worker.url()));
  const session = await start(page, "analytics,replay", "?no-worker=1");
  await expect(async () => {
    await page.evaluate(() => window.turmeric.instance!.flush());
    expect((await restored(session)).some(event => event.type === 2)).toBe(true);
  }).toPass({ timeout: 30_000 });
  expect(workers).toEqual([]);
});
