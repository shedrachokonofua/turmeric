import { test, expect } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import type { ReplayChunk } from "../../sdk/browser/src/replay-outbox";

const edge = "http://127.0.0.1:4174";
const manifest = JSON.parse(await readFile(new URL("../../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");

test("sealed failed replay survives reload and uploads with original identity", async ({ page }) => {
  test.setTimeout(90_000);
  await page.context().addCookies([{ name: "stub_auth", value: "1", url: edge }, { name: "turmeric_consent", value: "analytics,replay", url: edge }]);
  // Isolate durable recovery from final delivery, which the other test exercises
  // using unmodified native transport. A page cannot acknowledge this beacon.
  await page.addInitScript(() => { navigator.sendBeacon = () => false; });
  await page.route("**/_turmeric/r?*", route => route.abort());
  await page.goto(`${edge}/replay`);
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined && Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
  await page.waitForTimeout(200);
  const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
  await page.locator("#mutable").evaluate(node => { node.textContent = "durable-reload-visible"; });
  await page.waitForTimeout(100);
  await page.evaluate(() => window.turmeric.instance!.flush());
  async function stored() {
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
  await expect.poll(async () => JSON.stringify(await stored())).toContain("durable-reload-visible");
  const sealed = (await stored()).find(chunk => JSON.stringify(chunk.events).includes("durable-reload-visible"))!;
  await page.reload();
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
  expect((await stored()).find(chunk => chunk.chunk_id === sealed.chunk_id)).toEqual(sealed);
  await page.unroute("**/_turmeric/r?*");
  const recovered = page.waitForRequest(req => {
    if (!req.url().includes("/_turmeric/r?")) return false;
    const bytes = req.postDataBuffer()!;
    const chunk: ReplayChunk = JSON.parse((new URL(req.url()).searchParams.get("c") === "gzip" ? gunzipSync(bytes) : bytes).toString());
    return chunk.chunk_id === sealed.chunk_id && chunk.seq === sealed.seq;
  });
  await recovered;
  await expect.poll(stored, { timeout: 30_000 }).toEqual([]);
  await expect(async () => {
    const response = await fetch(`http://127.0.0.1:8082/api/v1/projects/e2e/sessions/${session}/replay`, { headers: { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` } });
    expect(response.status).toBe(200);
    expect(response.headers.get("x-replay-gaps")).toBeNull();
    const body = await response.text();
    expect(body.endsWith("\n")).toBe(true);
    expect(body).toContain("durable-reload-visible");
  }).toPass({ timeout: 30_000 });
  console.log(JSON.stringify({ recovery: "reload", chunk_id: sealed.chunk_id, seq: sealed.seq }));
});

test("injected unsampled session requests neither recorder nor gzip worker", async ({ page }) => {
  await page.context().addCookies([{ name: "stub_auth", value: "1", url: edge }, { name: "turmeric_consent", value: "analytics,replay", url: edge }]);
  // Override only the project's sampling decision in the real edge response;
  // retain its signed token, consent, same-origin classic entry and CSP.
  await page.route(`${edge}/replay`, async route => {
    const response = await route.fetch();
    const html = await response.text();
    expect(html).toContain('"sample_rate":1');
    await route.fulfill({ response, body: html.replace('"sample_rate":1', '"sample_rate":0') });
  });
  const requests: string[] = [];
  page.on("request", req => requests.push(req.url()));
  await page.goto(`${edge}/replay`);
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
  await page.waitForTimeout(1000);
  expect(requests).toContain(`${edge}/_turmeric/s/${manifest.entry}`);
  expect(requests.some(url => url.endsWith(manifest.assets.recorder))).toBe(false);
  expect(requests.some(url => url.endsWith(manifest.assets["replay-gzip"]))).toBe(false);
  expect(requests.some(url => url.includes("/_turmeric/r?"))).toBe(false);
});
