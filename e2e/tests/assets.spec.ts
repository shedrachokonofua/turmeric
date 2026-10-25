import { test, expect } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { createHash } from "node:crypto";

test.skip(process.env.TURMERIC_E2E_SKIP === "1", "ingest asset host unavailable");

const manifest = JSON.parse(await readFile(new URL("../../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
const origin = "http://127.0.0.1:8081";

test("ingest serves only current SHA assets with immutable GET and HEAD", async ({ request }) => {
  for (const name of manifest.outputs) {
    const response = await request.get(`${origin}/_turmeric/s/${name}`);
    expect(response.status()).toBe(200);
    expect(response.headers()["content-type"]).toBe("text/javascript; charset=utf-8");
    expect(response.headers()["cache-control"]).toBe("public, max-age=31536000, immutable");
    const bytes = await response.body();
    expect(`${createHash("sha256").update(bytes).digest("hex").slice(0, 16)}.js`).toBe(name);
    const head = await request.head(`${origin}/_turmeric/s/${name}`);
    expect(head.status()).toBe(200);
    expect(await head.body()).toHaveLength(0);
  }
  expect((await request.get(`${origin}/_turmeric/s/unknown.js`)).status()).toBe(404);
  expect((await request.head(`${origin}/_turmeric/s/turmeric.js`)).status()).toBe(404);
});

for (const mode of ["enabled", "failure", "disabled", "cookieless"] as const) {
  test(`classic lazy assets: ${mode}, nested document, cross-origin base and nonce CSP`, async ({ page }) => {
    const requests: string[] = [];
    page.on("request", request => { if (request.url().includes("/_turmeric/s/")) requests.push(request.url()); });
    if (mode === "failure") await page.route(`**/${manifest.assets.vitals}`, route => route.abort());
    await page.goto("/nested/assets/page");
    await page.evaluate(async mode => {
      const wrapper = Reflect.get(window, "turmeric");
      const events: string[] = [];
      Reflect.set(window, "assetSmokeEvents", events);
      const sdk = await wrapper({
        token: "test", ingestUrl: "http://127.0.0.1:8081", cookieless: mode === "cookieless",
        features: { replay: false, vitals: mode !== "disabled", frustration: mode !== "disabled", profiling: true, network: false, console: false, errors: false, navigation: false, autocapture: false },
        before_send: event => { events.push(event.event); return event; },
      });
      sdk.capture("core-still-works");
      Reflect.set(window, "assetSmokeSdk", sdk);
    }, mode);
    if (mode === "enabled" || mode === "failure") {
      await expect.poll(() => requests.length).toBe(3);
      await expect.poll(() => page.evaluate(() => typeof Reflect.get(globalThis, Symbol.for("turmeric.frustration.stop")))).toBe("function");
      if (mode === "enabled") await expect.poll(() => page.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.vitals")) !== undefined)).toBe(true);
      // Replay's worker is published, but these features must not load it.
      expect(requests.slice(1).sort()).toEqual([manifest.assets.vitals, manifest.assets.frustration].map(name => `${origin}/_turmeric/s/${name}`).sort());
      expect(await page.locator("script[src]").evaluateAll(scripts => scripts.every(script => (script as HTMLScriptElement).nonce === "asset-smoke-nonce"))).toBe(true);
      await page.locator("#dead").click({ clickCount: 3 });
      await expect.poll(() => page.evaluate(() => Reflect.get(window, "assetSmokeEvents").includes("$rageclick"))).toBe(true);
    } else {
      await page.waitForTimeout(300);
      expect(requests).toEqual([`${origin}/_turmeric/s/${manifest.entry}`]);
    }
    expect(await page.evaluate(() => typeof Reflect.get(window, "assetSmokeSdk").flush)).toBe("function");
  });
}

test("injected config auto-starts classic lazy capture", async ({ page }) => {
  await page.goto("/nested/assets/page?injected=1");
  await expect.poll(() => page.evaluate(() => Reflect.get(window, "turmeric")?.instance !== undefined)).toBe(true);
  await expect.poll(() => page.evaluate(() => typeof Reflect.get(globalThis, Symbol.for("turmeric.frustration.stop")))).toBe("function");
  await expect.poll(() => page.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.vitals")) !== undefined)).toBe(true);
});
