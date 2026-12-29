import { test, expect, type Page, type Request } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import type { ReplayChunk } from "../../sdk/browser/src/replay-outbox";

const edge = "http://127.0.0.1:4174";
const manifest = JSON.parse(await readFile(new URL("../../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
test.skip(
  process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1",
  "real services and Caddy required",
);

// Reads without creating: opening a database that does not exist yet would make
// an empty version 1 and hide it from the SDK's upgrade callback.
async function rows(page: Page, database: string, session: string) {
  return page.evaluate(
    async ([database, session]) => {
      if (!(await indexedDB.databases()).some((found) => found.name === database)) return [];
      const db = await new Promise<IDBDatabase>((resolve, reject) => {
        const req = indexedDB.open(database!);
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      try {
        return await new Promise<ReplayChunk[]>((resolve, reject) => {
          const req = db.transaction("chunks").objectStore("chunks").getAll();
          req.onsuccess = () =>
            resolve(req.result.map((entry) => entry.chunk).filter((chunk) => chunk.session_id === session));
          req.onerror = () => reject(req.error);
        });
      } finally {
        db.close();
      }
    },
    [database, session],
  );
}

function uploaded(req: Request): ReplayChunk | null {
  if (!req.url().includes("/_turmeric/r?")) return null;
  const bytes = req.postDataBuffer();
  if (!bytes) return null;
  return JSON.parse((new URL(req.url()).searchParams.get("c") === "gzip" ? gunzipSync(bytes) : bytes).toString());
}

async function signIn(page: Page) {
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: "analytics,replay", url: edge },
  ]);
}

async function recording(page: Page) {
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.turmeric?.instance !== undefined &&
          Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined,
      ),
    )
    .toBe(true);
}

// A plain reload runs pagehide, so the final beacon can still carry the open
// chunk. A renderer crash runs no handler at all: only storage survives it.
for (const termination of ["plain reload", "renderer crash"] as const) {
  test(`events recorded before the seal survive a ${termination}`, async ({ page, context }) => {
    test.setTimeout(90_000);
    await signIn(page);
    const posts: Array<{ chunk: ReplayChunk; at: number }> = [];
    const track = (req: Request) => {
      const chunk = uploaded(req);
      if (chunk) posts.push({ chunk, at: Date.now() });
    };
    page.on("request", track);
    await page.goto(`${edge}/replay`);
    await recording(page);
    const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
    const startedRecording = Date.now();
    const markers = [1, 2].map((n) => `pre-seal-${termination.replace(" ", "-")}-${n}-${Date.now().toString(36)}`);
    for (const marker of markers) await marked(page, marker);
    const open = await rows(page, "turmeric-replay-open", session);
    const sealed = await rows(page, "turmeric-replay", session);
    for (const marker of markers) {
      expect(JSON.stringify(open).includes(marker)).toBe(true);
      expect(JSON.stringify(sealed).includes(marker)).toBe(false);
      expect(JSON.stringify(posts).includes(marker)).toBe(false);
    }
    expect(Date.now() - startedRecording).toBeLessThan(5000);

    let next = page;
    if (termination === "plain reload") {
      await page.reload();
    } else {
      const crashed = page.waitForEvent("crash");
      const cdp = await context.newCDPSession(page);
      void cdp.send("Page.crash").catch(() => {});
      await crashed;
      await page.close();
      next = await context.newPage();
    }
    if (next !== page) next.on("request", track);
    if (termination === "renderer crash") await next.goto(`${edge}/replay`);
    await recording(next);
    const started = Date.now();
    expect(await next.evaluate(() => window.turmeric.instance!.getSessionId())).toBe(session);
    const recovered = () => posts.find((post) => JSON.stringify(post.chunk).includes(markers[0]!));
    await expect.poll(() => Boolean(recovered()), { timeout: 4000 }).toBe(true);
    expect(recovered()!.chunk.seq).toBe(open[0]!.seq);
    expect(recovered()!.chunk.chunk_id).toBe(open[0]!.chunk_id);
    expect(recovered()!.at - started).toBeLessThan(4000);
    console.log({ termination, seq: recovered()!.chunk.seq, ms: recovered()!.at - started });
    await next.evaluate(() => window.turmeric.instance!.flush());

    await expect(async () => {
      const response = await fetch(`http://127.0.0.1:8082/api/v1/projects/e2e/sessions/${session}/replay`, {
        headers: { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` },
      });
      expect(response.status).toBe(200);
      expect(response.headers.get("x-replay-gaps")).toBeNull();
      expect(response.headers.get("x-replay-gaps-truncated")).toBeNull();
      const body = await response.text();
      expect(body.endsWith("\n")).toBe(true);
      for (const marker of markers) expect(body).toContain(marker);
    }).toPass({ timeout: 20_000 });
  });
}

test("sealed failed replay survives reload and uploads with original identity", async ({ page }) => {
  test.setTimeout(90_000);
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: "analytics,replay", url: edge },
  ]);
  // Isolate durable recovery from final delivery, which the other test exercises
  // using unmodified native transport. A page cannot acknowledge this beacon.
  await page.addInitScript(() => {
    navigator.sendBeacon = () => false;
  });
  await page.route("**/_turmeric/r?*", (route) => route.abort());
  await page.goto(`${edge}/replay`);
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.turmeric?.instance !== undefined &&
          Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined,
      ),
    )
    .toBe(true);
  await page.waitForTimeout(200);
  const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
  await page.locator("#mutable").evaluate((node) => {
    node.textContent = "durable-reload-visible";
  });
  await page.waitForTimeout(100);
  await page.evaluate(() => window.turmeric.instance!.flush());
  async function stored() {
    return page.evaluate(async (session) => {
      const db = await new Promise<IDBDatabase>((resolve, reject) => {
        const req = indexedDB.open("turmeric-replay");
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      try {
        return await new Promise<ReplayChunk[]>((resolve, reject) => {
          const req = db.transaction("chunks").objectStore("chunks").getAll();
          req.onsuccess = () =>
            resolve(req.result.map((entry) => entry.chunk).filter((chunk) => chunk.session_id === session));
          req.onerror = () => reject(req.error);
        });
      } finally {
        db.close();
      }
    }, session);
  }
  await expect.poll(async () => JSON.stringify(await stored())).toContain("durable-reload-visible");
  const sealed = (await stored()).find((chunk) => JSON.stringify(chunk.events).includes("durable-reload-visible"))!;
  await page.reload();
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
  expect((await stored()).find((chunk) => chunk.chunk_id === sealed.chunk_id)).toEqual(sealed);
  await page.unroute("**/_turmeric/r?*");
  const recovered = page.waitForRequest((req) => {
    if (!req.url().includes("/_turmeric/r?")) return false;
    const bytes = req.postDataBuffer()!;
    const chunk: ReplayChunk = JSON.parse(
      (new URL(req.url()).searchParams.get("c") === "gzip" ? gunzipSync(bytes) : bytes).toString(),
    );
    return chunk.chunk_id === sealed.chunk_id && chunk.seq === sealed.seq;
  });
  await recovered;
  await expect.poll(stored, { timeout: 30_000 }).toEqual([]);
  await expect(async () => {
    const response = await fetch(`http://127.0.0.1:8082/api/v1/projects/e2e/sessions/${session}/replay`, {
      headers: { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` },
    });
    expect(response.status).toBe(200);
    expect(response.headers.get("x-replay-gaps")).toBeNull();
    const body = await response.text();
    expect(body.endsWith("\n")).toBe(true);
    expect(body).toContain("durable-reload-visible");
  }).toPass({ timeout: 30_000 });
  console.log(JSON.stringify({ recovery: "reload", chunk_id: sealed.chunk_id, seq: sealed.seq }));
});

test("injected unsampled session requests neither recorder nor gzip worker", async ({ page }) => {
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: "analytics,replay", url: edge },
  ]);
  // Override only the project's sampling decision in the real edge response;
  // retain its signed token, consent, same-origin classic entry and CSP.
  await page.route(`${edge}/replay`, async (route) => {
    const response = await route.fetch();
    const html = await response.text();
    expect(html).toContain('"sample_rate":1');
    await route.fulfill({ response, body: html.replace('"sample_rate":1', '"sample_rate":0') });
  });
  const requests: string[] = [];
  page.on("request", (req) => requests.push(req.url()));
  await page.goto(`${edge}/replay`);
  await expect.poll(() => page.evaluate(() => window.turmeric?.instance !== undefined)).toBe(true);
  await page.waitForTimeout(1000);
  expect(requests).toContain(`${edge}/_turmeric/s/${manifest.entry}`);
  expect(requests.some((url) => url.endsWith(manifest.assets.recorder))).toBe(false);
  expect(requests.some((url) => url.endsWith(manifest.assets["replay-gzip"]))).toBe(false);
  expect(requests.some((url) => url.includes("/_turmeric/r?"))).toBe(false);
});

async function marked(page: Page, marker: string) {
  const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
  await expect.poll(async () => (await rows(page, "turmeric-replay-open", session)).length).toBeGreaterThan(0);
  await page.locator("#mutable").evaluate((node, text) => {
    node.textContent = text;
  }, marker);
  const find = async () =>
    (await rows(page, "turmeric-replay-open", session)).find((chunk) => JSON.stringify(chunk.events).includes(marker));
  await expect.poll(async () => Boolean(await find())).toBe(true);
  return (await find())!;
}

test("only the crashed recorder is recovered while another owner keeps writing", async ({ page, context }) => {
  test.setTimeout(90000);
  await signIn(page);
  // Configure the real recorder installer rather than changing the public bootstrap or its defaults.
  await context.addInitScript(() => {
    const key = Symbol.for("turmeric.asset.recorder");
    Object.defineProperty(globalThis, key, {
      configurable: true,
      set(asset) {
        const install = asset.installRecorder;
        asset.installRecorder = (opts: object) => install({ ...opts, chunkIntervalMs: 60000 });
        Object.defineProperty(globalThis, key, { value: asset, configurable: true });
      },
    });
  });
  const posts: ReplayChunk[] = [];
  const start = async (p: Page) => {
    p.on("request", (req) => {
      const chunk = uploaded(req);
      if (chunk) posts.push(chunk);
    });
    await p.goto(`${edge}/replay`);
    await recording(p);
  };
  await start(page);
  const a = await marked(page, "first-owner-visible");
  const live = await context.newPage();
  await start(live);
  const b = await marked(live, "live-owner-start");
  expect(posts).toEqual([]);
  const crash = page.waitForEvent("crash");
  const cdp = await context.newCDPSession(page);
  void cdp.send("Page.crash").catch(() => {});
  await crash;
  await page.close();
  const next = await context.newPage();
  await start(next);
  await expect.poll(() => posts.length, { timeout: 4000 }).toBe(1);
  expect(posts[0]!.seq).toBe(a.seq);
  expect(posts[0]!.chunk_id).toBe(a.chunk_id);
  expect(JSON.stringify(posts[0]!.events)).toContain("first-owner-visible");
  expect((await marked(live, "live-owner-end")).chunk_id).toBe(b.chunk_id);
  await expect.poll(async () => (await rows(next, "turmeric-replay", a.session_id)).length).toBe(0);
  await live.evaluate(() => window.turmeric.instance!.flush());
  await expect.poll(() => posts.length).toBe(2);
  expect(posts.map((p) => p.chunk_id)).toEqual([a.chunk_id, b.chunk_id]);
  for (const marker of ["live-owner-start", "live-owner-end"]) expect(JSON.stringify(posts[1]!.events)).toContain(marker);
  await expect(async () => {
    const response = await fetch(`http://127.0.0.1:8082/api/v1/projects/e2e/sessions/${a.session_id}/replay`, {
      headers: { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` },
    });
    expect(response.status).toBe(200);
    expect(response.headers.get("x-replay-gaps")).toBeNull();
    expect(response.headers.get("x-replay-gaps-truncated")).toBeNull();
    expect(await response.text()).toContain("first-owner-visible");
  }).toPass({ timeout: 30000 });
});

for (const status of [413, 410])
  test(`replay ${status} reports only observable chunk loss`, async ({ page, request }) => {
    test.setTimeout(60000);
    await signIn(page);
    const received: number[] = [];
    await page.route("**/_turmeric/r?*", async (route) => {
      received.push(uploaded(route.request())!.seq);
      await route.fulfill({ status, json: { error: status === 413 ? "body_too_large" : "session_deleted" } });
    });
    await page.goto(`${edge}/replay`);
    await recording(page);
    const marker = "private-replay-marker";
    const { session_id: session, seq } = await marked(page, marker);
    await page.evaluate(() => window.turmeric.instance!.flush());
    await expect.poll(() => received.includes(seq)).toBe(true);
    await expect.poll(async () => (await rows(page, "turmeric-replay", session)).length).toBe(0);
    // A later analytics event gives the negative assertion a delivery barrier.
    await page.evaluate(() => window.turmeric.instance!.capture("replay-checkpoint"));
    await expect(async () => {
      await page.evaluate(() => window.turmeric.instance!.flush());
      const response = await request.get(`http://127.0.0.1:8082/api/v1/events?session_id=${session}&limit=500`, {
        headers: { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` },
      });
      expect(response.status()).toBe(200);
      const { events } = (await response.json()) as { events: { event: string; properties: Record<string, unknown> }[] };
      expect(events.some((e) => e.event === "replay-checkpoint")).toBe(true);
      const losses = events.filter((e) => e.event === "$replay_chunk_lost");
      if (status === 410) expect(losses).toEqual([]);
      else {
        const match = losses.filter((e) => e.properties.seq === seq);
        expect(match).toHaveLength(1);
        expect(match[0]!.properties).toMatchObject({ session_id: session, seq, reason: "http_413" });
        expect(Number.isInteger(match[0]!.properties.seq)).toBe(true);
        expect(JSON.stringify(losses)).not.toContain(marker);
      }
    }).toPass({ timeout: 30000 });
  });
