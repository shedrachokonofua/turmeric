import { test, expect, type Page } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import type { ReplayChunk } from "../../sdk/browser/src/replay-outbox";
import { redactText } from "../../sdk/browser/src/redact";

const manifest = JSON.parse(await readFile(new URL("../../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
const edge = "http://127.0.0.1:4174";
const api = "http://127.0.0.1:8082/api/v1/projects/e2e/sessions";
const headers = { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` };
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");

async function start(page: Page, consent = "analytics,replay", query = "", path = "/replay") {
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: consent, url: edge },
  ]);
  await page.goto(`${edge}${path}${query}`);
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

async function rows(sql: string): Promise<Array<Record<string, any>>> {
  const response = await fetch(`${process.env.TURMERIC_CLICKHOUSE_URL}/?query=${encodeURIComponent(`${sql} FORMAT JSONEachRow`)}`);
  expect(response.ok, await response.clone().text()).toBe(true);
  return (await response.text()).trim().split("\n").filter(Boolean).map(line => JSON.parse(line));
}

for (const fallback of [false, true]) {
  test(`composed deployed capture with ${fallback ? "worker-src-none fallback" : "workers"}`, async ({ page, request }) => {
    test.setTimeout(120_000);
    // The minified throw is at generated line 1; map it to a named original
    // function at line 7. Other frames deliberately have no uploaded map.
    expect((await request.put("http://127.0.0.1:8082/api/v1/projects/e2e/releases/e2e-1/sourcemaps/capture.min.js.map", {
      headers, data: JSON.stringify({ version: 3, sources: ["src/checkout.ts"], names: ["submitCheckout"], mappings: "AAMAA" }),
    })).status()).toBe(204);
    const workers: string[] = [];
    let requestTraceparent: string | undefined;
    page.on("request", request => {
      if (new URL(request.url()).pathname === "/capture-api") requestTraceparent = request.headers()["traceparent"];
    });
    page.on("worker", worker => workers.push(worker.url()));
    const session = await start(page, "analytics,replay,network", fallback ? "?no-worker=1" : "", "/capture");
    await expect.poll(() => page.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
    await page.waitForTimeout(500);
    await page.locator("#private-input").fill("COMPOSED_INPUT_SECRET");
    await page.locator("#dead").click();
    await page.waitForTimeout(2700);
    await page.locator("#rage").click({ clickCount: 3, delay: 80 });
    await page.waitForTimeout(2700);
    await page.locator("#slow").click();
    await expect(page.locator("#result")).toHaveText("slow response", { timeout: 5000 });
    await page.locator("#api").click();
    await page.locator("#mapped").click();
    await page.locator("#raw").click();
    await page.locator("#console").click();
    await page.locator("#long").click();
    await page.waitForTimeout(500);
    // Repeated leave exercises detector score idempotence without replacing
    // the real browser observers or producers with synthetic record payloads.
    await page.evaluate(() => {
      dispatchEvent(new PageTransitionEvent("pagehide"));
      dispatchEvent(new PageTransitionEvent("pagehide"));
      window.turmeric.instance!.flush();
    });
    const where = `project_id='e2e' AND session_id='${session}'`;
    await expect(async () => {
      const network = await rows(`SELECT * FROM turmeric.network WHERE ${where} AND path='/capture-api'`);
      expect(network).toHaveLength(1);
      expect(network[0]!.status).toBe(500);
      expect(network[0]!.trace_id).toMatch(/^[a-f0-9]{32}$/);
      expect(network[0]!.request_headers.authorization).toBe("[REDACTED:header]");
      expect(network[0]!.response_body).toContain("[REDACTED:email]");
      const responseBody = JSON.parse(JSON.parse(network[0]!.response_body).body);
      expect(responseBody.authorized).toBe(true);
      expect(requestTraceparent).toBeDefined();
      expect(requestTraceparent!.split("-")[1]).toBe(network[0]!.trace_id);
      // Body text obeys the privacy floor even when a random trace ID has a long digit run.
      expect(responseBody.traceparent).toBe(redactText(requestTraceparent!));
      expect(JSON.stringify(network)).not.toMatch(/capture-private@example.com|COMPOSED_AUTH_SECRET/);
      const errors = await rows(`SELECT * FROM turmeric.errors WHERE ${where}`);
      const mapped = errors.find(row => row.message === "composed mapped failure");
      expect(mapped).toBeDefined();
      expect(mapped!.fingerprint).toMatch(/^v1:[a-f0-9]{64}$/);
      expect(JSON.parse(mapped!.symbolicated_stack)).toContainEqual(expect.objectContaining({ in_app: true, original: { source: "src/checkout.ts", function: "submitCheckout", line: 7, column: 1 } }));
      const raw = errors.find(row => row.message === "composed raw failure");
      expect(JSON.parse(raw!.symbolicated_stack)).toContainEqual(expect.objectContaining({ original: null, reason: "missing_map" }));
      const consoleRow = errors.find(row => row.kind === "console" && row.message.includes("composed console failure"));
      expect(consoleRow!.count).toBe(3);
      const vitals = await rows(`SELECT name, value FROM turmeric.vitals WHERE ${where}`);
      expect(vitals.some(row => row.name === "lcp" && row.value > 0)).toBe(true);
      expect(vitals.some(row => ["cls", "inp", "loaf"].includes(row.name))).toBe(true);
      const events = await rows(`SELECT event, properties, trace_id FROM turmeric.events WHERE ${where}`);
      for (const event of ["$rageclick", "$dead_click", "$slow_click", "$api_error_click"]) expect(events.some(row => row.event === event)).toBe(true);
      const apiClick = events.find(row => row.event === "$api_error_click")!;
      const properties = typeof apiClick.properties === "string" ? JSON.parse(apiClick.properties) : apiClick.properties;
      expect(properties.$network_uuid).toBe(network[0]!.uuid);
      expect(apiClick.trace_id).toBe(network[0]!.trace_id);
      const scores = events.filter(row => row.event === "$frustration_score");
      expect(scores).toHaveLength(1);
      const [counts] = await rows(`SELECT sumMerge(error_count) AS errors, sumMerge(console_error_count) AS console, sumMerge(network_error_count) AS network, sumMerge(rageclick_count) AS rage, sumMerge(dead_click_count) AS dead, sumMerge(slow_click_count) AS slow, sumMerge(api_error_click_count) AS api, sumMerge(frustration_weight) AS weight FROM turmeric.sessions WHERE ${where}`);
      expect(Number(counts!.errors)).toBe(2);
      expect(Number(counts!.console)).toBe(3);
      for (const key of ["network", "rage", "dead", "slow", "api"]) expect(Number(counts![key])).toBeGreaterThan(0);
      const [score] = await rows(`SELECT frustration_score FROM turmeric.session_frustration WHERE ${where}`);
      expect(Number(score!.frustration_score)).toBe(Math.min(100, Number(counts!.weight)));
    }).toPass({ timeout: 30_000 });
    await expect(async () => {
      const events = await restored(session);
      expect(events.some(event => event.type === 2)).toBe(true);
      expect(JSON.stringify(events)).toContain(".capture-shared");
      expect(JSON.stringify(events)).not.toContain("COMPOSED_INPUT_SECRET");
      expect(events).toContainEqual(expect.objectContaining({ type: 3, data: expect.objectContaining({ source: 5, text: "*".repeat("COMPOSED_INPUT_SECRET".length) }) }));
    }).toPass({ timeout: 30_000 });
    if (fallback) expect(workers).toEqual([]);
    else expect(workers).toContain(`${edge}/_turmeric/s/${manifest.assets["replay-gzip"]}`);
    expect((await request.delete(`${api}/${session}/replay`, { headers })).status()).toBe(204);
    expect((await request.get(`${api}/${session}/replay`, { headers })).status()).toBe(404);
  });
}

for (const consent of ["analytics", "none", ""]) {
  test(`composed consent ${consent || "undecided"} retains only permitted channels`, async ({ page, request }) => {
    const requests: string[] = [];
    page.on("request", req => requests.push(req.url()));
    await page.context().addCookies([{ name: "stub_auth", value: "1", url: edge }]);
    if (consent) await page.context().addCookies([{ name: "turmeric_consent", value: consent, url: edge }]);
    await page.goto(`${edge}/capture`);
    await page.waitForTimeout(700);
    await page.locator("#mapped").click();
    await page.locator("#console").click();
    await page.locator("#dead").click();
    await page.waitForTimeout(2800);
    await page.evaluate(() => {
      dispatchEvent(new PageTransitionEvent("pagehide"));
      window.turmeric?.instance?.flush();
    });
    if (consent === "analytics") {
      const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
      const where = `project_id='e2e' AND session_id='${session}'`;
      await expect(async () => {
        const errors = await rows(`SELECT kind, count FROM turmeric.errors WHERE ${where}`);
        expect(errors).toContainEqual(expect.objectContaining({ kind: "exception" }));
        expect(errors).toContainEqual({ kind: "console", count: 3 });
        expect((await rows(`SELECT name FROM turmeric.vitals WHERE ${where}`)).some(row => row.name === "lcp")).toBe(true);
        expect((await rows(`SELECT event FROM turmeric.events WHERE ${where}`)).some(row => row.event === "$dead_click")).toBe(true);
      }).toPass({ timeout: 30_000 });
      expect(await rows(`SELECT uuid FROM turmeric.network WHERE ${where}`)).toEqual([]);
      expect((await request.get(`${api}/${session}/replay`, { headers })).status()).toBe(404);
    } else if (!consent) {
      const config = await page.locator("#turmeric-config").textContent();
      expect(JSON.parse(config!).cookieless).toBe(true);
      const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
      await page.goto("about:blank");
      await expect(async () => {
        expect((await rows(`SELECT event FROM turmeric.events WHERE project_id='e2e' AND session_id='${session}'`)).some(row => row.event === "$pageview")).toBe(true);
      }).toPass({ timeout: 30_000 });
      for (const table of ["network", "errors", "replay_index"]) expect(await rows(`SELECT session_id FROM turmeric.${table} WHERE project_id='e2e' AND session_id='${session}'`)).toEqual([]);
      expect(await rows(`SELECT event FROM turmeric.events WHERE project_id='e2e' AND session_id='${session}' AND event IN ('$dead_click', '$rageclick', '$frustration_score')`)).toEqual([]);
    } else {
      expect(await page.locator("#turmeric-config").count()).toBe(0);
      expect(requests.some(url => url.includes("/_turmeric/"))).toBe(false);
    }
    expect(requests.some(url => url.endsWith(manifest.assets.recorder))).toBe(false);
    expect(requests.some(url => url.includes("/_turmeric/r?"))).toBe(false);
  });
}

test("composed cross-origin base uses effective destination privacy", async ({ page }) => {
  test.setTimeout(60_000);
  const session = await start(page, "analytics,replay,network", "?base=1", "/capture");
  const outgoing = page.waitForRequest(req => req.url() === "http://127.0.0.1:4173/capture-api");
  await page.locator("#api").click();
  expect((await outgoing).headers()["traceparent"]).toBeUndefined();
  await expect(async () => {
    await page.evaluate(() => window.turmeric.instance!.flush());
    const network = await rows(`SELECT url, request_body, response_body, trace_id FROM turmeric.network WHERE project_id='e2e' AND session_id='${session}' AND initiator='fetch'`);
    expect(network).toContainEqual({ url: "http://127.0.0.1:4173/capture-api", request_body: "null", response_body: "null", trace_id: "" });
  }).toPass({ timeout: 30_000 });
});
