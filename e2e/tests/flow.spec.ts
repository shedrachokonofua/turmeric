import { test, expect } from "@playwright/test";

test.skip(process.env.TURMERIC_E2E_SKIP === "1", "TURMERIC_NATS_URL/TURMERIC_CLICKHOUSE_URL/TURMERIC_S3_ENDPOINT not set");

declare global {
  interface Window {
    __ready: boolean;
    __turmeric: { getSessionId(): string; flush(): Promise<void> };
  }
}

interface StoredEvent {
  uuid: string;
  event: string;
  session_id: string;
  ts: string;
  properties: Record<string, any>;
}

test("fixture events survive offline replay and reach the embedded UI API", async ({ page, context, request }) => {
  test.setTimeout(90000);
  const query = new URLSearchParams({ token: process.env.TURMERIC_E2E_TOKEN!, ingestUrl: "http://127.0.0.1:8081" });
  await page.goto(`/?${query}`);
  await page.waitForFunction(() => window.__ready);
  await page.getByRole("button", { name: "Buy", exact: true }).click();
  await page.getByRole("link", { name: "SPA Route Navigation" }).click();
  await expect(page).toHaveURL("http://127.0.0.1:4173/spa-nav");
  await page.evaluate(() => window.__turmeric.flush());
  await context.setOffline(true);
  await page.getByRole("button", { name: "Offline Button" }).click();
  // More than two real flush intervals lets the failed batch enter IndexedDB.
  await page.waitForTimeout(2500);
  const replayAccepted = page.waitForResponse(response => response.url().startsWith("http://127.0.0.1:8081/_turmeric/e?") && response.status() === 200);
  const backOnlineAt = Date.now();
  await context.setOffline(false);
  await replayAccepted;
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  await page.waitForFunction(() => window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1);
  const session = await page.evaluate(() => window.__turmeric.getSessionId());
  // Chromium automation closes tabs without pagehide; navigate away to run the real unload beacon.
  await page.goto("about:blank");
  await page.close({ runBeforeUnload: true });

  const headers = { Authorization: "Bearer e2e-api-token" };
  let events: StoredEvent[] = [];
  await expect(async () => {
    const response = await request.get(`http://127.0.0.1:8082/api/v1/events?session_id=${encodeURIComponent(session)}&limit=500`, { headers });
    expect(response.status()).toBe(200);
    const body = await response.json();
    events = body.events;
    expect(body.next_cursor).toBeNull();
    const views = events.filter(e => e.event === "$pageview");
    expect(views).toHaveLength(2);
    expect(views.map(e => new URL(e.properties.$current_url).pathname).sort()).toEqual(["/", "/spa-nav"]);
    const buys = events.filter(e => e.event === "$autocapture" && e.properties.$el_name === "Buy");
    const offline = events.filter(e => e.event === "$autocapture" && e.properties.$el_name === "Offline Button");
    expect(buys).toHaveLength(1);
    expect(offline).toHaveLength(1);
    expect(buys[0]!.properties.$event_type).toBe("click");
    const elements = buys[0]!.properties.$elements as { tag: string; nth_child: number }[];
    expect(elements[0]!.tag).toBe("button");
    const ancestors = elements.slice(1).filter(e => e.tag === "div");
    expect(ancestors.length).toBeGreaterThanOrEqual(2);
    for (const ancestor of ancestors) expect(ancestor.nth_child).toBeGreaterThanOrEqual(1);
    expect(offline[0]!.properties.$delivery_attempt).toBeGreaterThanOrEqual(2);
    expect(Date.parse(offline[0]!.ts)).toBeLessThan(backOnlineAt);
    const leaves = events.filter(e => e.event === "$pageleave" && new URL(e.properties.$current_url).pathname === "/spa-nav");
    expect(leaves).toHaveLength(1);
    expect(leaves[0]!.properties.$scroll_depth).toBeGreaterThanOrEqual(90);
    expect(new Set(events.map(e => e.uuid)).size).toBe(events.length);
    expect(events.every(e => e.session_id === session)).toBe(true);
  }).toPass({ timeout: 60000, intervals: [250, 500, 1000] });

  const counts = await request.get("http://127.0.0.1:8082/api/v1/events/counts?interval=minute", { headers });
  expect(counts.status()).toBe(200);
  expect((await counts.json()).series.some((series: { event: string }) => series.event === "$autocapture")).toBe(true);
  const app = await request.get("http://127.0.0.1:8082/app/");
  expect(app.status()).toBe(200);
  expect(app.headers()["content-type"]).toContain("text/html");
  const html = await app.text();
  expect(html).not.toContain("Turmeric UI not built");
  const asset = html.match(/(?:["'])(\/app\/_app\/[^"']+)/)?.[1];
  expect(asset).toBeTruthy();
  expect((await request.get(`http://127.0.0.1:8082${asset}`)).status()).toBe(200);
});
