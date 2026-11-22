import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { Turmeric, TurmericOptions } from "../../sdk/browser/src/index";
import { PROJECT } from "../project";

// M4 composed acceptance: a browser session on the second Caddy site, through
// the deployed ingest, worker and API. Item 84 landed (schema/005), so the
// sessions.pageview_count assertion is unconditional.
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");

const SITE_B = "http://127.0.0.1:4177";
const API = "http://127.0.0.1:8082";
const INGEST = "http://127.0.0.1:8081";
// Ingest snapshots signing keys for a fixed 60 s (ProjectCache::new). The
// assertion waits that out so rejection proves revocation, not a stale cache.
const INGEST_CACHE_TTL_MS = 60_000;
const POLL_MS = 30_000;

const projectB = process.env.TURMERIC_E2E_PROJECT_B_ID!;
const chB = process.env.TURMERIC_E2E_PROJECT_B_CH!;
const tokenB = process.env.TURMERIC_E2E_PROJECT_B_API_TOKEN!;
const tokenA = process.env.TURMERIC_E2E_API_TOKEN!;
const credentialB = process.env.TURMERIC_E2E_PROJECT_B_EDGE_CREDENTIAL!;
const roA = { user: process.env.TURMERIC_E2E_CH_USER_A!, password: process.env.TURMERIC_E2E_CH_PASSWORD_A! };
const roB = { user: process.env.TURMERIC_E2E_CH_USER_B!, password: process.env.TURMERIC_E2E_CH_PASSWORD_B! };

interface Row { [column: string]: string | number }

const binary = process.env.TURMERIC_BIN ?? resolve("..", process.env.CARGO_TARGET_DIR ?? "target", "debug/turmeric");

async function clickhouse<T = Row>(query: string, who?: { user: string; password: string }): Promise<T[]> {
  const response = await fetch(process.env.TURMERIC_CLICKHOUSE_URL!, {
    method: "POST",
    headers: who === undefined ? {} : { "X-ClickHouse-User": who.user, "X-ClickHouse-Key": who.password },
    body: `${query} FORMAT JSONEachRow`,
  });
  expect(response.ok, await response.clone().text()).toBe(true);
  const text = (await response.text()).trim();
  return text ? text.split("\n").map(line => JSON.parse(line) as T) : [];
}

function mint(session: string, kid: string): string {
  return execFileSync(binary, [
    "--config", "turmeric.e2e.toml", "token", "mint",
    "--project", projectB, "--origin", SITE_B, "--session-id", session, "--kid", kid, "--ttl-secs", "600",
  ], { encoding: "utf8", timeout: 30_000 }).trim();
}

async function probe(token: string, session: string): Promise<number> {
  const ts = new Date().toISOString();
  const response = await fetch(`${INGEST}/_turmeric/e?t=${token}`, {
    method: "POST",
    headers: { Origin: SITE_B, "Content-Type": "application/json" },
    body: JSON.stringify({
      batch_id: crypto.randomUUID(), sent_at: ts, attempt: 1,
      sdk: { name: "turmeric-js", version: "0.1.0" },
      events: [{ uuid: crypto.randomUUID(), ts, distinct_id: "control-plane", session_id: session, event: "control-plane-probe", properties: {} }],
    }),
  });
  return response.status;
}

async function problem(request: APIRequestContext, token: string, path: string): Promise<{ status: number; type: string }> {
  const response = await request.get(`${API}${path}`, { headers: { Authorization: `Bearer ${token}` } });
  const body = await response.json();
  return { status: response.status(), type: String(body.type ?? "") };
}

test("second project is isolated from browser through Caddy, ingest, worker and API", async ({ browser, request }) => {
  // Three deliberate 65 s ingest-cache waits plus the bounded polls put this
  // spec's worst case above the old 420 s cap. On a loaded runner that cap
  // fired before a poll could report its own failure. This is a correctness
  // test, not a latency budget; keep the backstop above the bounded waits.
  test.setTimeout(720_000);
  const beforeA = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${PROJECT.slug}'`))[0]?.n ?? 0);
  const context = await browser.newContext();
  let session = "";
  let page: Page | undefined;
  try {
    await context.addCookies([
      { name: "stub_auth", value: "1", url: SITE_B },
      { name: "turmeric_consent", value: "analytics,replay", url: SITE_B },
    ]);
    page = await context.newPage();
    await page.goto(`${SITE_B}/`);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    session = await page.evaluate(() => window.turmeric.instance!.getSessionId());
    await page.locator("#buy-button").click();
    await page.evaluate(() => window.turmeric.instance!.flush());

    await expect(async () => {
      const names = (await clickhouse(`SELECT event FROM turmeric.events WHERE project_id='${chB}' AND session_id='${session}'`)).map(row => row.event);
      expect(names).toEqual(expect.arrayContaining(["$pageview", "$autocapture"]));
    }).toPass({ timeout: POLL_MS });
    expect(Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${PROJECT.slug}'`))[0]?.n ?? 0)).toBe(beforeA);
    expect(Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${PROJECT.slug}' AND session_id='${session}'`))[0]?.n ?? 0)).toBe(0);

    const bEvents = `/api/v1/events?project=${chB}&session_id=${session}`;
    const bReplay = `/api/v1/projects/${chB}/sessions/${session}/replay`;
    expect(await problem(request, tokenA, bEvents)).toEqual({ status: 404, type: "about:blank" });
    expect(await problem(request, tokenA, bReplay)).toEqual({ status: 404, type: "about:blank" });
    const own = await request.get(`${API}${bEvents}`, { headers: { Authorization: `Bearer ${tokenB}` } });
    expect(own.status()).toBe(200);
    expect((await own.json()).events.map((event: { event: string }) => event.event)).toEqual(expect.arrayContaining(["$pageview", "$autocapture"]));
    await expect(async () => {
      const replay = await request.get(`${API}${bReplay}`, { headers: { Authorization: `Bearer ${tokenB}` } });
      expect(replay.status()).toBe(200);
      expect(replay.headers()["content-type"]).toContain("application/x-ndjson");
      expect(replay.headers()["x-replay-gaps"]).toBeUndefined();
      const body = await replay.text();
      expect(body.endsWith("\n")).toBe(true);
      const records = body.trimEnd().split("\n").map(line => JSON.parse(line));
      expect(records.some(record => record.type === 2)).toBe(true);
    }).toPass({ timeout: POLL_MS });

    expect((await clickhouse(`SELECT event FROM turmeric.events WHERE session_id='${session}'`, roB)).map(row => row.event))
      .toEqual(expect.arrayContaining(["$pageview", "$autocapture"]));
    expect(await clickhouse(`SELECT event FROM turmeric.events WHERE project_id='${chB}'`, roA)).toEqual([]);
    expect(await clickhouse(`SELECT event FROM turmeric.events WHERE session_id='${session}'`, roA)).toEqual([]);
    expect(await clickhouse(`SELECT event FROM turmeric.events WHERE project_id='${PROJECT.slug}'`, roB)).toEqual([]);

    await expect(async () => {
      const merged = (await clickhouse<{ pageviews: string; events: string }>(
        `SELECT sumMerge(pageview_count) AS pageviews, countMerge(event_count) AS events FROM turmeric.sessions WHERE project_id='${chB}' AND session_id='${session}'`,
      ))[0];
      const storedPageviews = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${chB}' AND session_id='${session}' AND event='$pageview'`))[0]?.n ?? 0);
      const storedEvents = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${chB}' AND session_id='${session}'`))[0]?.n ?? 0);
      expect(Number(merged?.pageviews ?? 0)).toBe(storedPageviews);
      expect(storedPageviews).toBeGreaterThanOrEqual(1);
      expect(Number(merged?.events ?? 0)).toBe(storedEvents);
    }).toPass({ timeout: POLL_MS });

    const detail = await (await request.get(`${API}/api/v1/projects/${projectB}`, { headers: { Authorization: `Bearer ${tokenB}` } })).json();
    const oldKid = detail.signing_key.kid as string;
    const rotated = await request.post(`${API}/api/v1/projects/${projectB}/signing-keys:rotate`, { headers: { Authorization: `Bearer ${tokenB}` } });
    expect(rotated.status()).toBe(201);
    const newKid = (await rotated.json()).kid as string;
    expect(newKid).not.toBe(oldKid);

    let edgeMaxAgeSecs = 0;
    await expect(async () => {
      const edge = await (await fetch(`${API}/api/v1/edge/config`, {
        headers: { Authorization: `Bearer ${credentialB}`, "X-Turmeric-Project": projectB },
      })).json();
      expect(edge.signing_key.kid).toBe(newKid);
      edgeMaxAgeSecs = edge.max_age_secs;
    }).toPass({ timeout: 15_000 });
    const fresh = await context.newPage();
    await expect(async () => {
      const response = await fresh.goto(`${SITE_B}/rotate?rotated=${newKid}`);
      expect(response?.status()).toBe(200);
      const claims = JSON.parse(atob(JSON.parse((await fresh.locator("#turmeric-config").textContent())!).token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/")));
      expect(claims.kid).toBe(newKid);
    }).toPass({ timeout: edgeMaxAgeSecs * 1000 + 15_000 });
    await fresh.close();

    const retained = mint(session, oldKid);
    const current = mint(session, newKid);
    // Rotation keeps the previous key, but the new kid is absent from the
    // ingest snapshot until the 60 s TTL expires. The edge config above only
    // proves the edge refreshed.
    await delay(INGEST_CACHE_TTL_MS + 5_000);
    expect(await probe(retained, session)).toBe(200);
    expect(await probe(current, session)).toBe(200);

    const revoke = await request.post(`${API}/api/v1/projects/${projectB}/signing-keys/${oldKid}/revoke`, { headers: { Authorization: `Bearer ${tokenB}`, "If-Match": "*" } });
    expect(revoke.status()).toBe(204);
    await delay(INGEST_CACHE_TTL_MS + 5_000);
    expect(await probe(retained, session)).toBe(401);
    expect(await probe(current, session)).toBe(200);

    const usage = Number((await clickhouse<{ events: string }>(`SELECT sum(events) AS events FROM turmeric.usage_daily WHERE project_id='${chB}' AND day=today()`))[0]?.events ?? 0);
    const events = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${chB}'`))[0]?.n ?? 0);
    const cap = Math.max(usage, events);
    expect(cap).toBeGreaterThan(0);
    detail.settings.max_events_per_day = cap;
    const patched = await request.patch(`${API}/api/v1/projects/${projectB}`, {
      headers: { Authorization: `Bearer ${tokenB}`, "If-Match": "*" },
      data: { settings: detail.settings },
    });
    expect(patched.status()).toBe(200);
    await delay(INGEST_CACHE_TTL_MS + 5_000);

    const projectA = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${PROJECT.slug}'`))[0]?.n ?? 0);
    const rejected = page.waitForResponse(response => response.url().startsWith(`${SITE_B}/_turmeric/e?`) && response.status() === 429);
    await page.goto(`${SITE_B}/`);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    await page.locator("#buy-button").click();
    await page.evaluate(() => window.turmeric.instance!.flush());
    expect((await rejected).status()).toBe(429);
    await expect(async () => {
      const warnings = await clickhouse(`SELECT reason FROM turmeric.ingestion_warnings WHERE project_id='${chB}' AND reason='events_rejected'`);
      expect(warnings.length).toBeGreaterThan(0);
    }).toPass({ timeout: POLL_MS + 60_000 });
    await page.goto("http://127.0.0.1:4174/");
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    await page.locator("#buy-button").click();
    await page.evaluate(() => window.turmeric.instance!.flush());
    await expect(async () => {
      const after = Number((await clickhouse(`SELECT count() n FROM turmeric.events WHERE project_id='${PROJECT.slug}'`))[0]?.n ?? 0);
      expect(after).toBeGreaterThan(projectA);
    }).toPass({ timeout: POLL_MS });
  } finally {
    await context.close();
  }
});

declare global {
  interface Window {
    turmeric: ((options: TurmericOptions) => Promise<Turmeric>) & { instance?: Turmeric };
  }
}

