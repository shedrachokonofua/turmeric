import { test, expect, type Page, type BrowserContext, type Request as PlaywrightRequest, type APIRequestContext } from "@playwright/test";
import { createHash } from "node:crypto";
import type { Turmeric, TurmericOptions } from "../../sdk/browser/src/index";

test.skip(process.env.TURMERIC_E2E_SKIP === "1", "TURMERIC_NATS_URL/TURMERIC_CLICKHOUSE_URL/TURMERIC_S3_ENDPOINT not set");
test.skip(process.env.TURMERIC_E2E_EDGE_SKIP === "1", "TURMERIC_CADDY_BIN is not an existing executable");

const GATED = "http://127.0.0.1:4174";
const UNGATED = "http://127.0.0.1:4175";
const PLAIN = "http://127.0.0.1:4180";
const AUTH_STUB = "http://127.0.0.1:4181/__auth";
const API = "http://127.0.0.1:8082";
const API_TOKEN = process.env.TURMERIC_E2E_API_TOKEN!;
const RELEASE = "e2e-1";
const AUTH_USER = "ada@example.com";

// Within the 90 s test timeout: a 20 s token renews at 16 s (80% of its TTL).
const RENEW_WITHIN_MS = 30_000;

declare global {
  interface Window {
    turmeric: ((options: TurmericOptions) => Promise<Turmeric>) & { instance?: Turmeric };
  }
}

interface StoredEvent {
  event: string;
  distinct_id: string;
  session_id: string;
  release: string;
}

// The JSON config the edge injects; only the fields these tests read are typed.
interface InjectedConfig {
  token: string;
  session_id: string;
  cookieless: boolean;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function parseInjected(value: unknown): InjectedConfig {
  if (!isRecord(value) || typeof value.token !== "string" || typeof value.session_id !== "string" || typeof value.cookieless !== "boolean") {
    throw new Error("injected turmeric config does not match the contract");
  }
  return { token: value.token, session_id: value.session_id, cookieless: value.cookieless };
}

function parseRenewed(value: unknown): { token: string; session_id: string } {
  if (!isRecord(value) || typeof value.token !== "string" || typeof value.session_id !== "string") {
    throw new Error("renew response does not match the contract");
  }
  return { token: value.token, session_id: value.session_id };
}

function renewedSessionOf(request: PlaywrightRequest): string {
  const body: unknown = JSON.parse(request.postData() ?? "null");
  if (!isRecord(body) || typeof body.session_id !== "string") throw new Error("renew request has no session_id");
  return body.session_id;
}

function tokenOf(url: string): string | null {
  return new URL(url).searchParams.get("t");
}

function sessionOf(url: string): string | null {
  try {
    const token = tokenOf(url);
    if (token === null) return null;
    const encoded = token.split(".")[1];
    if (encoded === undefined) return null;
    const payload: unknown = JSON.parse(Buffer.from(encoded, "base64url").toString());
    return isRecord(payload) && typeof payload.session_id === "string" ? payload.session_id : null;
  } catch {
    return null;
  }
}

// Cookies are set per context before navigation: the stub cookie passes forward_auth,
// and turmeric_consent selects the consent mode the edge evaluates.
async function authenticate(context: BrowserContext, consent?: string) {
  const cookies = [{ name: "stub_auth", value: "1", domain: "127.0.0.1", path: "/" }];
  if (consent !== undefined) cookies.push({ name: "turmeric_consent", value: consent, domain: "127.0.0.1", path: "/" });
  await context.addCookies(cookies);
}

async function readInjected(page: Page): Promise<InjectedConfig> {
  const text = await page.locator("script#turmeric-config").textContent();
  return parseInjected(JSON.parse(text ?? "null"));
}

async function storedEvents(request: APIRequestContext, session: string): Promise<StoredEvent[]> {
  const response = await request.get(`${API}/api/v1/events?session_id=${encodeURIComponent(session)}&limit=500`, {
    headers: { Authorization: `Bearer ${API_TOKEN}` },
  });
  expect(response.status()).toBe(200);
  const body: unknown = await response.json();
  if (!isRecord(body) || !Array.isArray(body.events)) throw new Error("events response does not match the contract");
  return body.events as StoredEvent[];
}

test.describe("edge-injected SDK behind Caddy", () => {
  test("unauthorized requests are rejected before authenticated delivery is tested", async ({ request, page, context }) => {
    test.setTimeout(90000);
    expect((await request.get(AUTH_STUB)).status()).toBe(401);
    expect((await request.get(AUTH_STUB, { headers: { Cookie: "stub_auth=0" } })).status()).toBe(401);
    expect((await request.get(AUTH_STUB, { headers: { Cookie: "stub_auth=1" } })).status()).toBe(200);

    const denied = await request.get(`${GATED}/`);
    expect(denied.status()).toBe(401);
    expect(await denied.text()).not.toContain("turmeric-config");

    await authenticate(context, "analytics");
    await page.goto(`${GATED}/`);
    await expect(page.locator("#buy-button")).toBeVisible();
  });

  test("(a) one JSON config, one same-origin SRI script, and an immutable script body that matches the hash", async ({ page, context, request }) => {
    test.setTimeout(90000);
    await authenticate(context, "analytics");
    const scriptFetch = page.waitForResponse(response => response.url().includes("/_turmeric/s/") && response.request().method() === "GET");
    await page.goto(`${GATED}/`);
    expect((await scriptFetch).status()).toBe(200);

    expect(await page.locator("script#turmeric-config").count()).toBe(1);
    const scripts = page.locator('script[data-turmeric="v1"][src]');
    expect(await scripts.count()).toBe(1);
    const src = await scripts.getAttribute("src");
    expect(src).toMatch(/^\/_turmeric\/s\/[0-9a-f]{16}\.js$/);
    const integrity = await scripts.getAttribute("integrity");
    expect(integrity).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/);

    const traceparent = await page.locator('meta[name="traceparent"]').getAttribute("content");
    expect(traceparent).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/);

    const asset = await request.get(`${GATED}${src}`, { headers: { Cookie: "stub_auth=1" } });
    expect(asset.status()).toBe(200);
    expect(asset.headers()["content-type"]).toContain("text/javascript");
    expect(asset.headers()["cache-control"]).toBe("public, max-age=31536000, immutable");
    const digest = createHash("sha384").update(await asset.body()).digest("base64");
    expect(integrity).toBe(`sha384-${digest}`);
  });

  test("(b) a click flushed over fetch reaches the API under the token user with the release", async ({ page, context, request }) => {
    test.setTimeout(90000);
    await authenticate(context, "analytics");
    await page.goto(`${GATED}/`);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    const session = await page.evaluate(() => window.turmeric.instance!.getSessionId());

    const ingest = page.waitForResponse(response => response.url().startsWith(`${GATED}/_turmeric/e?`) && response.request().method() === "POST");
    await page.getByRole("button", { name: "Buy", exact: true }).click();
    await page.evaluate(() => window.turmeric.instance!.flush());
    expect((await ingest).status()).toBe(200);

    await expect(async () => {
      const events = await storedEvents(request, session);
      expect(events.some(e => e.event === "$pageview")).toBe(true);
      expect(events.some(e => e.event === "$autocapture")).toBe(true);
      for (const event of events) {
        expect(event.distinct_id).toBe(AUTH_USER);
        expect(event.release).toBe(RELEASE);
      }
    }).toPass({ timeout: 60000, intervals: [250, 500, 1000] });
  });

  test("(c) reset in renew mode starts a new session that renew and ingest both bind", async ({ page, context, request }) => {
    test.setTimeout(90000);
    await authenticate(context, "analytics");
    await page.goto(`${GATED}/`);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    const before = await page.evaluate(() => window.turmeric.instance!.getSessionId());

    const renewRequest = page.waitForRequest(req => req.url() === `${GATED}/_turmeric/renew` && req.method() === "POST");
    const renewResponse = page.waitForResponse(res => res.url() === `${GATED}/_turmeric/renew`);
    // Registered before the reset, these waits also match the initial
    // pageview ingest under the injected session; only later requests
    // are post-reset.
    await page.evaluate(() => window.turmeric.instance!.reset());
    const after = await page.evaluate(() => window.turmeric.instance!.getSessionId());
    const ingestRequest = page.waitForRequest(req => req.url().startsWith(`${GATED}/_turmeric/e?`) && req.method() === "POST" && sessionOf(req.url()) === after);
    const ingestResponse = page.waitForResponse(res => res.url().startsWith(`${GATED}/_turmeric/e?`) && sessionOf(res.url()) === after);
    await page.getByRole("button", { name: "Buy", exact: true }).click();
    await page.evaluate(() => window.turmeric.instance!.flush());

    expect(after).not.toBe(before);
    expect(renewedSessionOf(await renewRequest)).toBe(after);
    const renewed = parseRenewed(await (await renewResponse).json());
    expect(renewed.session_id).toBe(after);
    expect((await renewResponse).status()).toBe(200);
    expect((await ingestResponse).status()).toBe(200);
    expect(tokenOf((await ingestRequest).url())).toBe(renewed.token);

    await expect(async () => {
      const events = await storedEvents(request, after);
      expect(events.length).toBeGreaterThan(0);
      for (const event of events) expect(event.session_id).toBe(after);
    }).toPass({ timeout: 60000, intervals: [250, 500, 1000] });
  });

  test("(d) a 20 s token renews proactively, and a later batch uses the renewed token", async ({ page, context }) => {
    test.setTimeout(90000);
    await authenticate(context, "analytics");
    const renewResponse = page.waitForResponse(res => res.url() === `${GATED}/_turmeric/renew` && res.request().method() === "POST", { timeout: RENEW_WITHIN_MS });
    await page.goto(`${GATED}/`);
    const injected = await readInjected(page);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);

    const renewed = await renewResponse;
    expect(renewed.status()).toBe(200);
    const renewedBody = parseRenewed(await renewed.json());
    expect(renewedBody.token).not.toBe(injected.token);

    const ingest = page.waitForRequest(req => req.url().startsWith(`${GATED}/_turmeric/e?`) && req.method() === "POST");
    await page.getByRole("button", { name: "Buy", exact: true }).click();
    await page.evaluate(() => window.turmeric.instance!.flush());
    const used = tokenOf((await ingest).url());
    expect(used).not.toBe(injected.token);
    expect(used).toBe(renewedBody.token);
  });

  test("(e) turmeric_consent=none injects nothing and sends no /_turmeric request over 5 s", async ({ page, context }) => {
    test.setTimeout(90000);
    await authenticate(context, "none");
    const turmericRequests: string[] = [];
    page.on("request", req => {
      if (new URL(req.url()).pathname.startsWith("/_turmeric/")) turmericRequests.push(req.url());
    });
    await page.goto(`${GATED}/`);
    await expect(page.locator("#buy-button")).toBeVisible();
    expect(await page.locator("[data-turmeric]").count()).toBe(0);
    expect(await page.evaluate(() => typeof window.turmeric)).toBe("undefined");
    await page.waitForTimeout(5000);
    expect(turmericRequests).toEqual([]);
  });

  test("(f) the ungated site serves the plain fixture byte-for-byte with no injection", async ({ request, page }) => {
    test.setTimeout(90000);
    const served = await (await request.get(`${UNGATED}/`)).text();
    expect(served).not.toContain("turmeric-config");
    expect(served).toBe(await (await request.get(`${PLAIN}/`)).text());
    await page.goto(`${UNGATED}/`);
    expect(await page.evaluate(() => typeof window.turmeric)).toBe("undefined");
  });

  test("(g) the upstream never receives /_turmeric/* paths", async ({ page, context, request }) => {
    test.setTimeout(90000);
    await authenticate(context, "analytics");
    await page.goto(`${GATED}/`);
    await page.waitForFunction(() => window.turmeric?.instance !== undefined);
    await page.getByRole("button", { name: "Buy", exact: true }).click();
    await page.evaluate(() => window.turmeric.instance!.flush());
    await page.waitForTimeout(1000);
    const paths = await (await request.get(`${PLAIN}/__paths`)).json() as string[];
    expect(paths.filter(path => path.startsWith("/_turmeric/"))).toEqual([]);
  });
});
