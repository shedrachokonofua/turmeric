import { afterEach, beforeEach, expect, spyOn, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import type { Batch, Event } from "../src/wire.gen.ts";
import { init, type TurmericOptions } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";

const INGEST = "https://ingest.example.test";
const CLAIMS = { kid: "k1", project: "cookieless", origin: INGEST, iat: 1, exp: 4_000_000_000 };
function tokenFor(session_id: string): string {
  const claims = { ...CLAIMS, session_id, iat: 1, exp: 4_000_000_000 };
  return `tmt1.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.signature`;
}

const TOKEN = tokenFor("0199f24c-0000-7000-8000-000000000001");

beforeEach(() => {
  localStorage.clear();
  document.cookie = "turmeric_sid=; Path=/; Max-Age=0";
});

afterEach(() => {
  document.cookie = "turmeric_sid=; Path=/; Max-Age=0";
});

async function decodeGzipBatch(body: BodyInit): Promise<Batch> {
  const bytes = new Uint8Array(await new Response(body).arrayBuffer());
  const text = await new Response(new Response(bytes).body!.pipeThrough(new DecompressionStream("gzip"))).text();
  return JSON.parse(text) as Batch;
}

function eventsOf(sent: Batch[]): Event[] {
  return sent.flatMap((b) => b.events);
}

async function cookieless(overrides: Partial<TurmericOptions> = {}) {
  const sent: Batch[] = [];
  const turmeric = await init({
    token: TOKEN,
    ingestUrl: INGEST,
    renewUrl: "/_turmeric/renew",
    cookieless: true,
    setInterval: () => 0,
    autocapture: false,
    navigation: false,
    fetch: async (url, request) => {
      if (String(url).endsWith("/_turmeric/renew")) {
        const session = JSON.parse(request.body as string).session_id as string;
        return Response.json({ token: tokenFor(session), session_id: session, exp: 4_000_000_000 });
      }
      sent.push(await decodeGzipBatch(request.body as BodyInit));
      return new Response(null, { status: 200 });
    },
    ...overrides,
  });
  return { turmeric, sent };
}

test("cookieless init touches no localStorage, no cookie and no IndexedDB", async () => {
  const setItem = spyOn(Storage.prototype, "setItem");
  const getItem = spyOn(Storage.prototype, "getItem");
  const removeItem = spyOn(Storage.prototype, "removeItem");
  const open = spyOn(IDBFactory.prototype, "open");
  const cookieWrites: string[] = [];
  Object.defineProperty(document, "cookie", {
    configurable: true,
    get: () => "",
    set: (value: string) => { cookieWrites.push(value); },
  });
  try {
    const { turmeric, sent } = await cookieless();
    turmeric.identify("user-1");
    turmeric.capture("signup");
    turmeric.reset();
    turmeric.capture("after-reset");
    await turmeric.flush();
    expect(setItem).not.toHaveBeenCalled();
    expect(getItem).not.toHaveBeenCalled();
    expect(removeItem).not.toHaveBeenCalled();
    expect(open).not.toHaveBeenCalled();
    expect(cookieWrites).toEqual([]);
    expect(eventsOf(sent).length).toBeGreaterThan(0);
  } finally {
    setItem.mockRestore();
    getItem.mockRestore();
    removeItem.mockRestore();
    open.mockRestore();
    Reflect.deleteProperty(document, "cookie");
  }
});

test("the distinct id is the session id, so an anonymous visitor is never stored", async () => {
  const { turmeric, sent } = await cookieless();
  expect(turmeric.getDistinctId()).toBe(turmeric.getSessionId());
  turmeric.capture("signup");
  await turmeric.flush();
  const [event] = eventsOf(sent);
  expect(event!.distinct_id).toBe(event!.session_id);
});

test("reset rotates the in-memory session and nothing persists", async () => {
  const { turmeric } = await cookieless();
  const before = turmeric.getSessionId();
  turmeric.reset();
  expect(turmeric.getSessionId()).not.toBe(before);
  expect(localStorage.length).toBe(0);
});

test("sample_rate 0 delivers nothing and invokes no before_send", async () => {
  let hooked = 0;
  const { turmeric, sent } = await cookieless({
    sampleRate: 0,
    before_send: (event) => {
      hooked += 1;
      return event;
    },
  });
  turmeric.capture("signup");
  turmeric.capture("other");
  await turmeric.flush();
  expect(eventsOf(sent)).toEqual([]);
  expect(hooked).toBe(0);
});

test("sample_rate 1 delivers every captured event", async () => {
  const { turmeric, sent } = await cookieless({ sampleRate: 1 });
  turmeric.capture("signup");
  await turmeric.flush();
  expect(eventsOf(sent).map((e) => e.event)).toContain("signup");
});

test("a sampling drop does not advance the session", async () => {
  let now = Date.UTC(2026, 9, 20, 12, 0, 0);
  const { turmeric, sent } = await cookieless({ sampleRate: 0, clock: () => now });
  const first = turmeric.getSessionId();
  now += 31 * 60 * 1000;
  turmeric.capture("unsampled");
  await turmeric.flush();
  expect(eventsOf(sent)).toEqual([]);
  expect(turmeric.getSessionId()).not.toBe(first);
});

test("an idle cookieless session rotates to a fresh id that every later event carries", async () => {
  let now = Date.UTC(2026, 9, 20, 12, 0, 0);
  const { turmeric, sent } = await cookieless({ clock: () => now });
  turmeric.capture("before");
  const first = turmeric.getSessionId();
  now += 31 * 60 * 1000;
  turmeric.capture("after");
  await turmeric.flush();
  const after = eventsOf(sent).find((e) => e.event === "after")!;
  expect(after.session_id).not.toBe(first);
  expect(after.distinct_id).toBe(after.session_id);
});
