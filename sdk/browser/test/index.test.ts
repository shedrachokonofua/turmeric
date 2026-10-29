import { beforeEach, describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { init, type TurmericOptions } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";
import { SESSION_KEY } from "../src/session.ts";
import { uuidv7 } from "../src/identity.ts";
import type { Batch, Event } from "../src/wire.gen.ts";
import { recordMetric, type VitalsOptions } from "../src/vitals.ts";

beforeEach(() => {
  localStorage.clear();
  document.cookie = "turmeric_sid=; Path=/; Max-Age=0";
});

const INGEST = "https://ingest.example.test";
const TOKEN = "tmt1.payload.signature";

test("rollover-triggering INP uses the new session despite capture listener delay", async () => {
  let now = Date.now();
  const { turmeric } = await instance({ clock: () => now, features: { vitals: true }, schedule: () => {} });
  const oldSession = turmeric.getSessionId();
  now += 30 * 60 * 1000 + 100;
  const interactionTime = now - performance.timeOrigin;
  now += 5;
  turmeric.capture("click");
  const newSession = turmeric.getSessionId();
  expect(newSession).not.toBe(oldSession);
  const options = Reflect.get(globalThis, Symbol.for("turmeric.vitals")).options as VitalsOptions;
  const record = recordMetric(options, { name: "INP", value: 80, attribution: { interactionTime } });
  expect(record?.session_id).toBe(newSession);
});

async function decodeGzipBatch(body: BodyInit): Promise<Batch> {
  const bytes = new Uint8Array(await new Response(body).arrayBuffer());
  const text = await new Response(new Response(bytes).body!.pipeThrough(new DecompressionStream("gzip"))).text();
  return JSON.parse(text) as Batch;
}

async function instance(overrides: Partial<TurmericOptions> = {}) {
  const sent: Batch[] = [];
  const turmeric = await init({
    token: TOKEN,
    ingestUrl: INGEST,
    setInterval: () => 0,
    outbox: await openOutbox(new IDBFactory()),
    autocapture: false,
    navigation: false,
    fetch: async (_url, init) => {
      sent.push(await decodeGzipBatch(init.body as BodyInit));
      return new Response(null, { status: 200 });
    },
    ...overrides,
  });
  return { turmeric, sent };
}

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error("condition not met before timeout");
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function eventsOf(sent: Batch[]) {
  return sent.flatMap((b) => b.events);
}

describe("capture and flush", () => {
  test("capture then flush delivers the event in one batch", async () => {
    const { turmeric, sent } = await instance();
    turmeric.capture("signup", { plan: "pro" });
    await turmeric.flush();
    expect(sent).toHaveLength(1);
    expect(eventsOf(sent)[0]).toMatchObject({ event: "signup", properties: { plan: "pro" } });
  });

  test("flush with nothing queued sends nothing", async () => {
    const { turmeric, sent } = await instance();
    await turmeric.flush();
    expect(sent).toEqual([]);
  });

  test("the 50th queued event cuts a batch without waiting for the interval", async () => {
    const { turmeric, sent } = await instance();
    for (let i = 0; i < 50; i++) {
      turmeric.capture("tick", { i });
    }
    await waitFor(() => sent.length === 1);
    expect(eventsOf(sent)).toHaveLength(50);
  });
});

describe("interval flush", () => {
  test("queued events are flushed on the interval without a manual flush", async () => {
    const ticks: Array<() => void> = [];
    const { turmeric, sent } = await instance({
      flushIntervalMs: 3000,
      setInterval: (run) => {
        ticks.push(run);
        return 0;
      },
    });
    turmeric.capture("signup", {});
    expect(sent).toEqual([]);
    ticks[0]!();
    await waitFor(() => sent.length === 1);
    expect(eventsOf(sent)).toHaveLength(1);
  });
});

describe("navigation", () => {
  test("a reentrant pageleave hook captures custom events on the new route", async () => {
    const originalUrl = window.location.href;
    const originalState = window.history.state;
    const originalPush = window.history.pushState;
    const originalReplace = window.history.replaceState;
    let nestedCapture: (() => void) | undefined;
    try {
      originalReplace.call(window.history, {}, "", "/reentrant-old");
      const { turmeric, sent } = await instance({
        navigation: true,
        before_send: (event) => {
          if (event.event === "$pageleave") nestedCapture?.();
          return event;
        },
      });
      await turmeric.flush();
      sent.length = 0;
      nestedCapture = () => turmeric.capture("nested-custom");
      window.history.pushState({}, "", "/reentrant-new");
      await turmeric.flush();
      const events = eventsOf(sent);
      expect(events.find(e => e.event === "$pageleave")!.properties.$pathname).toBe("/reentrant-old");
      const nested = events.find(e => e.event === "nested-custom")!;
      expect(nested.properties.$pathname).toBe("/reentrant-new");
      expect(nested.properties.$current_url).toBe(`${window.location.origin}/reentrant-new`);
    } finally {
      nestedCapture = undefined;
      window.history.pushState = originalPush;
      window.history.replaceState = originalReplace;
      originalReplace.call(window.history, originalState, "", originalUrl);
    }
  });
  test("pushState delivers pageleave with the previous redacted URL and path before the new pageview", async () => {
    const originalUrl = window.location.href;
    const originalState = window.history.state;
    const originalPushState = window.history.pushState;
    const originalReplaceState = window.history.replaceState;
    try {
      window.history.replaceState({}, "", "/old/person@example.com?token=old-secret");
      const origin = window.location.origin;
      const { turmeric, sent } = await instance({ navigation: true });
      await turmeric.flush();
      sent.length = 0;

      window.history.pushState({}, "", "/new/other@example.com?token=new-secret");
      await turmeric.flush();

      expect(eventsOf(sent).map((event) => ({
        event: event.event,
        url: event.properties.$current_url,
        path: event.properties.$pathname,
      }))).toEqual([
        {
          event: "$pageleave",
          url: `${origin}/old/[REDACTED:email]?token=[REDACTED:oauth]`,
          path: "/old/[REDACTED:email]",
        },
        {
          event: "$pageview",
          url: `${origin}/new/[REDACTED:email]?token=[REDACTED:oauth]`,
          path: "/new/[REDACTED:email]",
        },
      ]);
    } finally {
      window.history.pushState = originalPushState;
      window.history.replaceState = originalReplaceState;
      originalReplaceState.call(window.history, originalState, "", originalUrl);
    }
  });
});

describe("autocapture", () => {
  test("clicking an element redacts target and ancestor id and class metadata in outgoing delivery", async () => {
    const { turmeric, sent } = await instance({ autocapture: true });
    document.body.innerHTML = `
      <div id="ancestor@example.com" class="ancestor-card team@example.com">
        <button id="alice@example.com" class="target-btn alice@example.com">Click</button>
      </div>
    `;
    const button = document.querySelector("button")!;
    button.dispatchEvent(new Event("click", { bubbles: true }));
    await turmeric.flush();

    expect(sent).toHaveLength(1);
    const rawBatch = JSON.stringify(sent);
    expect(rawBatch).not.toContain("alice@example.com");
    expect(rawBatch).not.toContain("ancestor@example.com");
    expect(rawBatch).not.toContain("team@example.com");

    const events = eventsOf(sent);
    expect(events).toHaveLength(1);
    const elements = events[0]!.properties.$elements as Array<{ id: string | null; classes: string[]; tag: string }>;
    expect(elements[0]!.id).toBe("[REDACTED:email]");
    expect(elements[0]!.classes).toEqual(["target-btn", "[REDACTED:email]"]);
    expect(elements[1]!.id).toBe("[REDACTED:email]");
    expect(elements[1]!.classes).toEqual(["ancestor-card", "[REDACTED:email]"]);
  });
});

describe("page lifecycle", () => {
  test("pagehide sends the queued events by beacon without waiting for the interval", async () => {
    const listeners: Record<string, () => void> = {};
    const beacons: Blob[] = [];
    const { turmeric } = await instance({
      lifecycle: {
        on: (name, run) => {
          listeners[name] = run;
        },
      },
      sendBeacon: (_url, body) => {
        beacons.push(body);
        return true;
      },
    });
    turmeric.capture("signup", {});
    listeners.pagehide!();
    await waitFor(() => beacons.length === 1);
    expect(beacons).toHaveLength(1);
  });

  test("coming back online replays a batch that failed while offline", async () => {
    const listeners: Record<string, () => void> = {};
    let online = false;
    const outbox = await openOutbox(new IDBFactory());
    const sent: Batch[] = [];
    const { turmeric } = await instance({
      outbox,
      schedule: () => undefined,
      lifecycle: {
        on: (name, run) => {
          listeners[name] = run;
        },
      },
      fetch: async (_url, init) => {
        if (!online) {
          throw new TypeError("offline");
        }
        sent.push(await decodeGzipBatch(init.body as BodyInit));
        return new Response(null, { status: 200 });
      },
    });
    turmeric.capture("click", {});
    await turmeric.flush();
    expect(sent).toEqual([]);
    online = true;
    listeners.online!();
    await waitFor(() => sent.length === 1);
    expect(eventsOf(sent)).toHaveLength(1);
  });

  test("the page becoming hidden flushes queued events by beacon", async () => {
    const listeners: Record<string, () => void> = {};
    const beacons: Blob[] = [];
    const { turmeric } = await instance({
      lifecycle: {
        on: (name, run) => {
          listeners[name] = run;
        },
      },
      sendBeacon: (_url, body) => {
        beacons.push(body);
        return true;
      },
    });
    turmeric.capture("signup", {});
    listeners.hidden!();
    await waitFor(() => beacons.length === 1);
    expect(beacons).toHaveLength(1);
  });

  test("a bfcache restore after 30 idle minutes starts a new session", async () => {
    const listeners: Record<string, (e?: { persisted: boolean }) => void> = {};
    let now = Date.UTC(2026, 9, 20, 12, 0, 0);
    const { turmeric } = await instance({
      clock: () => now,
      lifecycle: {
        on: (name, run) => {
          listeners[name] = run as (e?: { persisted: boolean }) => void;
        },
      },
    });
    const before = turmeric.getSessionId();
    now += 31 * 60 * 1000;
    listeners.pageshow!({ persisted: true });
    expect(turmeric.getSessionId()).not.toBe(before);
  });
});

describe("session boundaries", () => {
  test("renewal seeds the token session, continues stored sessions, and honors explicit sessions", async () => {
    const options = {
      token: tokenFor("renew"),
      renewUrl: "/renew",
      clock: () => 1000,
      schedule: () => undefined,
    };
    const first = await instance(options);
    expect(first.turmeric.getSessionId()).toBe("s1");
    const explicit = await instance({ ...options, sessionId: "explicit" });
    expect(explicit.turmeric.getSessionId()).toBe("explicit");
    const continued = await instance(options);
    expect(continued.turmeric.getSessionId()).toBe("explicit");
  });

  test("idle rollover cuts the pending batch before the next session event", async () => {
    let now = Date.UTC(2026, 9, 20, 12);
    const { turmeric, sent } = await instance({ clock: () => now });
    turmeric.capture("before");
    const first = turmeric.getSessionId();
    now += 31 * 60 * 1000;
    turmeric.capture("after");
    await turmeric.flush();
    await waitFor(() => sent.length === 2);
    expect(sent.every(batch => new Set(batch.events.map(event => event.session_id)).size === 1)).toBe(true);
    expect(eventsOf(sent).find(event => event.event === "before")!.session_id).toBe(first);
    expect(eventsOf(sent).find(event => event.event === "after")!.session_id).not.toBe(first);
  });

  test("a readable token without renewal pins sessions across idle and reset", async () => {
    let now = 1000;
    const { turmeric, sent } = await instance({ token: tokenFor("pinned"), clock: () => now });
    const distinct = turmeric.getDistinctId();
    turmeric.capture("before");
    now += 31 * 60 * 1000;
    expect(turmeric.getSessionId()).toBe("s1");
    turmeric.reset();
    expect(turmeric.getSessionId()).toBe("s1");
    expect(turmeric.getDistinctId()).not.toBe(distinct);
    turmeric.capture("after");
    await turmeric.flush();
    expect(eventsOf(sent).map(event => event.session_id)).toEqual(["s1", "s1"]);
  });
});

describe("session reads", () => {
  test("reading the session id does not count as activity, so an idle session still rolls over", async () => {
    let now = Date.UTC(2026, 9, 20, 12, 0, 0);
    const { turmeric } = await instance({ clock: () => now });
    const first = turmeric.getSessionId();
    now += 20 * 60 * 1000;
    turmeric.getSessionId();
    now += 20 * 60 * 1000;
    expect(turmeric.getSessionId()).not.toBe(first);
  });
});

describe("identify", () => {
  test("identify emits a $identify event carrying the anonymous id it replaces", async () => {
    const { turmeric, sent } = await instance();
    const anon = turmeric.getDistinctId();
    turmeric.identify("user-42", { plan: "pro" });
    await turmeric.flush();
    const identify = eventsOf(sent).find((e) => e.event === "$identify");
    expect(identify).toMatchObject({
      distinct_id: "user-42",
      properties: { $anon_distinct_id: anon, plan: "pro" },
    });
  });

  test("placeholder ids are rejected and emit nothing", async () => {
    const { turmeric, sent } = await instance();
    turmeric.identify("guest");
    turmeric.identify("");
    await turmeric.flush();
    expect(eventsOf(sent).filter((e) => e.event === "$identify")).toEqual([]);
  });
});

describe("reset", () => {
  test("reset gives the next event a new distinct id and session", async () => {
    const { turmeric } = await instance();
    const before = { d: turmeric.getDistinctId(), s: turmeric.getSessionId() };
    turmeric.reset();
    expect(turmeric.getDistinctId()).not.toBe(before.d);
    expect(turmeric.getSessionId()).not.toBe(before.s);
  });
});

describe("minimal options", () => {
  test("init with only token and ingestUrl captures and delivers without an injected outbox", async () => {
    const sent: Batch[] = [];
    const turmeric = await init({
      token: TOKEN,
      ingestUrl: INGEST,
      setInterval: () => 0,
      fetch: async (_url, request) => {
        sent.push(await decodeGzipBatch(request.body as BodyInit));
        return new Response(null, { status: 200 });
      },
    });
    turmeric.capture("signup", {});
    await turmeric.flush();
    expect(eventsOf(sent)).toHaveLength(2);
    expect(eventsOf(sent).map((e) => e.event)).toEqual(["$pageview", "signup"]);
  });
});

function tokenFor(project: string): string {
  const claims = { kid: "k1", project, origin: INGEST, session_id: "s1", iat: 1, exp: 4_000_000_000 };
  return `tmt1.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.signature`;
}

type Delivery = { token: string; batch: Batch };

function recordingFetch(status: number, into: Delivery[]) {
  return async (url: string, request: RequestInit): Promise<Response> => {
    into.push({
      token: new URL(url).searchParams.get("t") ?? "",
      batch: await decodeGzipBatch(request.body as BodyInit),
    });
    return new Response(null, { status });
  };
}

describe("project partitioning", () => {
  test("a batch pending for one project is not replayed under another project's token", async () => {
    const outbox = await openOutbox(new IDBFactory());
    const alpha = tokenFor("alpha");
    const beta = tokenFor("beta");
    const failed: Delivery[] = [];

    const first = await init({
      token: alpha,
      ingestUrl: INGEST,
      outbox,
      setInterval: () => 0,
      schedule: () => undefined,
      autocapture: false,
      navigation: false,
      fetch: recordingFetch(503, failed),
    });
    first.capture("alpha-event", {});
    await first.flush();
    expect(failed).toHaveLength(1);

    const betaSent: Delivery[] = [];
    const second = await init({
      token: beta,
      ingestUrl: INGEST,
      outbox,
      setInterval: () => 0,
      schedule: () => undefined,
      autocapture: false,
      navigation: false,
      fetch: recordingFetch(200, betaSent),
    });
    second.capture("beta-event", {});
    await second.flush();
    expect(betaSent.map((d) => d.token)).toEqual([beta]);
    expect(betaSent.flatMap((d) => d.batch.events.map((e) => e.event))).toEqual(["beta-event"]);

    const alphaSent: Delivery[] = [];
    await init({
      token: alpha,
      ingestUrl: INGEST,
      outbox,
      setInterval: () => 0,
      schedule: () => undefined,
      autocapture: false,
      navigation: false,
      fetch: recordingFetch(200, alphaSent),
    });
    expect(alphaSent.map((d) => [d.token, d.batch.batch_id, d.batch.attempt])).toEqual([
      [alpha, failed[0]!.batch.batch_id, 2],
    ]);
  });
});

describe("partial rate limit", () => {
  test("a rateLimit that sets only perSecond keeps the default burst of 100", async () => {
    const accepted: Event[] = [];
    const { turmeric } = await instance({
      rateLimit: { perSecond: 5 },
      before_send: (e) => {
        accepted.push(e);
        return e;
      },
    });
    for (let i = 0; i < 101; i++) {
      turmeric.capture("click", {});
    }
    expect(accepted).toHaveLength(100);
  });

  test("a rateLimit that sets only burst keeps the default refill of 10 per second", async () => {
    let now = Date.UTC(2026, 9, 20, 12, 0, 0);
    const accepted: Event[] = [];
    const { turmeric } = await instance({
      rateLimit: { burst: 20 },
      clock: () => now,
      before_send: (e) => {
        accepted.push(e);
        return e;
      },
    });
    for (let i = 0; i < 21; i++) {
      turmeric.capture("click", {});
    }
    now += 1000;
    for (let i = 0; i < 12; i++) {
      turmeric.capture("click", {});
    }
    expect(accepted).toHaveLength(30);
  });
});

describe("full mode session continuity", () => {
  const NOW = Date.UTC(2026, 9, 20, 12, 0, 0);
  const INJECTED = uuidv7(NOW);
  const STORED = uuidv7(NOW - 60_000);
  const WIPED = uuidv7(NOW - 60_000);
  const RENEW = { renewUrl: "/renew", schedule: () => undefined };

  function sidCookie(): string | undefined {
    return document.cookie
      .split(";")
      .map((part) => part.trim())
      .find((part) => part.startsWith("turmeric_sid="))
      ?.slice("turmeric_sid=".length);
  }

  test("with nothing stored, the injected session is adopted and mirrored into the sid cookie", async () => {
    const { turmeric } = await instance({ ...RENEW, sessionId: INJECTED, clock: () => NOW });
    expect(turmeric.getSessionId()).toBe(INJECTED);
    expect(JSON.parse(localStorage.getItem(SESSION_KEY) ?? "null")).toMatchObject({ id: INJECTED });
    expect(sidCookie()).toBe(INJECTED);
  });

  test("an active stored session is kept and renewed for, not replaced by the injected one", async () => {
    localStorage.setItem(SESSION_KEY, JSON.stringify({ id: STORED, startedAt: NOW - 60_000, lastActivityAt: NOW - 60_000 }));
    const renewed: string[] = [];
    const { turmeric } = await instance({
      ...RENEW,
      clock: () => NOW,
      fetch: async (url, request) => {
        if (!String(url).endsWith("/renew")) return new Response(null, { status: 200 });
        renewed.push(JSON.parse(request.body as string).session_id);
        return new Response(null, { status: 500 });
      },
    });
    expect(turmeric.getSessionId()).toBe(STORED);
    turmeric.capture("stored");
    await turmeric.flush();
    expect(renewed).toEqual([STORED]);
  });

  test("a sid cookie re-seeds a wiped localStorage so the same session continues", async () => {
    document.cookie = `turmeric_sid=${WIPED}; Path=/; SameSite=Lax; Max-Age=1800`;
    const { turmeric } = await instance({ ...RENEW, clock: () => NOW });
    expect(turmeric.getSessionId()).toBe(WIPED);
  });

  test("a live sid cookie cannot re-base a stored session that is past 24 hours", async () => {
    const AGED = uuidv7(NOW - 25 * 60 * 60 * 1000);
    localStorage.setItem(SESSION_KEY, JSON.stringify({ id: AGED, startedAt: NOW - 25 * 60 * 60 * 1000, lastActivityAt: NOW - 60_000 }));
    document.cookie = `turmeric_sid=${AGED}; Path=/; SameSite=Lax; Max-Age=1800`;
    const { turmeric } = await instance({ ...RENEW, clock: () => NOW });
    expect(turmeric.getSessionId()).not.toBe(AGED);
  });

  test("a sid cookie carrying a session older than 24 hours rotates to a fresh session", async () => {
    const EXPIRED_COOKIE_SESSION = uuidv7(NOW - 25 * 60 * 60 * 1000);
    document.cookie = `turmeric_sid=${EXPIRED_COOKIE_SESSION}; Path=/; SameSite=Lax; Max-Age=1800`;
    const { turmeric } = await instance({ ...RENEW, clock: () => NOW });
    expect(turmeric.getSessionId()).not.toBe(EXPIRED_COOKIE_SESSION);
  });

  test("touching a session writes the sid cookie with the full-mode attributes", async () => {
    const writes: string[] = [];
    Object.defineProperty(document, "cookie", {
      configurable: true,
      get: () => "",
      set: (value: string) => { writes.push(value); },
    });
    try {
      const { turmeric } = await instance({ ...RENEW, clock: () => NOW });
      turmeric.capture("tick");
      expect(writes).toContain(`turmeric_sid=${turmeric.getSessionId()}; Path=/; SameSite=Lax; Max-Age=1800`);
    } finally {
      Reflect.deleteProperty(document, "cookie");
    }
  });
});

describe("plain init", () => {
  test("each init call returns its own instance, even after an earlier init in the same page", async () => {
    const first = await instance();
    const second = await instance();
    expect(second.turmeric).not.toBe(first.turmeric);
    second.turmeric.capture("second-only");
    await second.turmeric.flush();
    expect(eventsOf(first.sent).map((e) => e.event)).not.toContain("second-only");
    expect(eventsOf(second.sent).map((e) => e.event)).toContain("second-only");
  });
});

test("expired static tokens persist unload batches without sending credentials", async () => {
  const token = `tmt1.${btoa(JSON.stringify({ kid: "k", project: "p", origin: INGEST, session_id: "static", iat: 0, exp: 1 }))}.signature`;
  const outbox = await openOutbox(new IDBFactory());
  const handlers = new Map<string, () => void>();
  let sends = 0;
  const { turmeric } = await instance({
    token, outbox, clock: () => 2000,
    lifecycle: { on: (name, run) => { handlers.set(name, run); } },
    sendBeacon: () => { sends++; return true; },
    fetch: async () => { sends++; return new Response(null, { status: 200 }); },
  });
  turmeric.capture("expired");
  handlers.get("pagehide")!();
  await waitFor(async () => (await outbox.scoped(JSON.stringify([INGEST, "p"])).pending()).length === 1);
  expect(await outbox.scoped(JSON.stringify([INGEST, "p"])).pending()).toHaveLength(1);
  expect(sends).toBe(0);
});
