import { beforeEach, describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { init, type TurmericOptions } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";
import type { Batch } from "../src/wire.gen.ts";

beforeEach(() => {
  localStorage.clear();
});

const INGEST = "https://ingest.example.test";
const TOKEN = "tmt1.payload.signature";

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
    fetch: async (_url, init) => {
      sent.push(await decodeGzipBatch(init.body as BodyInit));
      return new Response(null, { status: 200 });
    },
    ...overrides,
  });
  return { turmeric, sent };
}

async function waitFor(condition: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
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
