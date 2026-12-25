import { describe, expect, test } from "bun:test";
import { createHandoffBudget } from "../src/handoff.ts";
import { IDBFactory } from "fake-indexeddb";
import { openOutbox, type Outbox } from "../src/outbox.ts";
import {
  createTransport,
  KEEPALIVE_BUDGET_BYTES,
  type FetchLike,
  type ScheduleRetry,
  type Transport,
} from "../src/transport.ts";
import type { Batch, Event } from "../src/wire.gen.ts";

const INGEST = "https://ingest.example.test";
const BATCH_ID = "00000000-0000-7000-8000-000000000001";
const OK_FETCH: FetchLike = async () => new Response(null, { status: 200 });

function event(i: number, padding = 0): Event {
  return {
    uuid: `00000000-0000-7000-8000-${String(i).padStart(12, "0")}`,
    event: "click",
    ts: "2026-10-20T12:00:00.000Z",
    distinct_id: "anon-1",
    session_id: "sess-1",
    properties: { $el_text: "x".repeat(padding) },
  };
}

function batch(events: Event[]): Batch {
  return {
    batch_id: BATCH_ID,
    sent_at: "2026-10-20T12:00:00.000Z",
    attempt: 1,
    sdk: { name: "@turmeric/browser", version: "0.1.0" },
    events,
  };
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

async function setup(
  beacon: (url: string, body: Blob) => boolean,
  fetch: FetchLike,
  options: { gzip?: boolean; schedule?: ScheduleRetry } = {},
): Promise<{ outbox: Outbox; transport: Transport }> {
  const outbox = await openOutbox(new IDBFactory());
  const transport = createTransport({
    handoffBudget: createHandoffBudget(),
    ingestUrl: INGEST,
    token: "tmt1.payload.signature",
    outbox,
    fetch,
    sendBeacon: beacon,
    gzip: options.gzip ?? false,
    schedule: options.schedule,
  });
  return { outbox, transport };
}

// Every event id that is either in a delivered body or still in the outbox.
async function accountedFor(outbox: Outbox, bodies: string[]): Promise<Set<string>> {
  const delivered = bodies.flatMap((t) => (JSON.parse(t) as Batch).events.map((e) => e.uuid));
  const kept = (await outbox.pending()).flatMap((b) => b.events.map((e) => e.uuid));
  return new Set([...delivered, ...kept]);
}

describe("unload beacon", () => {
  test("a batch within budget goes out as one beacon carrying its text/plain body", async () => {
    const bodies: string[] = [];
    const beacon = (_url: string, body: Blob) => {
      bodies.push("pending");
      void body.text().then((t) => (bodies[bodies.length - 1] = t));
      return true;
    };
    const { transport } = await setup(beacon, OK_FETCH);
    transport.unload(batch([event(1), event(2)]));
    await waitFor(() => bodies.length === 1);
    expect(bodies).toHaveLength(1);
    expect(JSON.parse(bodies[0]!).events).toHaveLength(2);
  });

  test("an oversized unload queues at most the shared budget", async () => {
    const sent: number[] = [];
    const { transport } = await setup((_url, body) => { sent.push(body.size); return true; }, OK_FETCH);
    transport.unload(batch(Array.from({ length: 12 }, (_, i) => event(i, 9000))));
    expect(sent.reduce((sum, size) => sum + size, 0)).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
  });

  test("when the beacon is refused, the batch is sent by keepalive fetch with the same body", async () => {
    const keepalive: Array<{ keepalive?: boolean; body: string }> = [];
    const fetch: FetchLike = async (_url, init) => {
      keepalive.push({ keepalive: init.keepalive, body: String(init.body) });
      return new Response(null, { status: 200 });
    };
    const { transport } = await setup(() => false, fetch);
    transport.unload(batch([event(1)]));
    await waitFor(() => keepalive.length === 1);
    expect(keepalive).toHaveLength(1);
    expect(keepalive[0]!.keepalive).toBe(true);
    expect(JSON.parse(keepalive[0]!.body).events).toHaveLength(1);
  });

  test("unload hands the beacon to the browser before asynchronous storage can finish", async () => {
    const real = await openOutbox(new IDBFactory());
    let saved = false;
    let savedAtSend: boolean | undefined;
    const outbox = {
      ...real,
      save: async (b: Batch, now?: number) => {
        await real.save(b, now);
        saved = true;
      },
    };
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: "tmt1.payload.signature",
      outbox,
      fetch: OK_FETCH,
      sendBeacon: () => {
        savedAtSend = saved;
        return true;
      },
      gzip: false,
    });
    transport.unload(batch([event(1)]));
    expect(savedAtSend).toBe(false);
    await waitFor(() => saved);
  });

  test("a refused beacon leaves its batch durable when keepalive cannot finish", async () => {
    const { outbox, transport } = await setup(
      () => false,
      () => Promise.withResolvers<Response>().promise,
    );
    transport.unload(batch([event(1)]));
    await waitFor(async () => (await outbox.pending()).length === 1);
    expect((await outbox.pending()).map((b) => b.batch_id)).toEqual([BATCH_ID]);
  });

  test("a single event larger than the budget is kept in the outbox for the next load, not sent", async () => {
    const sent: number[] = [];
    const beacon = (_url: string, body: Blob) => {
      sent.push(body.size);
      return true;
    };
    const { outbox, transport } = await setup(beacon, OK_FETCH);
    transport.unload(batch([event(1, KEEPALIVE_BUDGET_BYTES + 10)]));
    await waitFor(async () => (await outbox.pending()).length === 1);
    expect(sent).toEqual([]);
    expect((await outbox.pending()).map((b) => b.batch_id)).toEqual([BATCH_ID]);
  });

  test("an oversized unload mints fresh distinct batch_ids for every split piece", async () => {
    const beacons: Array<{ batch: Batch; size: number }> = [];
    const { outbox, transport } = await setup((_url, body) => {
      void body.text().then((text) => beacons.push({ batch: JSON.parse(text) as Batch, size: body.size }));
      return true;
    }, OK_FETCH);
    const events = Array.from({ length: 12 }, (_, i) => event(i, 9000));
    transport.unload(batch(events));
    await waitFor(async () => (await outbox.pending()).length >= 2);
    const persisted = await outbox.pending();
    const ids = persisted.map((b) => b.batch_id);
    expect(ids).not.toContain(BATCH_ID);
    expect(new Set(ids).size).toBe(ids.length);
    await waitFor(() => beacons.length >= 1);
    for (const item of beacons) {
      expect(ids).toContain(item.batch.batch_id);
      expect(item.size).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
    }
  });

  test("multi-channel unload split computes exact UTF-8 byte lengths and stringifies each record once", async () => {
    const origStringify = JSON.stringify;
    const seen = new Set<string>();
    let duplicateStringifies = 0;
    JSON.stringify = function(value: unknown, replacer?: unknown, space?: unknown) {
      if (value && typeof value === "object" && "uuid" in value && typeof (value as { uuid?: unknown }).uuid === "string") {
        const id = (value as { uuid: string }).uuid;
        if (seen.has(id)) duplicateStringifies++;
        seen.add(id);
      }
      return origStringify.call(JSON, value, replacer as Parameters<typeof JSON.stringify>[1], space as Parameters<typeof JSON.stringify>[2]);
    } as typeof JSON.stringify;
    try {
      const sent: Array<{ size: number; text: string }> = [];
      const { outbox, transport } = await setup((_url, body) => {
        const entry = { size: body.size, text: "" };
        sent.push(entry);
        void body.text().then((t) => { entry.text = t; });
        return true;
      }, OK_FETCH);
      const multi: Batch = {
        ...batch([event(1, 20_000), event(2, 20_000)]),
        network: [{ uuid: "00000000-0000-7000-8000-000000000091", ts: "2026-10-20T12:00:00.000Z", session_id: "sess-1", distinct_id: "anon-1", url: "https://example.test/a", method: "GET", initiator: "fetch", start: 0, duration: 1, status: 200, request_headers: {}, response_headers: {}, timing: {}, response_body: { body: "é".repeat(12_000), truncated: false, original_size: 24_000 } }],
        errors: [{ uuid: "00000000-0000-7000-8000-000000000092", ts: "2026-10-20T12:00:00.000Z", session_id: "sess-1", distinct_id: "anon-1", kind: "exception", type: "Error", release: "1.0.0", message: "boom", args: [], url: "https://example.test/a", stack: [], count: 1 }],
        vitals: [{ uuid: "00000000-0000-7000-8000-000000000093", ts: "2026-10-20T12:00:00.000Z", session_id: "sess-1", distinct_id: "anon-1", name: "inp", value: 10, rating: "good", attribution: {}, loaf_scripts: [] }],
      };
      transport.unload(multi);
      await waitFor(async () => (await outbox.pending()).length === 3);
      await waitFor(() => sent.every((s) => s.text.length > 0));
      expect(duplicateStringifies).toBe(0);
      for (const item of sent) {
        expect(item.size).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
        expect(() => JSON.parse(item.text)).not.toThrow();
      }
      const pending = await outbox.pending();
      expect(pending.map((p) => p.batch_id)).not.toContain(BATCH_ID);
      expect(new Set(pending.map((p) => p.batch_id)).size).toBe(3);
    } finally {
      JSON.stringify = origStringify;
    }
  });

  test("an oversized unload loses no event: each one is in a beacon or in the outbox", async () => {
    const bodies: Blob[] = [];
    const beacon = (_url: string, body: Blob) => {
      bodies.push(body);
      return true;
    };
    const { outbox, transport } = await setup(beacon, OK_FETCH);
    const events = Array.from({ length: 12 }, (_, i) => event(i, 9000));
    transport.unload(batch(events));
    const accounted = async () => accountedFor(outbox, await Promise.all(bodies.map((b) => b.text())));
    const expected = new Set(events.map((e) => e.uuid));
    await waitFor(async () => (await accounted()).size === expected.size);
    expect(await accounted()).toEqual(expected);
  });

  test("with the beacon refused, keepalive fetches stay within the budget and the rest waits in the outbox without loss", async () => {
    const bodies: string[] = [];
    const fetch: FetchLike = (_url, init) => {
      bodies.push(String(init.body));
      return new Promise(() => {});
    };
    const { outbox, transport } = await setup(() => false, fetch);
    const events = Array.from({ length: 12 }, (_, i) => event(i, 9000));
    transport.unload(batch(events));
    const expected = new Set(events.map((e) => e.uuid));
    await waitFor(async () => (await accountedFor(outbox, bodies)).size === expected.size);
    expect(await accountedFor(outbox, bodies)).toEqual(expected);
    const inFlight = bodies.reduce((sum, body) => sum + new TextEncoder().encode(body).length, 0);
    expect(inFlight).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
  });

  test("the unload URL omits c=gzip because unload bodies are plain JSON", async () => {
    const beacons: Array<{ url: string; body: Blob }> = [];
    const beacon = (url: string, body: Blob) => {
      beacons.push({ url, body });
      return true;
    };
    const { transport } = await setup(beacon, OK_FETCH, { gzip: true });
    transport.unload(batch([event(1)]));
    await waitFor(() => beacons.length === 1);
    expect(new URL(beacons[0]!.url).searchParams.has("c")).toBe(false);
    expect(JSON.parse(await beacons[0]!.body.text()).events).toHaveLength(1);
  });

  test("a queued beacon remains durable until replay receives acknowledgement", async () => {
    const { outbox, transport } = await setup(() => true, OK_FETCH);
    transport.unload(batch([event(1)]));
    await waitFor(async () => (await outbox.pending()).length === 1);
    await transport.replay();
    expect(await outbox.pending()).toEqual([]);
  });

  test("a refused beacon whose keepalive fetch fails is persisted as attempt 2 and retried", async () => {
    const retries: Array<() => Promise<void>> = [];
    const { outbox, transport } = await setup(() => false, async () => new Response(null, { status: 503 }), {
      schedule: (run) => {
        retries.push(run);
      },
    });
    transport.unload(batch([event(1)]));
    await waitFor(() => retries.length === 1);
    expect((await outbox.pending()).map((b) => [b.batch_id, b.attempt])).toEqual([[BATCH_ID, 2]]);
  });
});


describe("unload session credentials", () => {
  test("absent cached token skips beacon and leaves the batch for replay", async () => {
    const outbox = await openOutbox(new IDBFactory());
    let requests = 0;
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST, outbox, gzip: false,
      tokens: { setSession: () => {}, current: () => "other", cachedFor: (id) => { expect(id).toBe("sess-1"); return null; },
        forSession: async () => { throw new Error("unload must not renew"); }, invalidate: () => {} },
      sendBeacon: () => { requests++; return true; }, fetch: async () => { requests++; return new Response(); },
    });
    transport.unload(batch([event(1)]));
    await waitFor(async () => (await outbox.pending()).length === 1);
    expect(requests).toBe(0);
  });

  for (const ingestUrl of ["", "/proxy", "https://app.test", INGEST]) {
    test(`keepalive credentials resolve destination ${ingestUrl}`, async () => {
      const outbox = await openOutbox(new IDBFactory());
      const calls: RequestInit[] = [];
      const transport = createTransport({ ingestUrl, token: "legacy", origin: "https://app.test", outbox, gzip: false,
        handoffBudget: createHandoffBudget(),
        tokens: { setSession: () => {}, current: () => "other", cachedFor: (id) => { expect(id).toBe("sess-1"); return "cached"; },
          forSession: async () => { throw new Error("unload must not renew"); }, invalidate: () => {} },
        sendBeacon: (url) => { expect(url).toContain("t=cached"); return false; },
        fetch: async (_url, init) => { calls.push(init); return new Response(null, { status: 200 }); } });
      transport.unload(batch([event(1)]));
      await waitFor(() => calls.length === 1);
      expect(calls[0]!.keepalive).toBe(true);
      expect(calls[0]!.credentials).toBe(ingestUrl === INGEST ? "omit" : "same-origin");
    });
  }
});
