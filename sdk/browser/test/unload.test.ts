import { describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { openOutbox } from "../src/outbox.ts";
import { createTransport, KEEPALIVE_BUDGET_BYTES, type FetchLike } from "../src/transport.ts";
import type { Batch, Event } from "../src/wire.gen.ts";

const INGEST = "https://ingest.example.test";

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
    batch_id: "00000000-0000-7000-8000-000000000001",
    sent_at: "2026-10-20T12:00:00.000Z",
    attempt: 1,
    sdk: { name: "@turmeric/browser", version: "0.1.0" },
    events,
  };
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

function bytes(text: string): number {
  return new TextEncoder().encode(text).length;
}

async function setup(beacon: (url: string, body: Blob) => boolean, fetch: FetchLike) {
  const outbox = await openOutbox(new IDBFactory());
  const transport = createTransport({
    ingestUrl: INGEST,
    token: "tmt1.payload.signature",
    outbox,
    fetch,
    sendBeacon: beacon,
    gzip: false,
  });
  return { outbox, transport };
}

describe("unload beacon", () => {
  test("a batch within budget goes out as one beacon carrying its text/plain body", async () => {
    const bodies: string[] = [];
    const beacon = (_url: string, body: Blob) => {
      bodies.push("pending");
      void body.text().then((t) => (bodies[bodies.length - 1] = t));
      return true;
    };
    const { transport } = await setup(beacon, async () => new Response(null, { status: 200 }));
    transport.unload(batch([event(1), event(2)]));
    await waitFor(() => bodies.length === 1);
    expect(bodies).toHaveLength(1);
    expect(JSON.parse(bodies[0]!).events).toHaveLength(2);
  });

  test("every beacon body stays within the 64 KiB keepalive budget when the batch is oversized", async () => {
    const sent: number[] = [];
    const beacon = (_url: string, body: Blob) => {
      sent.push(body.size);
      return true;
    };
    const { transport } = await setup(beacon, async () => new Response(null, { status: 200 }));
    transport.unload(batch(Array.from({ length: 12 }, (_, i) => event(i, 9000))));
    await waitFor(() => sent.length > 1);
    expect(sent.length).toBeGreaterThan(1);
    for (const size of sent) {
      expect(size).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
    }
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

  test("the outbox save has committed before the beacon is handed to the browser", async () => {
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
      ingestUrl: INGEST,
      token: "tmt1.payload.signature",
      outbox,
      fetch: async () => new Response(null, { status: 200 }),
      sendBeacon: () => {
        savedAtSend = saved;
        return true;
      },
      gzip: false,
    });
    transport.unload(batch([event(1)]));
    await new Promise((r) => setTimeout(r, 20));
    expect(savedAtSend).toBe(true);
  });

  test("the batch is persisted to the outbox before its unload send", async () => {
    const { outbox, transport } = await setup(() => true, async () => new Response(null, { status: 200 }));
    transport.unload(batch([event(1)]));
    await new Promise((r) => setTimeout(r, 0));
    expect((await outbox.pending()).map((b) => b.batch_id)).toEqual([
      "00000000-0000-7000-8000-000000000001",
    ]);
  });

  test("a single event larger than the budget is dropped, not sent", async () => {
    const sent: number[] = [];
    const beacon = (_url: string, body: Blob) => {
      sent.push(body.size);
      return true;
    };
    const { transport } = await setup(beacon, async () => new Response(null, { status: 200 }));
    transport.unload(batch([event(1, KEEPALIVE_BUDGET_BYTES + 10)]));
    await new Promise((r) => setTimeout(r, 20));
    expect(sent).toEqual([]);
  });
});
