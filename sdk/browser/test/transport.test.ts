import { describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { openOutbox, type Outbox } from "../src/outbox.ts";
import { backoffDelay, createTransport, type FetchLike, type ScheduleRetry } from "../src/transport.ts";
import type { Batch } from "../src/wire.gen.ts";

const INGEST = "https://ingest.example.test";
const TOKEN = "tmt1.payload.signature";
const T0 = Date.UTC(2026, 9, 20, 12, 0, 0);

type Call = { url: string; init: RequestInit };
type Answer = number | Error;

function makeBatch(id: string, attempt = 1): Batch {
  return {
    batch_id: id,
    sent_at: new Date(T0).toISOString(),
    attempt,
    sdk: { name: "@turmeric/browser", version: "0.1.0" },
    events: [],
  };
}

// Each queued answer resolves one request: an HTTP status, or an Error for a
// network failure. Unanswered requests succeed.
function scriptedNetwork(answers: Answer[]) {
  const calls: Call[] = [];
  const fetch: FetchLike = async (url, init) => {
    calls.push({ url, init });
    const answer = answers.shift() ?? 200;
    if (answer instanceof Error) {
      throw answer;
    }
    return new Response(null, { status: answer });
  };
  return { calls, fetch };
}

// Retries are captured rather than run, so each test decides when the backoff
// fires instead of waiting on a real timer.
function capturedRetries() {
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const schedule: ScheduleRetry = (run, ms) => {
    retries.push({ run, ms });
  };
  return { retries, schedule };
}

async function decodedBody(call: Call): Promise<Batch> {
  const bytes = new Uint8Array(await new Response(call.init.body as BodyInit).arrayBuffer());
  const gzipped = new URL(call.url).searchParams.get("c") === "gzip";
  const text = gzipped
    ? await new Response(new Response(bytes).body!.pipeThrough(new DecompressionStream("gzip"))).text()
    : new TextDecoder().decode(bytes);
  return JSON.parse(text) as Batch;
}

async function setup(answers: Answer[], gzip: boolean) {
  const outbox: Outbox = await openOutbox(new IDBFactory());
  const net = scriptedNetwork(answers);
  const retry = capturedRetries();
  const transport = createTransport({
    ingestUrl: INGEST,
    token: TOKEN,
    outbox,
    fetch: net.fetch,
    schedule: retry.schedule,
    random: () => 0,
    gzip,
  });
  return { outbox, transport, ...net, ...retry };
}

describe("delivery request", () => {
  test("posts the batch to the ingest path with the token and no credentials", async () => {
    const { transport, calls } = await setup([200], false);
    await transport.send(makeBatch("b1"));

    expect(calls).toHaveLength(1);
    const { url, init } = calls[0]!;
    expect(url).toBe(`${INGEST}/_turmeric/e?t=${TOKEN}`);
    expect(init.method).toBe("POST");
    expect(init.credentials).toBe("omit");
    expect(new Headers(init.headers).get("Content-Type")).toBe("text/plain");
  });

  test("gzips the body and marks it with c=gzip", async () => {
    const { transport, calls } = await setup([200], true);
    await transport.send(makeBatch("b1"));

    expect(new URL(calls[0]!.url).searchParams.get("c")).toBe("gzip");
    expect((await decodedBody(calls[0]!)).batch_id).toBe("b1");
  });

  test("sends uncompressed JSON without a c parameter when gzip is off", async () => {
    const { transport, calls } = await setup([200], false);
    await transport.send(makeBatch("b1"));

    expect(new URL(calls[0]!.url).searchParams.has("c")).toBe(false);
    expect((await decodedBody(calls[0]!)).batch_id).toBe("b1");
  });

  test("fetch is sent with referrerPolicy no-referrer so the page query is not leaked as Referer", async () => {
    const { transport, calls } = await setup([200], false);
    await transport.send(makeBatch("b1"));
    expect(calls[0]!.init.referrerPolicy).toBe("no-referrer");
  });

  test("without CompressionStream a gzip-requested batch is sent plain and leaves the outbox", async () => {
    const native = Object.getOwnPropertyDescriptor(globalThis, "CompressionStream");
    Reflect.deleteProperty(globalThis, "CompressionStream");
    try {
      const { transport, calls, outbox } = await setup([200], true);
      await transport.send(makeBatch("b1"));
      expect(new URL(calls[0]!.url).searchParams.has("c")).toBe(false);
      expect((await decodedBody(calls[0]!)).batch_id).toBe("b1");
      expect(await outbox.pending()).toEqual([]);
    } finally {
      if (native) {
        Object.defineProperty(globalThis, "CompressionStream", native);
      }
    }
  });

  test("stamps sent_at with the send time as RFC 3339 milliseconds", async () => {
    const { transport, calls } = await setup([200], false);
    const before = Date.now();
    await transport.send(makeBatch("b1"));
    const after = Date.now();

    const sentAt = (await decodedBody(calls[0]!)).sent_at;
    expect(new Date(sentAt).toISOString()).toBe(sentAt);
    expect(Date.parse(sentAt)).toBeGreaterThanOrEqual(before);
    expect(Date.parse(sentAt)).toBeLessThanOrEqual(after);
  });

  test("attempts the request even when navigator.onLine reports offline", async () => {
    Object.defineProperty(navigator, "onLine", { value: false, configurable: true });
    try {
      const { transport, calls } = await setup([200], false);
      await transport.send(makeBatch("b1"));
      expect(calls).toHaveLength(1);
    } finally {
      Object.defineProperty(navigator, "onLine", { value: true, configurable: true });
    }
  });
});

describe("attempt semantics", () => {
  test("the batch is in the outbox before its first request leaves", async () => {
    const outbox = await openOutbox(new IDBFactory());
    let pendingWhenSent: string[] = [];
    const transport = createTransport({
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      fetch: async () => {
        pendingWhenSent = (await outbox.pending()).map((b) => b.batch_id);
        return new Response(null, { status: 200 });
      },
      schedule: () => {},
      gzip: false,
    });
    await transport.send(makeBatch("b1"));
    expect(pendingWhenSent).toEqual(["b1"]);
  });

  test("an accepted batch leaves the outbox", async () => {
    const { transport, outbox } = await setup([200], false);
    await transport.send(makeBatch("b1"));
    expect(await outbox.pending()).toEqual([]);
  });

  test("offline send fails, then the online retry carries attempt 2 with the same batch_id", async () => {
    const { transport, outbox, calls } = await setup([new TypeError("Failed to fetch"), 200], false);

    await transport.send(makeBatch("b1"));
    expect((await outbox.pending()).map((b) => [b.batch_id, b.attempt])).toEqual([["b1", 2]]);

    await transport.replay();

    expect(calls).toHaveLength(2);
    const retried = await decodedBody(calls[1]!);
    expect(retried.attempt).toBe(2);
    expect(retried.batch_id).toBe("b1");
    expect(await outbox.pending()).toEqual([]);
  });

  test("408, 429 and 5xx keep the batch and persist attempt + 1", async () => {
    for (const status of [408, 429, 500, 503]) {
      const { transport, outbox } = await setup([status], false);
      await transport.send(makeBatch("b1"));
      expect((await outbox.pending()).map((b) => b.attempt)).toEqual([2]);
    }
  });

  test("other 4xx drops the batch without scheduling a retry", async () => {
    for (const status of [400, 401, 403, 404, 413]) {
      const { transport, outbox, retries } = await setup([status], false);
      await transport.send(makeBatch("b1"));
      expect(await outbox.pending()).toEqual([]);
      expect(retries).toHaveLength(0);
    }
  });

  test("a retry is scheduled once however many batches fail", async () => {
    const { transport, retries } = await setup(
      [new TypeError("Failed to fetch"), new TypeError("Failed to fetch")],
      false,
    );
    await transport.send(makeBatch("b1"));
    await transport.send(makeBatch("b2"));
    expect(retries).toHaveLength(1);
  });

  test("the scheduled retry waits the backoff for the failed attempt, then sends attempt 2", async () => {
    const { transport, calls, retries } = await setup([new TypeError("Failed to fetch"), 200], false);
    await transport.send(makeBatch("b1"));

    expect(retries[0]!.ms).toBe(500);
    await retries[0]!.run();

    expect(calls).toHaveLength(2);
    expect((await decodedBody(calls[1]!)).attempt).toBe(2);
  });

  test("replay stops at the first retryable failure so newer batches do not overtake it", async () => {
    const { transport, outbox, calls } = await setup([503, 200], false);
    await outbox.save(makeBatch("b1"));
    await outbox.save(makeBatch("b2"));

    await transport.replay();

    expect(calls).toHaveLength(1);
    expect((await outbox.pending()).map((b) => [b.batch_id, b.attempt])).toEqual([
      ["b1", 2],
      ["b2", 1],
    ]);
  });
});

describe("backoff", () => {
  test("doubles from 1 s with jitter between half and full, capped at 60 s", () => {
    expect(backoffDelay(1, 1)).toBe(1000);
    expect(backoffDelay(1, 0)).toBe(500);
    expect(backoffDelay(2, 1)).toBe(2000);
    expect(backoffDelay(6, 1)).toBe(32000);
    expect(backoffDelay(7, 1)).toBe(60000);
    expect(backoffDelay(7, 0)).toBe(30000);
    expect(backoffDelay(5000, 1)).toBe(60000);
  });
});
