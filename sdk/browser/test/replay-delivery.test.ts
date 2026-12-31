import { expect, test } from "bun:test";
import { IDBFactory, IDBObjectStore } from "fake-indexeddb";
import { openOutbox } from "../src/outbox.ts";
import { createReplayDelivery } from "../src/replay-delivery.ts";
import { openReplayOutbox, type ReplayChunk } from "../src/replay-outbox.ts";
import { createHandoffBudget, KEEPALIVE_BUDGET_BYTES } from "../src/handoff.ts";
import { createTokens } from "../src/token.ts";

const event = { type: 2, timestamp: 1790000000000, data: { text: "hello" } };
// A stored chunk as sent: every field is unchanged except the send time.
const resent = (chunk: ReplayChunk) => ({ ...chunk, sent_at: expect.any(String) });

test("503 after write retries the same chunk; reload sequence never reuses it", async () => {
  let time = Date.now();
  const factory = new IDBFactory();
  const outbox = await openReplayOutbox("project", factory, undefined, { now: () => time });
  const posts: ReplayChunk[] = [];
  const retries: Array<{ run: () => Promise<void>; delay: number }> = [];
  const delivery = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    schedule: (run, delay) => {
      retries.push({ run, delay });
    },
    fetch: async (_url, init) => {
      const json =
        typeof init.body === "string"
          ? init.body
          : await new Response(
              new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
            ).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: posts.length === 1 ? 503 : 200 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append(event);
  await delivery.flush();
  expect((await outbox.pending(time))[0]!.attempt).toBe(2);
  time += retries[0]!.delay;
  await retries[0]!.run();
  expect(posts[0]!.seq).toBe(0);
  expect(posts[1]!.chunk_id).toBe(posts[0]!.chunk_id);
  expect(posts[1]!.seq).toBe(0);
  expect(await outbox.pending(time)).toEqual([]);
  expect(await (await openReplayOutbox("project", factory)).allocate("s")).toBe(1);
});

test("terminal 410 removes all session chunks and prevents recapture", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    fetch: async () => new Response(null, { status: 410 }),
  });
  await delivery.beginSession("s");
  await delivery.append(event);
  await delivery.flush();
  expect(await outbox.pending()).toEqual([]);
  expect(await outbox.allocate("s")).toBeNull();
  await delivery.append(event);
  expect(await outbox.pending()).toEqual([]);
});

test("final handoff is synchronous, shares quota, and beacon is not acknowledgement", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const budget = createHandoffBudget();
  const sizes: number[] = [];
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    handoffBudget: budget,
    sendBeacon: (_url, blob) => {
      sizes.push(blob.size);
      return true;
    },
  });
  await delivery.beginSession("s");
  await delivery.append(event);
  delivery.finalHandoff();
  expect(sizes).toHaveLength(1);
  await delivery.stop();
  expect(await outbox.pending()).toHaveLength(1);
  expect(budget.reserve(KEEPALIVE_BUDGET_BYTES)).toBeNull();
});

test("destination isolation, admission control and expiry do not reset session watermarks", async () => {
  const factory = new IDBFactory();
  const events = await openOutbox(factory);
  await events.save({
    batch_id: "event-batch",
    sent_at: new Date().toISOString(),
    attempt: 1,
    sdk: { name: "test", version: "1" },
    events: [],
  });
  const a = await openReplayOutbox("a", factory, 1000);
  const b = await openReplayOutbox("b", factory, 1000);
  const chunk: ReplayChunk = {
    session_id: "s",
    seq: 0,
    chunk_id: "one",
    first_ts: new Date(event.timestamp).toISOString(),
    last_ts: new Date(event.timestamp).toISOString(),
    sent_at: new Date().toISOString(),
    events: [event],
  };
  expect(await a.allocate("s")).toBe(0);
  await a.save({ chunk, attempt: 1, createdAt: Date.now(), sendState: "not_sent" });
  expect(await b.pending()).toEqual([]);
  // Oversize open chunk is refused by admission control without removing the committed row.
  const oversize = { ...chunk, chunk_id: "oversize", events: [{ ...event, data: "x".repeat(2000) }] };
  expect(
    await a.createOpen({
      key: JSON.stringify(["a", "oversize"]),
      partition: "a",
      chunk: oversize,
      bytes: 2200,
      createdAt: Date.now(),
      ownerId: "A",
      epoch: 1,
      claimedBy: null,
      heartbeatAt: Date.now(),
      sendState: "not_sent",
    }),
  ).toBe(false);
  expect((await a.pending()).map((e) => e.chunk.chunk_id)).toEqual(["one"]);
  expect(await a.allocate("s")).toBe(1);
  expect((await events.pending()).map((batch) => batch.batch_id)).toEqual(["event-batch"]);
  await a.save({ chunk: { ...chunk, chunk_id: "expired" }, attempt: 1, createdAt: Date.now() - 86_400_001, sendState: "not_sent" });
  expect((await a.pending()).map((e) => e.chunk.chunk_id)).toEqual(["one"]);
  expect(await a.allocate("s")).toBe(2);
});

test("oversized handoff remains durable and size chunks preserve event ordering", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  let beacons = 0;
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    fetch: () => Promise.withResolvers<Response>().promise,
    handoffBudget: createHandoffBudget(),
    sendBeacon: () => {
      beacons++;
      return true;
    },
  });
  await delivery.beginSession("s");
  for (let i = 0; i < 3; i++)
    await delivery.append({ ...event, data: i === 0 ? "a".repeat(220_000) : String(i).repeat(220_000) });
  delivery.finalHandoff();
  expect(beacons).toBe(0);
  await delivery.stop();
  const chunks = await outbox.pending();
  expect(chunks.map((entry) => entry.chunk.seq)).toEqual([0, 1]);
  expect(chunks.flatMap((entry) => entry.chunk.events.map((e) => (typeof e.data === "string" ? e.data[0] : null)))).toEqual([
    "a",
    "1",
    "2",
  ]);
  for (const entry of chunks) expect(new TextEncoder().encode(JSON.stringify(entry.chunk)).length).toBeLessThan(512 * 1024);
});

test("size rollover uploads without waiting for flush or the capture timer", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const posted = Promise.withResolvers<ReplayChunk>();
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    maxRawBytes: 2048,
    chunkIntervalMs: 60_000,
    worker: () => null,
    fetch: async (_url, init) => {
      const json =
        typeof init.body === "string"
          ? init.body
          : await new Response(
              new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
            ).text();
      posted.resolve(JSON.parse(json));
      return new Response(null, { status: 200 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append({ ...event, data: "a".repeat(500) });
  await delivery.append({ ...event, data: "b".repeat(500) });
  const chunk = await posted.promise;
  expect(chunk.seq).toBe(0);
  expect(chunk.events.map((e) => e.data)).toEqual(["a".repeat(500)]);
  await delivery.flush();
});

test("another instance cannot send a mutable chunk under its eventual retry identity", async () => {
  const factory = new IDBFactory();
  const posts: ReplayChunk[] = [];
  const options = {
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    fetch: async (_url: string, init: RequestInit) => {
      const json =
        typeof init.body === "string"
          ? init.body
          : await new Response(
              new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
            ).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: 200 });
    },
  };
  const a = createReplayDelivery({ ...options, outbox: await openReplayOutbox("p", factory) });
  const b = createReplayDelivery({ ...options, outbox: await openReplayOutbox("p", factory) });
  await a.beginSession("s");
  await a.append({ ...event, data: "A" });
  await b.beginSession("s");
  await b.flush();
  expect(posts).toEqual([]);
  await a.append({ ...event, data: "B" });
  await a.flush();
  expect(posts.map((chunk) => ({ seq: chunk.seq, events: chunk.events.map((e) => e.data) }))).toEqual([
    { seq: 0, events: ["A", "B"] },
  ]);
});

test("capture rollover and flush persist without bypassing scheduled retry backoff", async () => {
  let time = Date.now();
  const outbox = await openReplayOutbox("p", new IDBFactory(), undefined, { now: () => time });
  const scheduled = Promise.withResolvers<void>();
  const retries: Array<{ run: () => Promise<void>; delay: number }> = [];
  const posts: ReplayChunk[] = [];
  const delivery = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    maxRawBytes: 2048,
    chunkIntervalMs: 60_000,
    random: () => 0.5,
    worker: () => null,
    schedule: (run, delay) => {
      retries.push({ run, delay });
      scheduled.resolve();
    },
    fetch: async (_url, init) => {
      const json =
        typeof init.body === "string"
          ? init.body
          : await new Response(
              new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
            ).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: 503 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append({ ...event, data: "a".repeat(500) });
  await delivery.append({ ...event, data: "b".repeat(500) });
  await scheduled.promise;
  // Two different chunks failing in a row pause the whole destination; flush honors backoff.
  await delivery.flush();
  for (let i = 0; i < 4; i++) await delivery.append({ ...event, data: String(i).repeat(500) });
  await delivery.flush();
  expect(posts).toHaveLength(2);
  expect(posts.map((p) => p.seq)).toEqual([0, 1]);
  expect((await outbox.pending(time)).map((entry) => entry.chunk.seq)).toEqual([0, 1, 2, 3, 4, 5]);
  // Calling flush again before backoff ends sends nothing.
  await delivery.flush();
  expect(posts).toHaveLength(2);
  time += retries[0]!.delay;
  await retries[0]!.run();
  expect(posts.length).toBeGreaterThanOrEqual(3);
  expect(posts[2]!.chunk_id).toBe(posts[0]!.chunk_id);
  expect(posts[2]!.seq).toBe(0);
  await delivery.flush();
  expect(posts.length).toBe(3);
});

test("large gzippable FullSnapshot (>512 KiB uncompressed) is uploaded with contiguous seqs", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const posts: Array<{ url: string; bodyLen: number; chunk: ReplayChunk }> = [];
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    fetch: async (url, init) => {
      const gzip = typeof init.body !== "string";
      const bodyLen = gzip ? (init.body as ArrayBuffer).byteLength : new TextEncoder().encode(String(init.body)).length;
      const json = gzip
        ? await new Response(
            new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
          ).text()
        : String(init.body);
      posts.push({ url, bodyLen, chunk: JSON.parse(json) });
      return new Response(null, { status: 200 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append({
    type: 4,
    timestamp: 1790000000000,
    data: { href: "https://app.test/", width: 1440, height: 963 },
  });
  // Highly compressible DOM snapshot exceeding 512 KiB uncompressed JSON.
  await delivery.append({ type: 2, timestamp: 1790000000001, data: { node: "<div>hello</div>".repeat(40_000) } });
  await delivery.flush();
  expect(posts.map((p) => p.chunk.seq)).toEqual([0, 1]);
  expect(posts[0]!.chunk.events.map((e) => e.type)).toEqual([4]);
  expect(posts[1]!.chunk.events.map((e) => e.type)).toEqual([2]);
  expect(posts[1]!.url).toContain("c=gzip");
  expect(posts[1]!.bodyLen).toBeLessThan(512 * 1024);
});

test("indivisible event over maxDecompressedBytes is dropped without burning a seq number", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const posts: ReplayChunk[] = [];
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    maxRawBytes: 2048,
    maxDecompressedBytes: 4096,
    worker: () => null,
    fetch: async (_url, init) => {
      const json =
        typeof init.body === "string"
          ? init.body
          : await new Response(
              new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
            ).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: 200 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append({ type: 4, timestamp: 1790000000000, data: { href: "https://app.test/" } });
  // Exceeds maxDecompressedBytes (4096) -> must be dropped without allocating seq 1.
  await delivery.append({ type: 2, timestamp: 1790000000001, data: { huge: "x".repeat(5000) } });
  await delivery.flush();
  await delivery.append({ type: 4, timestamp: 1790000060000, data: { href: "https://app.test/" } });
  await delivery.flush();
  expect(posts.map((c) => c.seq)).toEqual([0, 1]);
});

for (const n of [120000, 620000])
  test(`default gzip limit with ${n} seeded bytes`, async () => {
    let seed = 124;
    const data = Buffer.from(
      Uint8Array.from({ length: n }, () => {
        seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
        return seed >>> 24;
      }),
    ).toString("base64");
    const size = (await new Response(new Blob([data]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer())
      .byteLength;
    expect(size).toBeGreaterThan(65536);
    const large = n > 524288;
    expect(size > 524288).toBe(large);
    const losses: unknown[] = [],
      posts: number[] = [];
    const outbox = await openReplayOutbox("p", new IDBFactory(), undefined, { onChunkLost: (loss) => losses.push(loss) });
    const delivery = createReplayDelivery({
      outbox,
      tokens: createTokens({ initial: "legacy" }),
      ingestUrl: "",
      worker: () => null,
      fetch: async (_, init) => {
        posts.push(typeof init.body === "string" ? -1 : (init.body as ArrayBuffer).byteLength);
        return new Response();
      },
    });
    await delivery.beginSession("s");
    await delivery.append({ ...event, data });
    await delivery.flush();
    await delivery.append(event);
    await delivery.flush();
    expect(posts.length).toBe(large ? 1 : 2);
    expect(posts[0]!).toBeGreaterThan(large ? 0 : 65536);
    expect(posts[0]!).toBeLessThanOrEqual(large ? 1024 : 524288);
    expect(losses).toEqual(large ? [{ session_id: "s", seq: 0, reason: "too_large" }] : []);
    expect(await outbox.pending()).toEqual([]);
  });

function ownerLocks() {
  const held = new Set<string>();
  return {
    held,
    async request(name: string, _: object, cb: (lock: object | null) => Promise<void>) {
      if (held.has(name)) return cb(null);
      held.add(name);
      try {
        await cb({});
      } finally {
        held.delete(name);
      }
    },
  };
}
function capturePosts(posts: ReplayChunk[]) {
  return async (_: string, init: RequestInit) => {
    const text =
      typeof init.body === "string"
        ? init.body
        : await new Response(
            new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
          ).text();
    posts.push(JSON.parse(text));
    return new Response();
  };
}
const defaults = { tokens: createTokens({ initial: "legacy" }), worker: () => null, ingestUrl: "", chunkIntervalMs: 60000 };

test("only the departed owner is recovered on start, even with stale live heartbeats", async () => {
  const factory = new IDBFactory(),
    locks = ownerLocks(),
    posts: ReplayChunk[] = [];
  let time = Date.now();
  const now = () => time;
  const open = () => openReplayOutbox("p", factory, undefined, { now });
  const posted = Promise.withResolvers<void>();
  const make = async () =>
    createReplayDelivery({
      ...defaults,
      outbox: await open(),
      locks,
      now,
      fetch: async (url, init) => {
        const response = await capturePosts(posts)(url, init);
        posted.resolve();
        return response;
      },
    });
  const a = await make(),
    b = await make(),
    c = await make();
  await a.beginSession("s");
  await a.append({ ...event, data: "A" });
  await b.beginSession("s");
  await b.append({ ...event, data: "B1" });
  const store = await open();
  const [first, second] = await store.listOpen();
  expect(locks.held.size).toBe(2);
  time += 31000;
  expect(locks.held.delete(`turmeric-replay-owner:p:${first!.ownerId}`)).toBe(true);
  await c.beginSession("s");
  await posted.promise;
  expect(posts).toEqual([resent(first!.chunk)]);
  expect(await store.listOpen()).toEqual([second!]);
  await b.append({ ...event, data: "B2" });
  await b.flush();
  expect(posts.map((p) => p.events.map((e) => e.data))).toEqual([["A"], ["B1", "B2"]]);
  await Promise.all([a.stop(), b.stop(), c.stop()]);
});

async function abortChunkWrite<T>(database: string, action: () => Promise<T>) {
  const put = IDBObjectStore.prototype.put;
  IDBObjectStore.prototype.put = function (...args) {
    const request = put.apply(this, args);
    if (this.name === "chunks" && this.transaction.db.name === database) {
      request.onsuccess = () => this.transaction.abort();
    }
    return request;
  };
  try {
    return await action();
  } finally {
    IDBObjectStore.prototype.put = put;
  }
}

for (const method of ["createOpen", "updateOpen"] as const)
  for (const commit of [false, true])
    for (const crash of [false, true]) {
      test(`Rule 1: ${method} commit=${commit} interrupted seal=${crash}`, async () => {
        const factory = new IDBFactory(),
          locks = ownerLocks(),
          posts: ReplayChunk[] = [],
          losses: unknown[] = [];
        const box = await openReplayOutbox("p", factory, undefined, { onChunkLost: (loss) => losses.push(loss) });
        const entered = Promise.withResolvers<void>(),
          resume = Promise.withResolvers<void>();
        const write = box[method];
        box[method] = async (row) => {
          entered.resolve();
          await resume.promise;
          return commit ? write(row) : abortChunkWrite("turmeric-replay-open", () => write(row));
        };
        let beacons = 0;
        const opts = {
          ...defaults,
          locks,
          fetch: capturePosts(posts),
          sendBeacon: () => {
            beacons++;
            return true;
          },
        };
        const a = createReplayDelivery({ ...opts, outbox: box });
        await a.beginSession("s");
        if (method === "updateOpen") await a.append(event);
        const pending = a.append({ ...event, timestamp: event.timestamp + 100, data: "new" });
        await entered.promise;
        a.finalHandoff();
        a.finalHandoff();
        resume.resolve();
        await pending;
        const rows = await box.listOpen();
        expect(rows.flatMap((r) => r.chunk.events.map((e) => e.data))).toEqual([
          ...(method === "updateOpen" ? [event.data] : []),
          ...(commit ? ["new"] : []),
        ]);
        if (crash && commit) await expect(abortChunkWrite("turmeric-replay", () => a.flush())).rejects.toThrow();
        else await a.flush();
        if (crash || !commit) {
          const b = createReplayDelivery({ ...opts, outbox: await openReplayOutbox("p", factory) });
          await b.beginSession("s");
          await b.flush();
          await b.stop();
        }
        expect(beacons).toBe(0);
        expect(posts).toEqual(rows.map((r) => resent(r.chunk)));
        expect(losses).toEqual(
          !commit && method === "createOpen" ? [{ session_id: "s", seq: 0, reason: "storage_failed" }] : [],
        );
        await a.stop();
      });
    }

for (const status of [400, 409, 413, 401, 410])
  test(`terminal ${status} does not retry or leak events`, async () => {
    const losses: unknown[] = [],
      retries: number[] = [];
    const box = await openReplayOutbox("p", new IDBFactory(), undefined, {
      onChunkLost: (l) => {
        losses.push(l);
        throw Error();
      },
    });
    let calls = 0;
    const delivery = createReplayDelivery({
      ...defaults,
      outbox: box,
      tokens: { ...defaults.tokens, forSession: async () => "token", invalidate() {} },
      schedule: (_, delay) => retries.push(delay),
      fetch: async () => {
        calls++;
        return Response.json({ error: status === 401 ? "bad_signature" : "rejected" }, { status });
      },
    });
    await delivery.beginSession("s");
    await delivery.append({ ...event, data: "SECRET_USER_TEXT" });
    await delivery.flush();
    await delivery.flush();
    expect(calls).toBe(1);
    expect(await box.pending()).toEqual([]);
    expect(retries).toEqual([]);
    expect(losses).toEqual(status === 410 ? [] : [{ session_id: "s", seq: 0, reason: `http_${status}` }]);
    if (status !== 410) expect(Object.keys(losses[0] as object).sort()).toEqual(["reason", "seq", "session_id"]);
    else expect(await box.allocate("s")).toBeNull();
    await delivery.stop();
  });

test("repeated renewable 401 expired keeps chunk and blocks instead of discarding", async () => {
  const losses: unknown[] = [];
  const retries: number[] = [];
  const box = await openReplayOutbox("p", new IDBFactory(), undefined, {
    onChunkLost: (l) => losses.push(l),
  });
  let calls = 0;
  const delivery = createReplayDelivery({
    ...defaults,
    outbox: box,
    tokens: { ...defaults.tokens, forSession: async () => "token", invalidate() {} },
    schedule: (_, delay) => retries.push(delay),
    fetch: async () => {
      calls++;
      return Response.json({ error: "expired" }, { status: 401 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append(event);
  await delivery.flush();
  expect(calls).toBe(2);
  expect(await box.pending()).toHaveLength(1);
  expect(losses).toEqual([]);
  expect(retries.length).toBeGreaterThanOrEqual(1);
  await delivery.stop();
});

test("small plain JSON without compression", async () => {
  const losses: unknown[] = [];
  const box = await openReplayOutbox("p", new IDBFactory(), undefined, { onChunkLost: (l) => losses.push(l) });
  const stream = globalThis.CompressionStream;
  const types: string[] = [];
  try {
    Reflect.set(globalThis, "CompressionStream", undefined);
    const d = createReplayDelivery({
      ...defaults,
      outbox: box,
      fetch: async (_, init) => {
        types.push(typeof init.body);
        return new Response();
      },
    });
    await d.beginSession("s");
    await d.append(event);
    await d.flush();
    await d.stop();
    expect(types).toEqual(["string"]);
    expect(losses).toEqual([]);
  } finally {
    globalThis.CompressionStream = stream;
  }
});

for (const status of ["beacon", 200, 503] as const)
  test(`two final calls hand off each ready chunk once: ${status}`, async () => {
    const losses: unknown[] = [];
    const box = await openReplayOutbox("p", new IDBFactory(), undefined, { onChunkLost: (l) => losses.push(l) });
    const calls: string[] = [],
      beacons: Blob[] = [];
    const response = Promise.withResolvers<void>(),
      removed = Promise.withResolvers<void>();
    const acknowledge = box.acknowledge;
    let count = 0;
    box.acknowledge = async (id, token) => {
      await acknowledge(id, token);
      if (++count === 2) removed.resolve();
    };
    const d = createReplayDelivery({
      ...defaults,
      outbox: box,
      handoffBudget: createHandoffBudget(),
      schedule: () => {},
      sendBeacon: (_, blob) => {
        beacons.push(blob);
        return status === "beacon";
      },
      fetch: async (_, init) => {
        if (!init.keepalive) return new Response(null, { status: 503 });
        calls.push(String(init.body));
        await response.promise;
        return new Response(null, { status: Number(status) });
      },
    });
    await d.beginSession("s");
    await d.append(event);
    await d.flush();
    await d.append({ ...event, data: "second" });
    await d.flush();
    const chunks = (await box.pending()).map((e) => resent(e.chunk));
    expect(chunks).toHaveLength(2);
    expect(d.finalHandoff()).toBeUndefined();
    d.finalHandoff();
    expect(beacons).toHaveLength(2);
    expect(await Promise.all(beacons.map(async (blob) => JSON.parse(await blob.text())))).toEqual(chunks);
    expect(calls.map((body) => JSON.parse(body))).toEqual(status === "beacon" ? [] : chunks);
    expect(await box.pending()).toHaveLength(2);
    response.resolve();
    if (status === 200) await removed.promise;
    await d.stop();
    expect(await box.pending()).toHaveLength(status === 200 ? 0 : 2);
    expect(losses).toEqual([]);
  });

test("a lease must expire before lockless recovery, then startup sends without flush", async () => {
  const factory = new IDBFactory(),
    posts: ReplayChunk[] = [];
  let time = Date.now();
  const now = () => time;
  const posted = Promise.withResolvers<void>();
  const make = async () =>
    createReplayDelivery({
      ...defaults,
      locks: null,
      now,
      outbox: await openReplayOutbox("p", factory, undefined, { now }),
      fetch: async (url, init) => {
        const response = await capturePosts(posts)(url, init);
        posted.resolve();
        return response;
      },
    });
  const a = await make(),
    b = await make();
  await a.beginSession("s");
  await a.append(event);
  const open = await openReplayOutbox("p", factory, undefined, { now });
  const [row] = await open.listOpen();
  time += 29999;
  await b.beginSession("s");
  await b.flush();
  expect(posts).toEqual([]);
  time++;
  await b.beginSession("s");
  await posted.promise;
  expect(posts).toEqual([resent(row!.chunk)]);
  await a.append({ ...event, data: "stale" });
  expect(await open.listOpen()).toEqual([]);
  await a.stop();
  await b.stop();
});

test("startup completes an interrupted promotion before sending its only body", async () => {
  const factory = new IDBFactory(),
    locks = ownerLocks(),
    posts: ReplayChunk[] = [];
  const outbox = await openReplayOutbox("p", factory);
  const a = createReplayDelivery({ ...defaults, outbox, locks, fetch: capturePosts(posts) });
  await a.beginSession("s");
  await a.append(event);
  const [row] = await outbox.listOpen();
  await outbox.claimOpen(row!.chunk.chunk_id, "departed");
  await outbox.save({ chunk: row!.chunk, attempt: 1, createdAt: row!.createdAt });
  locks.held.clear();
  const beforeSend: number[] = [];
  const b = createReplayDelivery({
    ...defaults,
    locks,
    outbox: await openReplayOutbox("p", factory),
    fetch: async (url, init) => {
      beforeSend.push((await outbox.listOpen()).length);
      return capturePosts(posts)(url, init);
    },
  });
  await b.beginSession("s");
  await b.flush();
  expect(beforeSend).toEqual([0]);
  expect(posts).toEqual([resent(row!.chunk)]);
  await a.stop();
  await b.stop();
});

test("each send stamps its own sent_at on an otherwise unchanged stored chunk", async () => {
  const factory = new IDBFactory(),
    posts: ReplayChunk[] = [],
    retries: Array<() => Promise<void>> = [];
  let time = Date.parse("2026-10-20T10:00:00.000Z");
  const now = () => time;
  const open = () => openReplayOutbox("p", factory, undefined, { now });
  const tokens = createTokens({ initial: "legacy" });
  const offline = createReplayDelivery({
    ...defaults,
    tokens,
    now,
    outbox: await open(),
    schedule: () => {},
    fetch: async () => new Response(null, { status: 503 }),
  });
  await offline.beginSession("s");
  await offline.append(event);
  await offline.flush();
  await offline.stop();
  const box = await open();
  const stored = (await box.pending())[0]!.chunk;

  const statuses = [503, 200];
  const d = createReplayDelivery({
    ...defaults,
    tokens,
    now,
    outbox: box,
    schedule: (run) => {
      retries.push(run);
    },
    fetch: async (url, init) => {
      await capturePosts(posts)(url, init);
      return new Response(null, { status: statuses.shift()! });
    },
  });
  time += 3 * 3600_000;
  await d.beginSession("s");
  await d.flush();
  expect(posts).toEqual([{ ...stored, sent_at: "2026-10-20T13:00:00.000Z" }]);
  time += 60_000;
  await retries[0]!();
  expect(posts[1]).toEqual({ ...stored, sent_at: "2026-10-20T13:01:00.000Z" });
  expect(await box.pending()).toEqual([]);
  await d.stop();
});

for (const beacon of [true, false])
  test(`final handoff of an old sealed chunk stamps the handoff time: beacon=${beacon}`, async () => {
    let time = Date.parse("2026-10-20T10:00:00.000Z");
    const now = () => time;
    const box = await openReplayOutbox("p", new IDBFactory(), undefined, { now });
    const sent = Promise.withResolvers<string>();
    const d = createReplayDelivery({
      ...defaults,
      now,
      outbox: box,
      handoffBudget: createHandoffBudget(),
      schedule: () => {},
      sendBeacon: (_, blob) => {
        if (beacon) void blob.text().then(sent.resolve);
        return beacon;
      },
      fetch: async (_, init) => {
        if (init.keepalive) sent.resolve(String(init.body));
        return new Response(null, { status: 503 });
      },
    });
    await d.beginSession("s");
    await d.append(event);
    await d.flush();
    const stored = (await box.pending())[0]!.chunk;
    time += 3 * 3600_000;
    d.finalHandoff();
    expect(JSON.parse(await sent.promise)).toEqual({ ...stored, sent_at: "2026-10-20T13:00:00.000Z" });
    await d.stop();
  });
