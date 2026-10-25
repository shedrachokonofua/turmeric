import { expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { openOutbox } from "../src/outbox.ts";
import { createReplayDelivery } from "../src/replay-delivery.ts";
import { openReplayOutbox, type ReplayChunk } from "../src/replay-outbox.ts";
import { createHandoffBudget, KEEPALIVE_BUDGET_BYTES } from "../src/handoff.ts";
import { createTokens } from "../src/token.ts";

const event = { type: 2, timestamp: 1790000000000, data: { text: "hello" } };

test("503 after write retries the same chunk; reload sequence never reuses it", async () => {
  const factory = new IDBFactory();
  const outbox = await openReplayOutbox("project", factory);
  const posts: ReplayChunk[] = [];
  const retries: Array<() => Promise<void>> = [];
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    worker: () => null, schedule: run => { retries.push(run); },
    fetch: async (_url, init) => {
      const json = typeof init.body === "string" ? init.body : await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: posts.length === 1 ? 503 : 200 });
    } });
  await delivery.beginSession("s");
  await delivery.append(event);
  await delivery.flush();
  expect((await outbox.pending())[0]!.attempt).toBe(2);
  await retries[0]!();
  expect(posts[0]!.seq).toBe(0);
  expect(posts[1]!.chunk_id).toBe(posts[0]!.chunk_id);
  expect(posts[1]!.seq).toBe(0);
  expect(await outbox.pending()).toEqual([]);
  expect(await (await openReplayOutbox("project", factory)).allocate("s")).toBe(1);
});

test("terminal 410 removes all session chunks and prevents recapture", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    worker: () => null, fetch: async () => new Response(null, { status: 410 }) });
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
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    handoffBudget: budget, sendBeacon: (_url, blob) => { sizes.push(blob.size); return true; } });
  await delivery.beginSession("s");
  await delivery.append(event);
  delivery.finalHandoff();
  expect(sizes).toHaveLength(1);
  expect(await outbox.pending()).toHaveLength(1);
  expect(budget.reserve(KEEPALIVE_BUDGET_BYTES)).toBeNull();
});

test("destination isolation, byte eviction and expiry do not reset session watermarks", async () => {
  const factory = new IDBFactory();
  const events = await openOutbox(factory);
  await events.save({ batch_id: "event-batch", sent_at: new Date().toISOString(), attempt: 1,
    sdk: { name: "test", version: "1" }, events: [] });
  const a = await openReplayOutbox("a", factory, 1000);
  const b = await openReplayOutbox("b", factory, 1000);
  const chunk: ReplayChunk = { session_id: "s", seq: 0, chunk_id: "one", first_ts: new Date(event.timestamp).toISOString(),
    last_ts: new Date(event.timestamp).toISOString(), sent_at: new Date().toISOString(), events: [event] };
  expect(await a.allocate("s")).toBe(0);
  await a.save({ chunk, attempt: 1, createdAt: Date.now() });
  expect(await b.pending()).toEqual([]);
  await a.save({ chunk: { ...chunk, chunk_id: "oversize", events: [{ ...event, data: "x".repeat(2000) }] }, attempt: 1, createdAt: Date.now() });
  expect(await a.pending()).toEqual([]);
  expect(await a.allocate("s")).toBe(1);
  expect((await events.pending()).map(batch => batch.batch_id)).toEqual(["event-batch"]);
  await a.save({ chunk: { ...chunk, chunk_id: "expired" }, attempt: 1, createdAt: Date.now() - 86_400_001 });
  expect(await a.pending()).toEqual([]);
  expect(await a.allocate("s")).toBe(2);
});

test("oversized handoff remains durable and size chunks preserve event ordering", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  let beacons = 0;
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    fetch: () => Promise.withResolvers<Response>().promise,
    handoffBudget: createHandoffBudget(), sendBeacon: () => { beacons++; return true; } });
  await delivery.beginSession("s");
  for (let i = 0; i < 3; i++) await delivery.append({ ...event, data: i === 0 ? "a".repeat(220_000) : String(i).repeat(220_000) });
  delivery.finalHandoff();
  expect(beacons).toBe(0);
  const chunks = await outbox.pending();
  expect(chunks.map(entry => entry.chunk.seq)).toEqual([0, 1]);
  expect(chunks.flatMap(entry => entry.chunk.events.map(e => typeof e.data === "string" ? e.data[0] : null))).toEqual(["a", "1", "2"]);
  for (const entry of chunks) expect(new TextEncoder().encode(JSON.stringify(entry.chunk)).length).toBeLessThan(512 * 1024);
});

test("size rollover uploads without waiting for flush or the capture timer", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const posted = Promise.withResolvers<ReplayChunk>();
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    maxRawBytes: 2048, chunkIntervalMs: 60_000, worker: () => null,
    fetch: async (_url, init) => {
      const json = typeof init.body === "string" ? init.body : await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
      posted.resolve(JSON.parse(json));
      return new Response(null, { status: 200 });
    } });
  await delivery.beginSession("s");
  await delivery.append({ ...event, data: "a".repeat(500) });
  await delivery.append({ ...event, data: "b".repeat(500) });
  const chunk = await posted.promise;
  expect(chunk.seq).toBe(0);
  expect(chunk.events.map(e => e.data)).toEqual(["a".repeat(500)]);
  await delivery.flush();
});

test("another instance cannot send a mutable chunk under its eventual retry identity", async () => {
  const factory = new IDBFactory();
  const posts: ReplayChunk[] = [];
  const options = { tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test", worker: () => null,
    fetch: async (_url: string, init: RequestInit) => {
      const json = typeof init.body === "string" ? init.body : await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: 200 });
    } };
  const a = createReplayDelivery({ ...options, outbox: await openReplayOutbox("p", factory) });
  const b = createReplayDelivery({ ...options, outbox: await openReplayOutbox("p", factory) });
  await a.beginSession("s");
  await a.append({ ...event, data: "A" });
  await b.beginSession("s");
  await b.flush();
  expect(posts).toEqual([]);
  await a.append({ ...event, data: "B" });
  await a.flush();
  expect(posts.map(chunk => ({ seq: chunk.seq, events: chunk.events.map(e => e.data) }))).toEqual([{ seq: 0, events: ["A", "B"] }]);
});

test("capture rollover and flush persist without bypassing scheduled retry backoff", async () => {
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const scheduled = Promise.withResolvers<void>();
  const retries: Array<{ run: () => Promise<void>; delay: number }> = [];
  const posts: ReplayChunk[] = [];
  const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: "legacy" }), ingestUrl: "https://ingest.test",
    maxRawBytes: 2048, chunkIntervalMs: 60_000, random: () => 0.5, worker: () => null,
    schedule: (run, delay) => { retries.push({ run, delay }); scheduled.resolve(); },
    fetch: async (_url, init) => {
      const json = typeof init.body === "string" ? init.body : await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
      posts.push(JSON.parse(json));
      return new Response(null, { status: 503 });
    } });
  await delivery.beginSession("s");
  await delivery.append({ ...event, data: "a".repeat(500) });
  await delivery.append({ ...event, data: "b".repeat(500) });
  await scheduled.promise;
  // flush waits for any first attempt still settling, then must honor backoff.
  await delivery.flush();
  for (let i = 0; i < 4; i++) await delivery.append({ ...event, data: String(i).repeat(500) });
  await delivery.flush();
  expect(posts).toHaveLength(1);
  expect(retries.map(retry => retry.delay)).toEqual([750]);
  expect((await outbox.pending()).map(entry => entry.chunk.seq)).toEqual([0, 1, 2, 3, 4, 5]);
  await retries[0]!.run();
  expect(posts).toHaveLength(2);
  expect(posts[1]!.chunk_id).toBe(posts[0]!.chunk_id);
  expect(posts[1]!.seq).toBe(0);
  expect(retries.map(retry => retry.delay)).toEqual([750, 1500]);
  await delivery.flush();
  expect(posts).toHaveLength(2);
});
