import { expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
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
});
