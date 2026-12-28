import { describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { createMemoryOutbox, openOutbox, type Outbox } from "../src/outbox.ts";
import { createTransport, type FetchLike } from "../src/transport.ts";
import type { Batch } from "../src/wire.gen.ts";
import { capturedRetries, decodedBody } from "./delivery-helpers.ts";

const CHANNELS = ["events", "network", "errors", "vitals"] as const;
type Channel = typeof CHANNELS[number];
type Fault = number | "lost" | "partial" | undefined;
const bytes = (text: string) => new TextEncoder().encode(text).length;

const outboxes: [string, () => Promise<Outbox>][] = [
  ["IndexedDB", () => openOutbox(new IDBFactory())],
  ["memory", async () => createMemoryOutbox()],
];

function records(prefix: string, count: number, text: string) {
  return Array.from({ length: count }, (_, i) => ({ uuid: `${prefix}${i}`, session_id: "s", text }));
}

function makeBatch(id: string, channels: Partial<Record<Channel, unknown[]>>): Batch {
  return {
    batch_id: id, sent_at: new Date(0).toISOString(), attempt: 1,
    sdk: { name: "@turmeric/browser", version: "0.1.0" }, events: [], ...channels,
  } as Batch;
}

// About 600,000 UTF-8 bytes of CJK and emoji over four channels.
const mixed = () => {
  const text = "漢字🙂".repeat(500);
  return makeBatch("original", {
    events: records("e", 50, text), network: records("n", 30, text),
    errors: records("r", 20, text), vitals: records("v", 20, text),
  });
};
// 120 events, about 600,000 bytes: over the SDK budget, inside every ingest limit once gzipped.
const acceptable = () => makeBatch("original", { events: records("e", 120, "x".repeat(5000)) });

// The limits and the batch_id idempotency of the real ingest. `faults` answer
// successive accepted-size requests: a status without storing, a lost 200 after
// storing, or a 503 after storing one channel.
function fakeIngest(faults: Fault[] = [], onPost?: () => Promise<void>) {
  const posts: { batch: Batch; status: number; size: number }[] = [];
  const stored = Object.fromEntries(CHANNELS.map(c => [c, [] as unknown[]])) as Record<Channel, unknown[]>;
  const seen = new Map<string, { fingerprint: string; channels: Set<Channel> }>();
  const fetch: FetchLike = async (url, init) => {
    await onPost?.();
    const batch = await decodedBody({ url, init });
    const size = bytes(JSON.stringify(batch));
    const wire = (await new Response(init.body as BodyInit).arrayBuffer()).byteLength;
    const answer = (status: number) => {
      posts.push({ batch, status, size });
      return new Response(null, { status });
    };
    if (wire > 524_288 || size > 4_194_304 || CHANNELS.some(c => (batch[c]?.length ?? 0) > 500)) return answer(413);
    const fault = faults.shift();
    if (typeof fault === "number") return answer(fault);
    const fingerprint = JSON.stringify({ ...batch, sent_at: undefined, attempt: undefined });
    const entry = seen.get(batch.batch_id) ?? { fingerprint, channels: new Set<Channel>() };
    if (entry.fingerprint !== fingerprint) return answer(409);
    seen.set(batch.batch_id, entry);
    for (const c of CHANNELS) {
      if (!batch[c]?.length || entry.channels.has(c)) continue;
      entry.channels.add(c);
      stored[c].push(...batch[c]!);
      if (fault === "partial") return answer(503);
    }
    if (fault === "lost") {
      posts.push({ batch, status: 0, size });
      throw new TypeError("answer lost");
    }
    return answer(200);
  };
  return { fetch, posts, stored, ids: () => posts.map(p => p.batch.batch_id), statuses: () => posts.map(p => p.status) };
}

function client(outbox: Outbox, fetch: FetchLike, gzip: boolean) {
  const retry = capturedRetries();
  const transport = createTransport({
    ingestUrl: "https://ingest.example.test", token: "t", outbox, fetch, gzip,
    schedule: retry.schedule, random: () => 0,
  });
  return { transport, retries: retry.retries };
}

function expectStoredOnce(stored: Record<Channel, unknown[]>, batch: Batch) {
  for (const c of CHANNELS) expect(stored[c]).toEqual(batch[c] ?? []);
}

describe.each(outboxes)("oversized batches with the %s outbox", (_name, open) => {
  test("splits a CJK and emoji batch by UTF-8 bytes and delivers each record once, in order", async () => {
    const ingest = fakeIngest();
    const batch = mixed();
    expect(bytes(JSON.stringify(batch))).toBeGreaterThan(550_000);
    await client(await open(), ingest.fetch, false).transport.send(batch);

    expect(ingest.posts.length).toBeGreaterThanOrEqual(2);
    for (const post of ingest.posts) expect(post.size).toBeLessThanOrEqual(500_000);
    expect(ingest.statuses()).toEqual(ingest.posts.map(() => 200));
    expect(new Set([...ingest.ids(), "original"]).size).toBe(ingest.posts.length + 1);
    expectStoredOnce(ingest.stored, batch);
  });

  test("keeps every part at 500 records per channel", async () => {
    const ingest = fakeIngest();
    const batch = makeBatch("original", { events: records("e", 600, "") });
    await client(await open(), ingest.fetch, false).transport.send(batch);

    expect(ingest.posts.map(p => p.batch.events.length)).toEqual([300, 300]);
    expectStoredOnce(ingest.stored, batch);
  });

  test("saves all parts first, holds later parts on 503, and resumes with stable IDs", async () => {
    for (const reload of [false, true]) {
      const outbox = await open();
      let saved: string[] | undefined;
      const ingest = fakeIngest([503], async () => { saved ??= (await outbox.pending()).map(b => b.batch_id); });
      const first = client(outbox, ingest.fetch, false);
      const batch = mixed();
      await first.transport.send(batch);

      expect(ingest.posts).toHaveLength(1);
      expect(saved!.length).toBeGreaterThanOrEqual(2);
      expect(ingest.ids()).toEqual([saved![0]!]);

      if (reload) await client(outbox, ingest.fetch, false).transport.replay();
      else await first.retries[0]!.run();

      expect(ingest.ids()).toEqual([saved![0]!, ...saved!]);
      expect(ingest.posts.slice(0, 3).map(p => p.batch.attempt)).toEqual([1, 2, 1]);
      expect(await outbox.pending()).toEqual([]);
      expectStoredOnce(ingest.stored, batch);
    }
  });

  test.each([413, 400, 409])("drops a part on %i without splitting it again and still sends the next", async (status) => {
    const outbox = await open();
    const ingest = fakeIngest([status]);
    await client(outbox, ingest.fetch, false).transport.send(mixed());

    expect(ingest.statuses()).toEqual([status, 200]);
    expect(new Set(ingest.ids()).size).toBe(2);
    expect(await outbox.pending()).toEqual([]);
  });

  test.each([
    ["600,000 plain bytes", false, mixed],
    ["600 events in one channel", true, () => makeBatch("original", { events: records("e", 600, "") })],
  ])("replay replaces a saved batch that ingest must refuse: %s", async (_case, gzip, make) => {
    const outbox = await open();
    await outbox.save(make());
    const ingest = fakeIngest();
    await client(outbox, ingest.fetch, gzip).transport.replay();

    expect(ingest.ids()).not.toContain("original");
    expect(ingest.statuses()).toEqual(ingest.posts.map(() => 200));
    expect(await outbox.pending()).toEqual([]);
    expectStoredOnce(ingest.stored, make());
  });

  test.each(["lost", "partial"] as const)("replay never splits a batch ingest may have stored (%s answer)", async (fault) => {
    const outbox = await open();
    const batch = fault === "partial"
      ? { ...acceptable(), network: records("n", 1, "x") } as unknown as Batch
      : acceptable();
    await outbox.save(batch);
    const ingest = fakeIngest([fault]);
    await client(outbox, ingest.fetch, true).transport.replay();
    await client(outbox, ingest.fetch, true).transport.replay();

    expect(ingest.ids()).toEqual(["original", "original"]);
    expect(ingest.statuses().at(-1)).toBe(200);
    expect(await outbox.pending()).toEqual([]);
    expectStoredOnce(ingest.stored, batch);
  });

  test("one record over the budget keeps its batch_id", async () => {
    const batch = makeBatch("original", { events: records("e", 1, "x".repeat(600_000)) });

    const plain = fakeIngest();
    const outbox = await open();
    await client(outbox, plain.fetch, false).transport.send(batch);
    expect(plain.ids()).toEqual(["original"]);
    expect(plain.statuses()).toEqual([413]);
    expect(await outbox.pending()).toEqual([]);

    for (const faults of [[], [503]]) {
      const expected = Array(faults.length + 1).fill("original");
      const ingest = fakeIngest(faults);
      const sender = client(await open(), ingest.fetch, true);
      await sender.transport.send(batch);
      for (const retry of sender.retries) await retry.run();
      expect(ingest.ids()).toEqual(expected);
      expectStoredOnce(ingest.stored, batch);
    }
  });

  test("two replays that read the same batch post each record once", async () => {
    const outbox = await open();
    const batch = mixed();
    await outbox.save(batch);
    const bothRead = Promise.withResolvers<void>();
    let reads = 0;
    let parts = 0;
    const shared: Outbox = {
      ...outbox,
      async pending(now) {
        const pending = await outbox.pending(now);
        if (++reads === 2) bothRead.resolve();
        await bothRead.promise;
        return pending;
      },
      async replaceAll(old, batches, now) {
        const replaced = await outbox.replaceAll(old, batches, now);
        if (replaced) parts += batches.length;
        return replaced;
      },
    };
    const ingest = fakeIngest();
    await Promise.all([1, 2].map(() => client(shared, ingest.fetch, false).transport.replay()));

    expect(ingest.posts).toHaveLength(parts);
    expectStoredOnce(ingest.stored, batch);
    expect(await outbox.pending()).toEqual([]);
  });

  test("replaceAll swaps one batch for its parts, in order and within its partition", async () => {
    const root = await open();
    const view = root.scoped("a");
    const ids = async (outbox: Outbox) => (await outbox.pending(1000)).map(b => b.batch_id);
    await view.save(makeBatch("kept", {}), 10);
    await view.save(makeBatch("old", {}), 20);

    expect(await view.replaceAll("missing", [makeBatch("p1", {})], 30)).toBe(false);
    expect(await ids(view)).toEqual(["kept", "old"]);

    expect(await view.replaceAll("old", [makeBatch("z", {}), makeBatch("kept", {}), makeBatch("a", {})], 30)).toBe(true);
    // "kept" keeps createdAt 10; the new parts follow in the given order.
    expect(await ids(view)).toEqual(["kept", "z", "a"]);
    expect(await ids(root)).toEqual([]);
  });

  test("replaceAll evicts the oldest entries down to 200", async () => {
    const outbox = await open();
    for (let i = 0; i < 200; i++) await outbox.save(makeBatch(`b${i}`, {}), i);
    await outbox.replaceAll("b100", [makeBatch("p0", {}), makeBatch("p1", {}), makeBatch("p2", {})], 500);
    const ids = (await outbox.pending(1000)).map(b => b.batch_id);

    expect(ids).toHaveLength(200);
    expect(ids.slice(0, 1)).toEqual(["b2"]);
    expect(ids.slice(-3)).toEqual(["p0", "p1", "p2"]);
  });
});

test("an aborted IndexedDB replaceAll keeps the old entry", async () => {
  const outbox = await openOutbox(new IDBFactory());
  await outbox.save(makeBatch("old", {}));
  const uncloneable = { ...makeBatch("p1", {}), events: [() => {}] } as unknown as Batch;

  await expect(outbox.replaceAll("old", [makeBatch("p0", {}), uncloneable])).rejects.toBeDefined();
  expect((await outbox.pending()).map(b => b.batch_id)).toEqual(["old"]);
});

test("unload still halves an oversized batch at the 52,428-byte budget with fresh IDs", async () => {
  const bodies: Blob[] = [];
  const batch = makeBatch("original", { events: records("e", 30, "x".repeat(2000)), errors: records("r", 10, "y".repeat(2000)) });
  createTransport({
    ingestUrl: "https://ingest.example.test", token: "t", gzip: true, outbox: createMemoryOutbox(),
    handoffBudget: { reserve: () => () => {} },
    sendBeacon: (_url, body) => { bodies.push(body); return true; },
  }).unload(batch);
  const pieces = await Promise.all(bodies.map(async body => JSON.parse(await body.text()) as Batch));

  expect(pieces.map(p => [p.events.length, p.errors?.length ?? 0])).toEqual([[20, 0], [10, 10]]);
  expect(pieces.map(p => p.batch_id)).not.toContain("original");
});
