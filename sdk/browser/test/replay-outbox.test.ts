import { expect, test } from "bun:test";
import { IDBFactory, IDBObjectStore } from "fake-indexeddb";
import { openReplayOutbox, type OpenReplayRecord, type ReplayChunkLoss } from "../src/replay-outbox";
import { createReplayDelivery } from "../src/replay-delivery";
import { createTokens } from "../src/token";

function record(seq = 0): OpenReplayRecord {
  const chunk_id = String(seq),
    ts = new Date().toISOString();
  return {
    key: JSON.stringify(["p", chunk_id]),
    partition: "p",
    bytes: 250,
    createdAt: Date.now(),
    ownerId: "A",
    epoch: 1,
    claimedBy: null,
    heartbeatAt: Date.now(),
    chunk: {
      session_id: "s",
      seq,
      chunk_id,
      first_ts: ts,
      last_ts: ts,
      sent_at: ts,
      events: [{ timestamp: 1, type: 2, data: "SECRET_USER_TEXT" }],
    },
  };
}
async function abortWrite<T>(run: () => Promise<T>) {
  const put = IDBObjectStore.prototype.put;
  IDBObjectStore.prototype.put = function (...args) {
    const req = put.apply(this, args);
    if (this.name === "chunks") req.onsuccess = () => this.transaction.abort();
    return req;
  };
  try {
    return await run();
  } finally {
    IDBObjectStore.prototype.put = put;
  }
}

test("abort preserves the prior sealed entry and committed open version", async () => {
  const losses: ReplayChunkLoss[] = [];
  const box = await openReplayOutbox("p", new IDBFactory(), 700, {
    onChunkLost: (loss) => {
      losses.push(loss);
      throw Error();
    },
  });
  const prior = { chunk: record().chunk, createdAt: Date.now(), attempt: 1 };
  await box.save(prior);
  await expect(abortWrite(() => box.save({ ...prior, chunk: record(1).chunk }))).rejects.toThrow();
  expect(await box.pending()).toEqual([prior]);
  const row = record(1);
  expect(await box.createOpen(row)).toBe(true);
  expect(await abortWrite(() => box.updateOpen({ ...row, chunk: { ...row.chunk, events: [] } }))).toBe(false);
  expect((await box.listOpen())[0]?.chunk).toEqual(row.chunk);
  expect(losses).toEqual([]);
  expect(await abortWrite(() => box.createOpen(record(2)))).toBe(false);
  expect(losses).toEqual([{ session_id: "s", seq: 2, reason: "storage_failed" }]);
  expect(JSON.stringify(losses)).not.toContain("SECRET_USER_TEXT");
  expect(await box.discard("missing", "http_400")).toBe(false);
});

test("one claim fences both stale and current writers, even across interrupted promotion", async () => {
  const box = await openReplayOutbox("p", new IDBFactory());
  const row = record();
  await box.createOpen(row);
  expect(await box.createOpen(row)).toBe(false);
  expect(await box.updateOpen({ ...row, epoch: 2 })).toBe(false);
  const claims = await Promise.all(["a", "b"].map((token) => box.claimOpen("0", token)));
  expect(claims.filter(Boolean)).toHaveLength(1);
  expect(await box.updateOpen(row)).toBe(false);
  expect((await box.listOpen())[0]?.chunk).toEqual(row.chunk);
  await box.save({ chunk: row.chunk, createdAt: row.createdAt, attempt: 1 });
  await box.completeOpen(claims[0]!, "a");
  expect(await box.listOpen()).toEqual([]);
  expect((await box.pending()).map((e) => e.chunk)).toEqual([row.chunk]);
});

test("combined budget, expiry and shred fence writes and report only actual losses", async () => {
  const losses: ReplayChunkLoss[] = [];
  let now = Date.now();
  const box = await openReplayOutbox("p", new IDBFactory(), 450, { now: () => now, onChunkLost: (l) => losses.push(l) });
  const row = record();
  await box.createOpen(row);
  await box.save({ chunk: record(1).chunk, createdAt: now + 10, attempt: 1 });
  expect(await box.updateOpen(row)).toBe(false);
  now += 86400020;
  expect(await box.pending()).toEqual([]);
  await box.createOpen({ ...record(2), createdAt: now });
  await box.shred("s");
  expect(await box.listOpen()).toEqual([]);
  expect(await box.createOpen(record(3))).toBe(false);
  expect(losses.map((l) => l.reason)).toEqual(["budget_evicted", "expired"]);
});

test("existing sealed version one retains its rows, watermark, and shred", async () => {
  const factory = new IDBFactory();
  const row = record(7);
  await new Promise<void>((resolve, reject) => {
    const req = factory.open("turmeric-replay", 1);
    req.onupgradeneeded = () => {
      const chunks = req.result.createObjectStore("chunks", { keyPath: "key" });
      const sessions = req.result.createObjectStore("sessions", { keyPath: "key" });
      chunks.put({ key: row.key, partition: "p", chunk: row.chunk, bytes: row.bytes, createdAt: row.createdAt, attempt: 1 });
      for (const id of ["s", "deleted"])
        sessions.put({ key: JSON.stringify(["p", id]), partition: "p", next: 10, shredded: id === "deleted" });
    };
    req.onerror = () => reject(req.error);
    req.onsuccess = () => {
      req.result.close();
      resolve();
    };
  });
  const box = await openReplayOutbox("p", factory);
  const seq: number[] = [];
  const delivery = createReplayDelivery({
    outbox: box,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "",
    worker: () => null,
    fetch: async (_, init) => {
      const text = await new Response(
        new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
      ).text();
      seq.push(JSON.parse(text).seq);
      return new Response();
    },
  });
  await delivery.beginSession("s");
  await delivery.flush();
  expect(seq).toEqual([7]);
  expect(await box.allocate("s")).toBe(10);
  expect(await box.allocate("deleted")).toBeNull();
  await delivery.stop();
});
