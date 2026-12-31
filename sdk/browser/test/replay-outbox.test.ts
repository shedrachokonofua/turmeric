import { expect, test } from "bun:test";
import { IDBFactory, IDBObjectStore } from "fake-indexeddb";
import {
  openReplayOutbox,
  type OpenReplayRecord,
  type ReplayChunkLoss,
  type SyncMarkStore,
} from "../src/replay-outbox";
import { createReplayDelivery } from "../src/replay-delivery";
import { createTokens } from "../src/token";

function memoryMarks(): SyncMarkStore & { data: Map<string, string>; freeze: () => void; frozen: () => SyncMarkStore } {
  const data = new Map<string, string>();
  let isFrozen = false;
  const store: SyncMarkStore = {
    getItem: (k) => data.get(k) ?? null,
    setItem: (k, v) => {
      if (!isFrozen) data.set(k, v);
    },
  };
  return {
    ...store,
    data,
    freeze: () => {
      isFrozen = true;
    },
    frozen: () => {
      const snap = new Map(data);
      return {
        getItem: (k) => snap.get(k) ?? null,
        setItem: () => {},
      };
    },
  };
}

function record(seq = 0, opts: { sendState?: "not_sent" | "may_have_reached_ingest" | "unknown"; createdAt?: number; chunkId?: string; bytes?: number } = {}): OpenReplayRecord {
  const chunk_id = opts.chunkId ?? String(seq);
  const ts = new Date().toISOString();
  const createdAt = opts.createdAt ?? Date.now();
  const rec: OpenReplayRecord = {
    key: JSON.stringify(["p", chunk_id]),
    partition: "p",
    bytes: opts.bytes ?? 250,
    createdAt,
    ownerId: "A",
    epoch: 1,
    claimedBy: null,
    heartbeatAt: createdAt,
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
  if (opts.sendState !== undefined) rec.sendState = opts.sendState;
  return rec;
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
  const box = await openReplayOutbox("p", new IDBFactory(), 1000, {
    markStore: memoryMarks(),
    onChunkLost: (loss) => {
      losses.push(loss);
      throw Error();
    },
  });
  const prior = { chunk: record().chunk, createdAt: Date.now(), attempt: 1, sendState: "not_sent" as const };
  await box.save(prior);
  await expect(abortWrite(() => box.save({ ...prior, chunk: record(1).chunk }))).rejects.toThrow();
  expect(await box.pending()).toEqual([prior]);
  const row = record(1, { sendState: "not_sent" });
  expect(await box.createOpen(row)).toBe(true);
  expect(await abortWrite(() => box.updateOpen({ ...row, chunk: { ...row.chunk, events: [] } }))).toBe(false);
  expect((await box.listOpen())[0]?.chunk).toEqual(row.chunk);
  expect(losses).toEqual([]);
  expect(await abortWrite(() => box.createOpen(record(2, { sendState: "not_sent" })))).toBe(false);
  expect(losses).toEqual([{ session_id: "s", seq: 2, reason: "storage_failed" }]);
  expect(JSON.stringify(losses)).not.toContain("SECRET_USER_TEXT");
  expect(await box.discard("missing", "http_400")).toBe(false);
});

test("one claim fences both stale and current writers, even across interrupted promotion", async () => {
  const box = await openReplayOutbox("p", new IDBFactory(), undefined, { markStore: memoryMarks() });
  const row = record(0, { sendState: "not_sent" });
  await box.createOpen(row);
  expect(await box.createOpen(row)).toBe(false);
  expect(await box.updateOpen({ ...row, epoch: 2 })).toBe(false);
  const claims = await Promise.all(["a", "b"].map((token) => box.claimOpen("0", token)));
  expect(claims.filter(Boolean)).toHaveLength(1);
  expect(await box.updateOpen(row)).toBe(false);
  expect((await box.listOpen())[0]?.chunk).toEqual(row.chunk);
  await box.save({ chunk: row.chunk, createdAt: row.createdAt, attempt: 1, sendState: "not_sent" });
  await box.completeOpen(claims[0]!, "a");
  expect(await box.listOpen()).toEqual([]);
  expect((await box.pending()).map((e) => e.chunk)).toEqual([row.chunk]);
});

test("budget admission control never evicts committed chunks or emits budget_evicted", async () => {
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  let now = Date.now();
  const box = await openReplayOutbox("p", new IDBFactory(), 450, {
    now: () => now,
    markStore: memoryMarks(),
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const row = record(0, { sendState: "not_sent", bytes: 250, createdAt: now });
  expect(await box.createOpen(row)).toBe(true);
  // Second chunk would push total to 500 > 450, so createOpen refuses it and preserves row 0.
  expect(await box.createOpen(record(1, { sendState: "not_sent", bytes: 250, createdAt: now + 10 }))).toBe(false);
  expect((await box.listOpen()).map((r) => r.chunk.seq)).toEqual([0]);
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([]);
  // Updating row 0 in place fits while it stays within budget.
  expect(await box.updateOpen({ ...row, bytes: 300 })).toBe(true);
  expect(await box.updateOpen({ ...row, bytes: 500 })).toBe(false);
  expect((await box.listOpen()).map((r) => r.bytes)).toEqual([300]);
  // Expiry removes the committed not_sent chunk with real loss report.
  now += 86400020;
  expect(await box.listOpen(now)).toEqual([]);
  expect(losses).toEqual([{ session_id: "s", seq: 0, reason: "expired" }]);
  expect(unsettled).toEqual([]);
  // Shred removes without loss report and fences future writes.
  expect(await box.createOpen(record(2, { sendState: "not_sent", createdAt: now }))).toBe(true);
  await box.shred("s");
  expect(await box.listOpen(now)).toEqual([]);
  expect(await box.createOpen(record(3, { sendState: "not_sent", createdAt: now }))).toBe(false);
  expect(losses).toHaveLength(1);
});

test("durable ack suppresses leftover open copy, retry saves, and prunes only after lifetime", async () => {
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  let now = Date.now();
  const factory = new IDBFactory();
  const marks = memoryMarks();
  const box = await openReplayOutbox("p", factory, undefined, {
    now: () => now,
    markStore: marks,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const row = record(5, { chunkId: "ack-5", sendState: "not_sent", createdAt: now });
  await box.createOpen(row);
  const claimed = await box.claimOpen("ack-5", "t1");
  // Simulate interrupted promotion: sealed exists AND open still exists.
  await box.save({ chunk: row.chunk, createdAt: now, attempt: 1, sendState: "not_sent" });
  // Acknowledge removes sealed first after committing durable ack, then deletes open copy silently.
  await box.acknowledge("ack-5");
  expect(await box.pending(now)).toEqual([]);
  expect(await box.listOpen(now)).toEqual([]);
  // Recreating via completeOpen or retry save is suppressed by durable ack.
  await box.completeOpen(claimed!, "t1");
  await box.save({ chunk: row.chunk, createdAt: now, attempt: 1, sendState: "not_sent" });
  expect(await box.pending(now)).toEqual([]);
  // Even after advancing past 24h, no loss or unsettled is emitted.
  now += 86_400_001;
  expect(await box.pending(now)).toEqual([]);
  expect(await box.listOpen(now)).toEqual([]);
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([]);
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
  const box = await openReplayOutbox("p", factory, undefined, { markStore: memoryMarks() });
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

test("open.meta contains only tombstones and both DBs remain at version 1", async () => {
  const factory = new IDBFactory();
  const box = await openReplayOutbox("p", factory, undefined, { markStore: memoryMarks() });
  const row = record(1, { chunkId: "c1", sendState: "not_sent" });
  await box.createOpen(row);
  await box.save({ chunk: row.chunk, createdAt: row.createdAt, attempt: 1, sendState: "not_sent" });
  await box.acknowledge("c1");
  await box.recordBlocked(1000);
  for (const [name, storeName] of [
    ["turmeric-replay", "sessions"],
    ["turmeric-replay-open", "meta"],
  ] as const) {
    const { version, values } = await new Promise<{ version: number; values: unknown[] }>((resolve, reject) => {
      const req = factory.open(name);
      req.onerror = () => reject(req.error);
      req.onsuccess = () => {
        const db = req.result;
        const get = db.transaction(storeName).objectStore(storeName).getAll();
        get.onsuccess = () => {
          resolve({ version: db.version, values: get.result });
          db.close();
        };
      };
    });
    expect(version).toBe(1);
    if (name === "turmeric-replay-open") expect(values).toEqual([]);
  }
});
