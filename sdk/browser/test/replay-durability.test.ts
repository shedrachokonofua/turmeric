import { expect, test } from "bun:test";
import { IDBFactory, IDBObjectStore } from "fake-indexeddb";
import { createReplayDelivery, requestToken } from "../src/replay-delivery.ts";
import {
  openReplayOutbox,
  REPLAY_BUDGET_BYTES,
  type OpenReplayRecord,
  type ReplayChunk,
  type ReplayChunkLoss,
  type SyncMarkStore,
} from "../src/replay-outbox.ts";
import { createHandoffBudget } from "../src/handoff.ts";
import { createTokens, type Tokens } from "../src/token.ts";
import { createCapture } from "../src/capture.ts";
import { SDK_INFO } from "../src/sdk.ts";

const baseEvent = { type: 2, timestamp: 1790000000000, data: { text: "hello" } };
const DAY_MS = 24 * 60 * 60 * 1000;

function makeToken(session_id: string, iat: number, exp: number): string {
  return `tmt1.${btoa(JSON.stringify({ kid: "k", project: "p", origin: "https://app.test", session_id, iat, exp }))
    .replace(/=/g, "")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")}.sig`;
}

function makeMarkStore(opts: { failSet?: boolean; maxMarks?: number } = {}) {
  const data = new Map<string, string>();
  let failSet = opts.failSet ?? false;
  const store: SyncMarkStore = {
    getItem: (k) => data.get(k) ?? null,
    setItem: (k, v) => {
      if (failSet) throw new Error("QuotaExceededError");
      data.set(k, v);
    },
  };
  return {
    store,
    data,
    setFail: (v: boolean) => {
      failSet = v;
    },
    snapshot: (): SyncMarkStore => {
      const snap = new Map(data);
      return {
        getItem: (k) => snap.get(k) ?? null,
        setItem: () => {
          /* frozen */
        },
      };
    },
  };
}

function snapshotIDB(src: IDBFactory): Promise<IDBFactory> {
  return new Promise((resolve, reject) => {
    const dst = new IDBFactory();
    const copyDb = async (name: string, stores: string[]) => {
      const srcDb = await new Promise<IDBDatabase>((res, rej) => {
        const req = src.open(name);
        req.onsuccess = () => res(req.result);
        req.onerror = () => rej(req.error);
      });
      const dstDb = await new Promise<IDBDatabase>((res, rej) => {
        const req = dst.open(name, srcDb.version);
        req.onupgradeneeded = () => {
          for (const s of stores) req.result.createObjectStore(s, { keyPath: "key" });
        };
        req.onsuccess = () => res(req.result);
        req.onerror = () => rej(req.error);
      });
      for (const s of stores) {
        if (!srcDb.objectStoreNames.contains(s)) continue;
        const rows = await new Promise<unknown[]>((res, rej) => {
          const req = srcDb.transaction(s).objectStore(s).getAll();
          req.onsuccess = () => res(req.result);
          req.onerror = () => rej(req.error);
        });
        await new Promise<void>((res, rej) => {
          const tx = dstDb.transaction(s, "readwrite");
          const store = tx.objectStore(s);
          for (const row of rows) store.put(structuredClone(row));
          tx.oncomplete = () => res();
          tx.onerror = () => rej(tx.error);
        });
      }
      srcDb.close();
      dstDb.close();
    };
    copyDb("turmeric-replay", ["chunks", "sessions"])
      .then(() => copyDb("turmeric-replay-open", ["chunks", "meta"]))
      .then(() => resolve(dst), reject);
  });
}

async function decodeBody(init: RequestInit): Promise<ReplayChunk> {
  const json =
    typeof init.body === "string"
      ? init.body
      : await new Response(
          new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip")),
        ).text();
  return JSON.parse(json) as ReplayChunk;
}

function fakeLocks() {
  const held = new Set<string>();
  return {
    held,
    async request(name: string, _opts: { mode: "exclusive"; ifAvailable?: true }, cb: (lock: object | null) => Promise<void>) {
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

function seedLegacyRow(
  factory: IDBFactory,
  dbName: "turmeric-replay" | "turmeric-replay-open",
  row: Record<string, unknown>,
) {
  return new Promise<void>((resolve, reject) => {
    const req = factory.open(dbName, 1);
    req.onupgradeneeded = () => {
      req.result.createObjectStore("chunks", { keyPath: "key" });
      req.result.createObjectStore(dbName === "turmeric-replay" ? "sessions" : "meta", { keyPath: "key" });
    };
    req.onerror = () => reject(req.error);
    req.onsuccess = () => {
      const db = req.result;
      const tx = db.transaction("chunks", "readwrite");
      tx.objectStore("chunks").put(row);
      tx.oncomplete = () => {
        db.close();
        resolve();
      };
      tx.onerror = () => reject(tx.error);
    };
  });
}

test("SDK_INFO.version is 0.2.0 and events emit $lib_version 0.2.0", () => {
  expect(SDK_INFO.version).toBe("0.2.0");
  const pushed: Array<{ properties: Record<string, unknown> }> = [];
  const cap = createCapture({
    distinctId: () => "d",
    sessionId: () => "s",
    release: undefined,
    beforeSend: undefined,
    rateLimit: { perSecond: 10, burst: 10 },
    push: (e) => pushed.push(e as unknown as { properties: Record<string, unknown> }),
    clock: () => 1790000000000,
    uuid: () => "u",
    page: () => ({
      url: "https://app.test/",
      referrer: "",
      title: "",
      viewportWidth: 100,
      viewportHeight: 100,
      screenWidth: 100,
      screenHeight: 100,
    }),
  });
  cap.enqueue("ping", {});
  expect(pushed[0]!.properties.$lib_version).toBe("0.2.0");
});

test("mark timing: freezing storage at the moment of sendBeacon preserves may_have_reached_ingest", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const outboxA = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  let frozenFactoryPromise: Promise<IDBFactory> | null = null;
  let frozenMarks: SyncMarkStore | null = null;
  let beaconCalls = 0;

  const deliveryA = createReplayDelivery({
    outbox: outboxA,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    now: () => time,
    worker: () => null,
    handoffBudget: createHandoffBudget(),
    schedule: () => {},
    fetch: async () => new Response(null, { status: 503 }),
    sendBeacon: () => {
      beaconCalls++;
      // Freeze BOTH IndexedDB and sync mark store at the exact moment sendBeacon is called.
      // Any IDB write started during pagehide is NOT committed in this snapshot.
      frozenFactoryPromise = snapshotIDB(factory);
      frozenMarks = marks.snapshot();
      return true;
    },
  });

  await deliveryA.beginSession("s");
  await deliveryA.append(baseEvent);
  deliveryA.finalHandoff();
  expect(beaconCalls).toBe(1);
  // Capture frozen state before any late IDB write can finish.
  const frozenFactory = await frozenFactoryPromise!;
  await deliveryA.stop();

  // New instance on frozen storage MUST see may_have_reached_ingest.
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const outboxB = await openReplayOutbox("p", frozenFactory, undefined, {
    now: () => time,
    markStore: frozenMarks!,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const openRows = await outboxB.listOpen(time);
  const sealedRows = await outboxB.pending(time);
  const all = [...openRows, ...sealedRows];
  expect(all).toHaveLength(1);
  expect(all[0]!.sendState).toBe("may_have_reached_ingest");

  // Moving past 24h on frozen storage reports $replay_chunk_unsettled, NEVER $replay_chunk_lost.
  time += DAY_MS + 1;
  expect(await outboxB.listOpen(time)).toEqual([]);
  expect(await outboxB.pending(time)).toEqual([]);
  expect(losses).toEqual([]);
  expect(unsettled).toHaveLength(1);
  expect(unsettled[0]).toEqual({ session_id: "s", seq: 0, reason: "expired" });
});

test("pagehide mark that cannot be recorded blocks beacon and leaves chunk stored as not_sent", async () => {
  const time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore({ failSet: true });
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  let beacons = 0;
  let keepalives = 0;
  const delivery = createReplayDelivery({
    outbox,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    now: () => time,
    worker: () => null,
    handoffBudget: createHandoffBudget(),
    schedule: () => {},
    sendBeacon: () => {
      beacons++;
      return true;
    },
    fetch: async (_url, init) => {
      if (init.keepalive) keepalives++;
      return new Response(null, { status: 503 });
    },
  });
  await delivery.beginSession("s");
  await delivery.append(baseEvent);
  delivery.finalHandoff();
  expect(beacons).toBe(0);
  expect(keepalives).toBe(0);
  await delivery.stop();
  const stored = await outbox.pending(time);
  expect(stored).toHaveLength(1);
  expect(stored[0]!.sendState).toBe("not_sent");
});

test("pagehide does not mark chunks skipped due to missing token or quota", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const outbox = await openReplayOutbox("p", factory, undefined, {
    now: () => time,
    markStore: marks.store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  let beacons = 0;
  const noCachedToken: Tokens = {
    current: () => "s",
    setSession: () => {},
    cachedFor: () => null,
    forSession: async () => null,
    invalidate: () => {},
  };
  const delivery = createReplayDelivery({
    outbox,
    tokens: noCachedToken,
    ingestUrl: "https://ingest.test",
    now: () => time,
    worker: () => null,
    handoffBudget: createHandoffBudget(),
    schedule: () => {},
    sendBeacon: () => {
      beacons++;
      return true;
    },
  });
  await delivery.beginSession("s");
  await delivery.append(baseEvent);
  delivery.finalHandoff();
  expect(beacons).toBe(0);
  expect(marks.data.size).toBe(0);
  await delivery.stop();
  time += DAY_MS + 1;
  await outbox.pending(time);
  expect(unsettled).toEqual([]);
  expect(losses).toEqual([{ session_id: "s", seq: 0, reason: "expired" }]);
});

test("accepted beacon with and without storage, and lost response", async () => {
  // Case A: accepted beacon where ingest stored it -> resend returns 200 -> silent cleanup.
  {
    let time = 1790000000000;
    const factory = new IDBFactory();
    const marks = makeMarkStore();
    const losses: ReplayChunkLoss[] = [];
    const unsettled: ReplayChunkLoss[] = [];
    const outbox = await openReplayOutbox("p", factory, undefined, {
      now: () => time,
      markStore: marks.store,
      onChunkLost: (l) => losses.push(l),
      onChunkUnsettled: (u) => unsettled.push(u),
    });
    const sent: ReplayChunk[] = [];
    const d1 = createReplayDelivery({
      outbox,
      tokens: createTokens({ initial: "legacy" }),
      ingestUrl: "https://ingest.test",
      now: () => time,
      worker: () => null,
      handoffBudget: createHandoffBudget(),
      schedule: () => {},
      sendBeacon: () => true,
      fetch: async () => new Response(null, { status: 503 }),
    });
    await d1.beginSession("s");
    await d1.append(baseEvent);
    d1.finalHandoff();
    await d1.stop();

    time += 1000;
    const d2 = createReplayDelivery({
      outbox: await openReplayOutbox("p", factory, undefined, {
        now: () => time,
        markStore: marks.store,
        onChunkLost: (l) => losses.push(l),
        onChunkUnsettled: (u) => unsettled.push(u),
      }),
      tokens: createTokens({ initial: "legacy" }),
      ingestUrl: "https://ingest.test",
      now: () => time,
      worker: () => null,
      fetch: async (_url, init) => {
        sent.push(await decodeBody(init));
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    });
    await d2.beginSession("s");
    await d2.flush();
    expect(sent).toHaveLength(1);
    expect(losses).toEqual([]);
    expect(unsettled).toEqual([]);
    expect(await outbox.pending(time)).toEqual([]);
    await d2.stop();
  }

  // Case B: accepted beacon without storage that expires before reconnect -> unsettled only.
  {
    let time = 1790000000000;
    const factory = new IDBFactory();
    const marks = makeMarkStore();
    const losses: ReplayChunkLoss[] = [];
    const unsettled: ReplayChunkLoss[] = [];
    const outbox = await openReplayOutbox("p", factory, undefined, {
      now: () => time,
      markStore: marks.store,
      onChunkLost: (l) => losses.push(l),
      onChunkUnsettled: (u) => unsettled.push(u),
    });
    const d = createReplayDelivery({
      outbox,
      tokens: createTokens({ initial: "legacy" }),
      ingestUrl: "https://ingest.test",
      now: () => time,
      worker: () => null,
      handoffBudget: createHandoffBudget(),
      schedule: () => {},
      sendBeacon: () => true,
      fetch: async () => {
        throw new Error("offline");
      },
    });
    await d.beginSession("s");
    await d.append(baseEvent);
    d.finalHandoff();
    await d.stop();
    time += DAY_MS + 1;
    expect(await outbox.pending(time)).toEqual([]);
    expect(losses).toEqual([]);
    expect(unsettled).toEqual([{ session_id: "s", seq: 0, reason: "expired" }]);
  }
});

test("old SDK rows without sendState (open and sealed) resend within lifetime and emit unsettled after expiry", async () => {
  for (const kind of ["open", "sealed"] as const) {
    // Within lifetime: resent with original chunk_id and seq, 200 removes silently.
    {
      const time = 1790000000000;
      const factory = new IDBFactory();
      const marks = makeMarkStore();
      const losses: ReplayChunkLoss[] = [];
      const unsettled: ReplayChunkLoss[] = [];
      const chunk: ReplayChunk = {
        session_id: "old-s",
        seq: 4,
        chunk_id: `legacy-${kind}-live`,
        first_ts: new Date(time).toISOString(),
        last_ts: new Date(time).toISOString(),
        sent_at: new Date(time).toISOString(),
        events: [baseEvent],
      };
      const baseRow = {
        key: JSON.stringify(["p", chunk.chunk_id]),
        partition: "p",
        chunk,
        bytes: 200,
        createdAt: time,
      };
      await seedLegacyRow(
        factory,
        kind === "open" ? "turmeric-replay-open" : "turmeric-replay",
        kind === "open"
          ? { ...baseRow, ownerId: "dead-owner", epoch: 1, claimedBy: null, heartbeatAt: time - 60_000 }
          : { ...baseRow, attempt: 1 },
      );
      const outbox = await openReplayOutbox("p", factory, undefined, {
        now: () => time,
        markStore: marks.store,
        onChunkLost: (l) => losses.push(l),
        onChunkUnsettled: (u) => unsettled.push(u),
      });
      const sent: ReplayChunk[] = [];
      const d = createReplayDelivery({
        outbox,
        locks: null,
        now: () => time,
        tokens: createTokens({ initial: "legacy" }),
        ingestUrl: "https://ingest.test",
        worker: () => null,
        fetch: async (_url, init) => {
          sent.push(await decodeBody(init));
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        },
      });
      await d.beginSession("old-s");
      await d.flush();
      expect(sent.map((c) => ({ id: c.chunk_id, seq: c.seq }))).toEqual([{ id: chunk.chunk_id, seq: 4 }]);
      expect(losses).toEqual([]);
      expect(unsettled).toEqual([]);
      expect(await outbox.pending(time)).toEqual([]);
      expect(await outbox.listOpen(time)).toEqual([]);
      await d.stop();
    }

    // After expiry: exactly one $replay_chunk_unsettled and zero $replay_chunk_lost.
    {
      let time = 1790000000000;
      const factory = new IDBFactory();
      const marks = makeMarkStore();
      const losses: ReplayChunkLoss[] = [];
      const unsettled: ReplayChunkLoss[] = [];
      const chunk: ReplayChunk = {
        session_id: "old-s",
        seq: 7,
        chunk_id: `legacy-${kind}-expired`,
        first_ts: new Date(time).toISOString(),
        last_ts: new Date(time).toISOString(),
        sent_at: new Date(time).toISOString(),
        events: [baseEvent],
      };
      const baseRow = {
        key: JSON.stringify(["p", chunk.chunk_id]),
        partition: "p",
        chunk,
        bytes: 200,
        createdAt: time,
      };
      await seedLegacyRow(
        factory,
        kind === "open" ? "turmeric-replay-open" : "turmeric-replay",
        kind === "open"
          ? { ...baseRow, ownerId: "dead-owner", epoch: 1, claimedBy: null, heartbeatAt: time - 60_000 }
          : { ...baseRow, attempt: 1 },
      );
      time += DAY_MS + 1;
      const outbox = await openReplayOutbox("p", factory, undefined, {
        now: () => time,
        markStore: marks.store,
        onChunkLost: (l) => losses.push(l),
        onChunkUnsettled: (u) => unsettled.push(u),
      });
      await outbox.listOpen(time);
      await outbox.pending(time);
      expect(losses).toEqual([]);
      expect(unsettled).toEqual([{ session_id: "old-s", seq: 7, reason: "expired" }]);
    }
  }
});

test("control: never-sent chunk created by new code expires as $replay_chunk_lost", async () => {
  let time = 1790000000000;
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const outbox = await openReplayOutbox("p", new IDBFactory(), undefined, {
    now: () => time,
    markStore: makeMarkStore().store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: { current: () => "s", setSession: () => {}, cachedFor: () => null, forSession: async () => null, invalidate: () => {} },
    ingestUrl: "https://ingest.test",
    schedule: () => {},
    worker: () => null,
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.stop();
  time += DAY_MS + 1;
  await outbox.pending(time);
  expect(unsettled).toEqual([]);
  expect(losses).toEqual([{ session_id: "s", seq: 0, reason: "expired" }]);
});

test("later terminal rejection after an earlier uncertain send emits unsettled, not lost", async () => {
  let time = 1790000000000;
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const outbox = await openReplayOutbox("p", new IDBFactory(), undefined, {
    now: () => time,
    markStore: makeMarkStore().store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  let calls = 0;
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async () => {
      calls++;
      return calls === 1
        ? new Response(null, { status: 503 })
        : Response.json({ error: "body_too_large" }, { status: 413 });
    },
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.flush();
  expect(calls).toBe(1);
  time += retries[0]!.ms;
  await retries[0]!.run();
  expect(calls).toBe(2);
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([{ session_id: "s", seq: 0, reason: "http_413" }]);
  await d.stop();
});

test("retry isolation: one failing 502 chunk does not block ready chunks; two different chunks in a row pause destination", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const stored = new Set<number>();
  const attempts: number[] = [];
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  const failSeq = new Set([0]);

  const d = createReplayDelivery({
    outbox,
    now: () => time,
    maxRawBytes: 2048,
    chunkIntervalMs: 60_000,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async (_url, init) => {
      const c = await decodeBody(init);
      attempts.push(c.seq);
      if (failSeq.has(c.seq)) return new Response(null, { status: 502 });
      stored.add(c.seq);
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });
  await d.beginSession("s");
  // Seed 3 sealed chunks so chunk 0 fails with 502 while 1 and 2 succeed immediately.
  for (let seq = 0; seq < 3; seq++) {
    const chunk: ReplayChunk = {
      session_id: "s",
      seq,
      chunk_id: `iso-${seq}`,
      first_ts: new Date(time).toISOString(),
      last_ts: new Date(time).toISOString(),
      sent_at: new Date(time).toISOString(),
      events: [baseEvent],
    };
    await outbox.save({ chunk, attempt: 1, createdAt: time, sendState: "not_sent" });
  }
  await d.flush();
  expect(stored.has(1)).toBe(true);
  expect(stored.has(2)).toBe(true);
  expect(stored.has(0)).toBe(false);
  expect(attempts).toEqual([0, 1, 2]);

  // Now fail TWO DIFFERENT chunks in a row (3 and 4) while chunk 5 is ready.
  failSeq.add(3);
  failSeq.add(4);
  for (let seq = 3; seq < 6; seq++) {
    const chunk: ReplayChunk = {
      session_id: "s",
      seq,
      chunk_id: `iso-${seq}`,
      first_ts: new Date(time).toISOString(),
      last_ts: new Date(time).toISOString(),
      sent_at: new Date(time).toISOString(),
      events: [baseEvent],
    };
    await outbox.save({ chunk, attempt: 1, createdAt: time, sendState: "not_sent" });
  }
  attempts.length = 0;
  await d.flush();
  // Chunk 3 fails, chunk 4 fails -> destination pauses, chunk 5 must NOT be attempted yet!
  expect(attempts).toEqual([3, 4]);
  // Calling flush() before backoff ends MUST NOT bypass the destination pause.
  await d.flush();
  expect(attempts).toEqual([3, 4]);
  // Once backoff ends and server recovers, all remaining chunks are stored.
  failSeq.clear();
  time += 60_000;
  await d.flush();
  expect(stored.has(0)).toBe(true);
  expect(stored.has(3)).toBe(true);
  expect(stored.has(4)).toBe(true);
  expect(stored.has(5)).toBe(true);
  await d.stop();
});

test("expiry during a held token renewal does not send the chunk and reports loss", async () => {
  let time = 1790000000000;
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const outbox = await openReplayOutbox("p", new IDBFactory(), undefined, {
    now: () => time,
    markStore: makeMarkStore().store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<string | null>();
  const tokens: Tokens = {
    current: () => "s",
    setSession: () => {},
    cachedFor: () => null,
    forSession: async () => {
      entered.resolve();
      return release.promise;
    },
    invalidate: () => {},
  };
  let posts = 0;
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens,
    ingestUrl: "https://ingest.test",
    worker: () => null,
    fetch: async () => {
      posts++;
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });
  await d.beginSession("s");
  await outbox.save({
    chunk: {
      session_id: "s",
      seq: 0,
      chunk_id: "hold-expire",
      first_ts: new Date(time - DAY_MS + 5_000).toISOString(),
      last_ts: new Date(time - DAY_MS + 5_000).toISOString(),
      sent_at: new Date(time - DAY_MS + 5_000).toISOString(),
      events: [baseEvent],
    },
    attempt: 1,
    createdAt: time - DAY_MS + 5_000,
    sendState: "not_sent",
  });
  const flushing = d.flush();
  await entered.promise;
  // Cross the 24h boundary while token renewal is held (claim lease is 30s).
  time += 6_000;
  // In-flight claim protects against premature expiry removal while held.
  expect(await outbox.pending(time)).toHaveLength(1);
  expect(losses).toEqual([]);
  release.resolve("fresh-token");
  await flushing;
  // After renewal returns, expiry is re-checked: chunk MUST NOT be sent!
  expect(posts).toBe(0);
  expect(await outbox.pending(time)).toEqual([]);
  expect(losses).toEqual([{ session_id: "s", seq: 0, reason: "expired" }]);
  expect(unsettled).toEqual([]);
  await d.stop();
});

test("16 MiB boundary across two instances: admission control, no seq burn, queue_full once per episode, resume", async () => {
  const time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const blockedEvents: Array<{ reason: string }> = [];
  let resumes = 0;
  const losses: ReplayChunkLoss[] = [];
  const boxA = await openReplayOutbox("p", factory, REPLAY_BUDGET_BYTES, {
    now: () => time,
    markStore: marks.store,
    onChunkLost: (l) => losses.push(l),
  });
  const boxB = await openReplayOutbox("p", factory, REPLAY_BUDGET_BYTES, {
    now: () => time,
    markStore: marks.store,
    onChunkLost: (l) => losses.push(l),
  });
  const delivered: ReplayChunk[] = [];
  let allowUploads = false;
  const mkDelivery = (box: typeof boxA) =>
    createReplayDelivery({
      outbox: box,
      locks: null,
      now: () => time,
      tokens: createTokens({ initial: "legacy" }),
      ingestUrl: "https://ingest.test",
      worker: () => null,
      schedule: () => {},
      onBlocked: (b) => blockedEvents.push(b),
      onResume: () => {
        resumes++;
      },
      fetch: async (_url, init) => {
        if (!allowUploads) return new Response(null, { status: 503 });
        delivered.push(await decodeBody(init));
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    });
  const dA = mkDelivery(boxA);
  const dB = mkDelivery(boxB);
  await dA.beginSession("s");
  await dB.beginSession("s");

  // Fill to just below 16 MiB across two instances (4 x 4 MiB - overhead).
  const payload = "x".repeat(4 * 1024 * 1024 - 1024);
  for (let i = 0; i < 4; i++) {
    const chunk: ReplayChunk = {
      session_id: "s",
      seq: await boxA.allocate("s") ?? -1,
      chunk_id: `big-${i}`,
      first_ts: new Date(time).toISOString(),
      last_ts: new Date(time).toISOString(),
      sent_at: new Date(time).toISOString(),
      events: [{ ...baseEvent, data: payload }],
    };
    const row: OpenReplayRecord = {
      key: JSON.stringify(["p", chunk.chunk_id]),
      partition: "p",
      chunk,
      bytes: new TextEncoder().encode(JSON.stringify(chunk)).length,
      createdAt: time + i,
      ownerId: i % 2 === 0 ? "A" : "B",
      epoch: 1,
      claimedBy: null,
      heartbeatAt: time,
      sendState: "not_sent",
    };
    expect(await (i % 2 === 0 ? boxA : boxB).createOpen(row)).toBe(true);
  }
  expect(await boxA.totalBytes(time)).toBeLessThanOrEqual(REPLAY_BUDGET_BYTES);

  // Next event cannot fit -> refused BEFORE allocating a sequence number, emits queue_full ONCE per episode.
  await dA.append({ ...baseEvent, data: "o".repeat(8192) });
  await dA.append({ ...baseEvent, data: "o".repeat(8192) });
  expect(blockedEvents).toEqual([{ reason: "queue_full" }]);
  expect(JSON.stringify(blockedEvents)).not.toContain("overflow");
  expect(losses).toEqual([]);
  expect(await boxA.allocate("s")).toBe(4); // no sequence burned!
  expect((await boxA.listOpen(time)).length).toBe(4);

  // Seal & deliver when connectivity returns: resume fires and zero chunks lost.
  allowUploads = true;
  for (const row of await boxA.listOpen(time)) {
    const c = await boxA.claimOpen(row.chunk.chunk_id, "r");
    if (c) await boxA.completeOpen(c, "r");
  }
  await dA.flush();
  expect(delivered).toHaveLength(4);
  expect(resumes).toBeGreaterThanOrEqual(1);
  expect(losses).toEqual([]);
  await dA.stop();
  await dB.stop();
});

test("long login block: 401 then renewal redirect keeps chunks, blocks HTML 200, resumes within 60s without reload", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const locks = fakeLocks();
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  let loginWorking = false;
  let renewCalls = 0;

  const tokens = createTokens({
    initial: makeToken("s", Math.floor(time / 1000), Math.floor(time / 1000) + 3600),
    renewUrl: "https://app.test/_turmeric/renew",
    clock: () => time,
    schedule: () => {},
    fetch: async (_url, init) => {
      expect(init.redirect).toBe("manual");
      renewCalls++;
      if (!loginWorking) {
        return new Response(null, { status: 302, headers: { location: "https://login.test/" } });
      }
      const iat = Math.floor(time / 1000);
      return Response.json({ token: makeToken("s", iat, iat + 3600), session_id: "s", exp: iat + 3600 });
    },
  });

  const stored = new Set<string>();
  let uploadStep = 0;
  const outbox = await openReplayOutbox("p", factory, undefined, {
    now: () => time,
    markStore: marks.store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  const d = createReplayDelivery({
    outbox,
    locks,
    now: () => time,
    tokens,
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async (_url, init) => {
      expect(init.redirect).toBe("manual");
      uploadStep++;
      if (!loginWorking) {
        if (uploadStep === 1) return Response.json({ error: "expired" }, { status: 401 });
        return new Response("<html>Login</html>", { status: 200, headers: { "content-type": "text/html" } });
      }
      const chunk = await decodeBody(init);
      stored.add(chunk.chunk_id);
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });

  await d.beginSession("s");
  await d.append({ ...baseEvent, data: "committed-before-block" });
  await d.flush();
  // Chunk MUST survive 401 followed by 302 renewal redirect.
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([]);
  expect(await outbox.pending(time)).toHaveLength(1);
  expect(renewCalls).toBe(1);

  // Simulate 5 minutes of login outage: every probe delay stays <= 60_000 ms.
  for (let i = 0; i < 6; i++) {
    const next = retries.shift()!;
    expect(next.ms).toBeLessThanOrEqual(60_000);
    time += next.ms;
    await next.run();
  }
  expect(await outbox.pending(time)).toHaveLength(1);

  // Login recovers: uploads MUST resume within 60s on injected clock, same instance, no reload/new session.
  loginWorking = true;
  const resumedAt = time;
  const wake = retries.shift()!;
  expect(wake.ms).toBeLessThanOrEqual(60_000);
  time += wake.ms;
  await wake.run();
  expect(time - resumedAt).toBeLessThanOrEqual(60_000);
  expect(stored.size).toBe(1);
  expect(await outbox.pending(time)).toEqual([]);
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([]);
  await d.stop();
});

test("requestToken classifies redirects, opaque redirects, HTML 200, and non-token JSON as blocked", async () => {
  const cases: Array<() => Response> = [
    () => new Response(null, { status: 302, headers: { location: "https://login.test" } }),
    () => ({ type: "opaqueredirect", status: 0, ok: false, headers: new Headers() } as Response),
    () => new Response("<html>login</html>", { status: 200, headers: { "content-type": "text/html" } }),
    () => Response.json({ not: "a token" }, { status: 200 }),
    () => new Response(null, { status: 401 }),
    () => new Response(null, { status: 403 }),
  ];
  for (const makeRes of cases) {
    const tokens = createTokens({
      initial: makeToken("a", 0, 10),
      renewUrl: "/_turmeric/renew",
      clock: () => 20_000,
      schedule: () => {},
      fetch: async (_url, init) => {
        expect(init.redirect).toBe("manual");
        return makeRes();
      },
    });
    const res = await requestToken(tokens, "a");
    expect(res.kind).toBe("blocked");
    // Tokens.forSession still returns null (transport.ts contract unchanged).
    expect(await tokens.forSession("a")).toBeNull();
  }
});

test("two instances racing at the 16 MiB budget admit at most one chunk", async () => {
  const time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const budget = 1000;
  const a = await openReplayOutbox("p", factory, budget, { now: () => time, markStore: marks.store });
  const b = await openReplayOutbox("p", factory, budget, { now: () => time, markStore: marks.store });
  const mkRow = (id: string, owner: string): OpenReplayRecord => ({
    key: JSON.stringify(["p", id]),
    partition: "p",
    bytes: 600,
    createdAt: time,
    ownerId: owner,
    epoch: 1,
    claimedBy: null,
    heartbeatAt: time,
    sendState: "not_sent",
    chunk: {
      session_id: "s",
      seq: id === "a" ? 0 : 1,
      chunk_id: id,
      first_ts: new Date(time).toISOString(),
      last_ts: new Date(time).toISOString(),
      sent_at: new Date(time).toISOString(),
      events: [baseEvent],
    },
  });
  const results = await Promise.all([a.createOpen(mkRow("a", "A")), b.createOpen(mkRow("b", "B"))]);
  expect(results.filter(Boolean)).toHaveLength(1);
  expect(await a.totalBytes(time)).toBeLessThanOrEqual(budget);
});

test("only one tab probes renewal while blocked and a new tab honors persisted backoff", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const locks = fakeLocks();
  let probes = 0;
  const tokens: Tokens = {
    current: () => "s",
    setSession: () => {},
    cachedFor: () => null,
    forSession: async () => {
      probes++;
      return null;
    },
    invalidate: () => {},
  };
  const a = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  const b = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  await a.recordBlocked(30_000, time);
  // Before backoff expires, neither tab may claim a probe.
  expect(await a.claimProbe("t1", time)).toBeNull();
  expect(await b.claimProbe("t2", time)).toBeNull();
  // Once backoff expires, only ONE tab wins claimProbe.
  time += 30_000;
  const claims = await Promise.all([a.claimProbe("t1", time), b.claimProbe("t2", time)]);
  expect(claims.filter(Boolean)).toHaveLength(1);
  expect(probes).toBe(0);
  // Finishing with ok unblocks both tabs immediately.
  const winner = claims[0] ? "t1" : "t2";
  await a.finishProbe(winner, true, 0, time);
  expect((await b.getDestState()).blockedUntil).toBe(0);
  void tokens;
});

test("lost fetch response leaves may_have_reached_ingest and resends idempotently", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const losses: ReplayChunkLoss[] = [];
  const unsettled: ReplayChunkLoss[] = [];
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const outbox = await openReplayOutbox("p", factory, undefined, {
    now: () => time,
    markStore: marks.store,
    onChunkLost: (l) => losses.push(l),
    onChunkUnsettled: (u) => unsettled.push(u),
  });
  let calls = 0;
  const sentIds: string[] = [];
  const serverStored = new Set<string>();
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 0.5,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async (_url, init) => {
      const chunk = await decodeBody(init);
      sentIds.push(chunk.chunk_id);
      calls++;
      serverStored.add(chunk.chunk_id);
      if (calls === 1) throw new Error("connection reset after commit");
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.flush();
  expect((await outbox.pending(time))[0]!.sendState).toBe("may_have_reached_ingest");
  time += retries[0]!.ms;
  await retries[0]!.run();
  expect(sentIds).toHaveLength(2);
  expect(sentIds[1]).toBe(sentIds[0]);
  expect(serverStored.size).toBe(1);
  expect(await outbox.pending(time)).toEqual([]);
  expect(losses).toEqual([]);
  expect(unsettled).toEqual([]);
  await d.stop();
});

test("F1: 410 shredded session does not emit queue_full or trigger onResume loop", async () => {
  const time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const blocked: Array<{ reason: string }> = [];
  let resumes = 0;
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    onBlocked: (b) => blocked.push(b),
    onResume: () => {
      resumes++;
      if (resumes < 20) void d.append({ ...baseEvent, data: "restart-snapshot" });
    },
    fetch: async () => Response.json({ error: "session_shredded" }, { status: 410 }),
  });
  await d.beginSession("shredded-s");
  await d.append(baseEvent);
  await d.flush();
  await d.append({ ...baseEvent, data: "after-410-a" });
  await d.append({ ...baseEvent, data: "after-410-b" });
  await d.flush();
  expect(blocked).toEqual([]);
  expect(resumes).toBe(0);
  expect(await outbox.pending(time)).toEqual([]);
  expect(await outbox.listOpen(time)).toEqual([]);
  await d.stop();
});

test("F2: HTML 502 without renewUrl keeps token valid for replay and core delivery and resumes within 60s", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const validToken = makeToken("s", Math.floor(time / 1000), Math.floor(time / 1000) + 86_400);
  const tokens = createTokens({ initial: validToken, clock: () => time, schedule: () => {} });
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  let calls = 0;
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens,
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async () => {
      calls++;
      return calls === 1
        ? new Response("<html>502 Bad Gateway</html>", { status: 502, headers: { "content-type": "text/html" } })
        : new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.flush();
  expect(calls).toBe(1);
  expect(tokens.cachedFor("s")).toBe(validToken);
  expect(await tokens.forSession("s")).toBe(validToken);
  const wake = retries.shift()!;
  expect(wake.ms).toBeLessThanOrEqual(60_000);
  time += wake.ms;
  await wake.run();
  expect(calls).toBe(2);
  expect(tokens.cachedFor("s")).toBe(validToken);
  expect(await outbox.pending(time)).toEqual([]);
  await d.stop();
});

test("F3: upload backoff grows to 60s when renewal succeeds but uploads stay blocked, resets on 200", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  let allowUpload = false;
  let uploads = 0;
  let renewals = 0;
  const tokens = createTokens({
    initial: makeToken("s", Math.floor(time / 1000), Math.floor(time / 1000) + 3600),
    renewUrl: "https://app.test/_turmeric/renew",
    clock: () => time,
    schedule: () => {},
    fetch: async () => {
      renewals++;
      const iat = Math.floor(time / 1000);
      return Response.json({ token: makeToken("s", iat, iat + 3600), session_id: "s", exp: iat + 3600 });
    },
  });
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens,
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: (run, ms) => retries.push({ run, ms }),
    fetch: async () => {
      uploads++;
      if (!allowUpload) return new Response("forbidden", { status: 403, headers: { "content-type": "text/plain" } });
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.flush();
  const delays: number[] = [];
  const start = time;
  while (time - start < 10 * 60 * 1000) {
    const wake = retries.shift()!;
    delays.push(wake.ms);
    time += wake.ms;
    await wake.run();
  }
  expect(delays.slice(0, 7)).toEqual([1000, 2000, 4000, 8000, 16000, 32000, 60000]);
  expect(delays.every((ms) => ms <= 60_000)).toBe(true);
  expect(uploads).toBeLessThan(20);
  expect(renewals).toBeLessThan(20);
  // Once an upload succeeds, failures reset to 0.
  allowUpload = true;
  const wake = retries.shift()!;
  time += wake.ms;
  await wake.run();
  expect(await outbox.pending(time)).toEqual([]);
  expect((await outbox.getDestState()).failures).toBe(0);
  await d.stop();
});

test("pagehide handoff may attempt once during a transient 429 pause while flush honors backoff", async () => {
  let time = 1790000000000;
  const factory = new IDBFactory();
  const marks = makeMarkStore();
  let beacons = 0;
  let fetches = 0;
  const outbox = await openReplayOutbox("p", factory, undefined, { now: () => time, markStore: marks.store });
  const d = createReplayDelivery({
    outbox,
    now: () => time,
    tokens: createTokens({ initial: "legacy" }),
    ingestUrl: "https://ingest.test",
    worker: () => null,
    random: () => 1,
    schedule: () => {},
    handoffBudget: createHandoffBudget(),
    sendBeacon: () => {
      beacons++;
      return true;
    },
    fetch: async () => {
      fetches++;
      return new Response(null, { status: 429 });
    },
  });
  await d.beginSession("s");
  await d.append(baseEvent);
  await d.flush();
  await d.flush();
  expect(fetches).toBe(1);
  d.finalHandoff();
  d.finalHandoff();
  expect(beacons).toBe(1);
  await d.stop();
});
