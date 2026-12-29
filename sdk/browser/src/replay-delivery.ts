import { uuidv7 } from "./identity.ts";
import { replayCompressionWorker } from "./load.ts";
import { sharedHandoffBudget, type HandoffBudget } from "./handoff.ts";
import { backoffDelay, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Tokens } from "./token.ts";
import type {
  OpenReplayRecord,
  ReplayChunkLoss,
  PendingReplay,
  ReplayChunk,
  ReplayEvent,
  ReplayOutbox,
} from "./replay-outbox.ts";

export interface ReplayDelivery {
  beginSession(session: string): Promise<void>;
  append(event: ReplayEvent): Promise<void>;
  flush(): Promise<void>;
  finalHandoff(): void;
  stop(): Promise<void>;
}
export interface ReplayDeliveryOptions {
  outbox: ReplayOutbox;
  locks?: {
    request(
      name: string,
      opts: { mode: "exclusive"; ifAvailable?: true },
      cb: (lock: object | null) => Promise<void>,
    ): Promise<void>;
  } | null;
  now?: () => number;
  leaseMs?: number;
  onChunkLost?: (loss: ReplayChunkLoss) => void;
  tokens: Tokens;
  ingestUrl: string;
  origin?: string;
  fetch?: FetchLike;
  handoffBudget?: HandoffBudget;
  sendBeacon?: (url: string, body: Blob) => boolean;
  schedule?: ScheduleRetry;
  random?: () => number;
  chunkIntervalMs?: number;
  maxRawBytes?: number;
  maxDecompressedBytes?: number;
  worker?: () => Worker | null;
}

export function createReplayDelivery(opts: ReplayDeliveryOptions): ReplayDelivery {
  const fetchFn = opts.fetch ?? fetch;
  const schedule =
    opts.schedule ??
    ((run, ms) => {
      setTimeout(() => void run(), ms);
    });
  const maxRaw = opts.maxRawBytes ?? 512 * 1024;
  const maxDecompressed = opts.maxDecompressedBytes ?? 8 * 1024 * 1024;
  // Multi-event chunks roll over under the plain-JSON wire cap so small chunks
  // fit even without gzip. An indivisible event (e.g. a DOM FullSnapshot) may
  // exceed maxRaw uncompressed when CompressionStream can gzip it under maxRaw.
  const limit = Math.min(maxRaw > 1024 ? maxRaw - 1024 : maxRaw, maxDecompressed);
  const maxDecompressedCap = maxDecompressed > 1024 ? maxDecompressed - 1024 : maxDecompressed;
  const encoder = new TextEncoder();
  let session = "";
  let current: OpenReplayRecord | null = null;
  let timer: number | NodeJS.Timeout | undefined;
  let serial = Promise.resolve();
  let draining: Promise<void> | null = null;
  let retryScheduled = false;
  const ready = new Map<string, { chunk: ReplayChunk; stamp: () => string }>();
  const handedOff = new Set<string>();
  const box = opts.outbox;
  const locks = opts.locks === undefined ? (globalThis.navigator?.locks ?? null) : opts.locks;
  const ownerId = crypto.randomUUID();
  const now = opts.now ?? Date.now;
  const leaseMs = opts.leaseMs ?? 30000;
  const lockName = (owner: string) => `turmeric-replay-owner:${box.partition}:${owner}`;
  let release: (() => void) | undefined;
  let recovery: ReturnType<typeof setInterval> | undefined;
  let writing = false;
  let stopped = false;
  let finalSave = Promise.resolve();

  async function acquire() {
    if (!locks || release) return true;
    const acquired = Promise.withResolvers<boolean>();
    void locks
      .request(lockName(ownerId), { mode: "exclusive" }, async (lock) => {
        if (!lock) return acquired.resolve(false);
        const held = Promise.withResolvers<void>();
        release = held.resolve;
        acquired.resolve(true);
        await held.promise;
      })
      .catch(acquired.reject);
    return acquired.promise;
  }
  function unlock() {
    release?.();
    release = undefined;
  }
  // Serialize everything but `sent_at` once. Ingest reads it as the client clock
  // of this send, so every send stamps its own.
  function prebuild({ sent_at: _createdAt, ...fixed }: ReplayChunk): () => string {
    const head = JSON.stringify(fixed).slice(0, -1);
    return () => `${head},"sent_at":"${new Date(now()).toISOString()}"}`;
  }
  function remember(chunk: ReplayChunk) {
    ready.set(chunk.chunk_id, { chunk, stamp: prebuild(chunk) });
  }
  async function refreshReady() {
    const entries = await box.pending();
    ready.clear();
    for (const entry of entries) remember(entry.chunk);
  }
  async function recover() {
    for (const row of await box.listOpen()) {
      const claim = async () => {
        const token = crypto.randomUUID();
        const claimed = await box.claimOpen(row.chunk.chunk_id, token, {
          expectedOwnerId: row.ownerId,
          expectedEpoch: row.epoch,
          ...(locks ? { lockedOwner: row.ownerId } : { now: now(), leaseMs }),
        });
        if (claimed) await box.completeOpen(claimed, token);
      };
      if (!locks) await claim();
      else
        await locks.request(lockName(row.ownerId), { mode: "exclusive", ifAvailable: true }, async (lock) => {
          if (lock) await claim();
        });
    }
    await refreshReady();
  }
  function queue(run: () => Promise<void>): Promise<void> {
    const next = serial.then(run);
    serial = next.catch(() => {});
    return next;
  }
  async function seal(): Promise<void> {
    clearTimeout(timer);
    if (!current) return;
    const row = current;
    current = null;
    const id = row.chunk.chunk_id;
    const token = crypto.randomUUID();
    // Without Web Locks even this owner can have lost a lease while suspended.
    if (locks || now() - row.heartbeatAt < leaseMs) remember(row.chunk);
    try {
      const claimed = await box.claimOpen(id, token, { expectedOwnerId: ownerId, expectedEpoch: row.epoch });
      if (!claimed) {
        ready.delete(id);
        return;
      }
      await box.completeOpen(claimed, token);
      await refreshReady();
    } catch (error) {
      ready.delete(id);
      unlock();
      throw error;
    }
  }
  async function compress(json: string): Promise<ArrayBuffer | null> {
    if (typeof CompressionStream !== "function") return null;
    let worker: Worker | null = null;
    try {
      worker = (opts.worker ?? replayCompressionWorker)();
      if (worker) {
        const { promise, resolve } = Promise.withResolvers<ArrayBuffer | null>();
        const timeout = setTimeout(() => resolve(null), 5000);
        worker.onmessage = (event) => resolve(event.data instanceof ArrayBuffer ? event.data : null);
        worker.onerror = () => resolve(null);
        worker.postMessage(json);
        const bytes = await promise;
        clearTimeout(timeout);
        if (bytes) return bytes;
      }
    } catch {
      /* CSP or Worker unavailable: use the same gzip format locally. */
    } finally {
      worker?.terminate();
    }
    try {
      return await new Response(new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer();
    } catch {
      return null;
    }
  }
  function target(token: string, gzip = false): string {
    return `${opts.ingestUrl}/_turmeric/r?${new URLSearchParams({ t: token, ...(gzip ? { c: "gzip" } : {}) })}`;
  }
  type Outcome = { kind: "ok" | "retry" | "shred" | "too_large" } | { kind: "renew" | "drop"; status: number };
  async function post(
    entry: PendingReplay,
    token: string,
    body: BodyInit,
    gzip: boolean,
    keepalive = false,
  ): Promise<Outcome> {
    try {
      const url = target(token, gzip);
      const origin = opts.origin ?? (typeof location !== "undefined" ? location.origin : undefined);
      const response = await fetchFn(url, {
        method: "POST",
        body,
        keepalive,
        referrerPolicy: "no-referrer",
        credentials: origin && new URL(url, origin).origin === origin ? "same-origin" : "omit",
        headers: { "Content-Type": "text/plain" },
      });
      if (response.status === 200) return { kind: "ok" };
      if (response.status === 410) return { kind: "shred" };
      if (response.status === 401 || response.status === 403) {
        const error = await response
          .json()
          .then((value) => value?.error)
          .catch(() => null);
        if (
          (response.status === 401 && (error === "expired" || error === "not_yet_valid")) ||
          (response.status === 403 && error === "session_mismatch")
        )
          return { kind: "renew", status: response.status };
      }
      return response.status === 408 || response.status === 429 || response.status >= 500
        ? { kind: "retry" }
        : { kind: "drop", status: response.status };
    } catch {
      return { kind: "retry" };
    }
  }
  async function settle(entry: PendingReplay, outcome: Outcome): Promise<boolean> {
    const { session_id, chunk_id } = entry.chunk;
    if (outcome.kind === "shred") {
      await box.shred(session_id);
      for (const [id, e] of ready) if (e.chunk.session_id === session_id) ready.delete(id);
      if (session === session_id) {
        clearTimeout(timer);
        current = null;
        unlock();
      }
      return true;
    }
    if (outcome.kind !== "retry") {
      if (outcome.kind === "ok") await box.remove(chunk_id);
      else if (outcome.kind === "too_large") await box.discard(chunk_id, outcome.kind);
      else if ("status" in outcome) await box.discard(chunk_id, "http_" + outcome.status);
      ready.delete(chunk_id);
      return true;
    }
    await opts.outbox.save({ ...entry, attempt: entry.attempt + 1 });
    if (!retryScheduled) {
      retryScheduled = true;
      schedule(
        async () => {
          retryScheduled = false;
          await drain();
        },
        backoffDelay(entry.attempt, (opts.random ?? Math.random)()),
      );
    }
    return false;
  }
  function drain(): Promise<void> {
    if (stopped) return Promise.resolve();
    if (draining) return draining;
    // Capture and flush may seal more chunks during backoff, but only the
    // scheduled callback may make the oldest failed chunk eligible again.
    if (retryScheduled) return Promise.resolve();
    draining = (async () => {
      // Refresh after each acknowledgement so a shred cannot leave stale queued chunks.
      while (!stopped) {
        const entry = (await opts.outbox.pending())[0];
        if (!entry) break;
        const { session_id, chunk_id } = entry.chunk;
        const token = await opts.tokens.forSession(session_id);
        if (!token) {
          await settle(entry, { kind: "retry" });
          break;
        }
        const stamp = prebuild(entry.chunk);
        const send = async (value: string): Promise<Outcome> => {
          const json = stamp();
          const plainBytes = encoder.encode(json).length;
          const compressed = await compress(json);
          if (plainBytes > maxDecompressed || (compressed?.byteLength ?? plainBytes) > maxRaw)
            return { kind: "too_large" };
          return post(entry, value, compressed ?? json, compressed !== null);
        };
        let outcome = await send(token);
        if (outcome.kind === "renew") {
          opts.tokens.invalidate(session_id);
          const renewed = await opts.tokens.forSession(session_id).catch(() => null);
          if (renewed) outcome = await send(renewed);
        }
        if (!(await settle(entry, outcome))) break;
      }
    })().finally(() => {
      draining = null;
    });
    return draining;
  }
  function handoff(saved: Promise<void>) {
    for (const { chunk, stamp } of Array.from(ready.values())) {
      const id = chunk.chunk_id;
      if (handedOff.has(id)) continue;
      const token = opts.tokens.cachedFor(chunk.session_id);
      const json = stamp();
      const size = encoder.encode(json).length;
      if (!token || size > maxRaw || size > maxDecompressed) continue;
      const free = (opts.handoffBudget ?? sharedHandoffBudget).reserve(size);
      if (!free) continue;
      handedOff.add(id);
      try {
        if (
          (opts.sendBeacon ?? ((url, body) => navigator.sendBeacon(url, body)))(
            target(token),
            new Blob([json], { type: "text/plain" }),
          )
        )
          continue;
      } catch {
        /* Try keepalive if the browser blocks beacons. */
      }
      const entry = { chunk, createdAt: now(), attempt: 1 };
      void post(entry, token, json, false, true)
        .finally(free)
        .then(async (outcome) => {
          if (outcome.kind === "retry" || outcome.kind === "renew") return;
          await saved;
          await settle(entry, outcome);
        })
        .catch(() => ready.delete(id));
    }
  }
  return {
    beginSession(id) {
      return queue(async () => {
        if (stopped) return;
        await finalSave;
        await seal();
        session = id;
        opts.tokens.setSession(id);
        await recover();
        if (stopped) return;
        recovery ??= setInterval(() => {
          if (!stopped) void queue(recover).then(drain);
        }, leaseMs);
        if (ready.size) void drain();
      });
    },
    append(event) {
      return queue(async () => {
        if (stopped) return;
        await finalSave;
        if (!session) throw new Error("replay session not selected");
        const copy: ReplayEvent = JSON.parse(JSON.stringify(event));
        const timestamp = new Date(copy.timestamp).toISOString();
        const maxSingle = typeof CompressionStream === "function" ? maxDecompressedCap : limit;
        // Validate single-event size before sealing current or allocating a seq
        // so an oversize indivisible event can never burn a sequence number.
        const probe: ReplayChunk = {
          session_id: session,
          seq: 99999999,
          chunk_id: "00000000-0000-0000-0000-000000000000",
          first_ts: timestamp,
          last_ts: timestamp,
          sent_at: timestamp,
          events: [copy],
        };
        if (encoder.encode(JSON.stringify(probe)).length > maxSingle) return;
        if (current) {
          const candidate = { ...current.chunk, last_ts: timestamp, events: [...current.chunk.events, copy] };
          if (encoder.encode(JSON.stringify(candidate)).length > limit) {
            await seal();
            void drain();
          }
        }
        const previous = current;
        writing = true;
        try {
          if (!(await acquire())) return;
          const seq = previous?.chunk.seq ?? (await box.allocate(session));
          if (seq === null) {
            unlock();
            return;
          }
          const chunk: ReplayChunk = previous
            ? { ...previous.chunk, last_ts: timestamp, events: [...previous.chunk.events, copy] }
            : {
                session_id: session,
                seq,
                chunk_id: uuidv7(),
                first_ts: timestamp,
                last_ts: timestamp,
                sent_at: new Date(now()).toISOString(),
                events: [copy],
              };
          const partition = box.partition;
          const row: OpenReplayRecord = {
            chunk,
            ownerId,
            epoch: 1,
            claimedBy: null,
            heartbeatAt: now(),
            createdAt: previous?.createdAt ?? now(),
            partition,
            key: JSON.stringify([partition, chunk.chunk_id]),
            bytes: encoder.encode(JSON.stringify(chunk)).length,
          };
          if (!(await (previous ? box.updateOpen(row) : box.createOpen(row)))) {
            clearTimeout(timer);
            current = null;
            unlock();
            return;
          }
          current = row;
          if (!previous)
            timer = setTimeout(() => {
              void queue(seal).then(drain);
            }, opts.chunkIntervalMs ?? 5000);
          if (row.bytes > limit) {
            await seal();
            void drain();
          }
        } finally {
          writing = false;
        }
      });
    },
    async flush() {
      await finalSave;
      await queue(seal);
      await drain();
    },
    async stop() {
      stopped = true;
      clearInterval(recovery);
      try {
        await finalSave;
        await queue(seal);
      } finally {
        unlock();
      }
    },
    finalHandoff() {
      // Rule 1: a write in flight is not a stable handoff snapshot.
      if (stopped) return;
      if (writing || !current) return handoff(finalSave);
      const saved = seal();
      finalSave = saved.catch(() => {
        /* The open row remains recoverable. */
      });
      handoff(saved);
    },
  };
}
