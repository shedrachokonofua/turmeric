import { uuidv7 } from "./identity.ts";
import { replayCompressionWorker } from "./load.ts";
import { sharedHandoffBudget, type HandoffBudget } from "./handoff.ts";
import { backoffDelay, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Tokens } from "./token.ts";
import type { PendingReplay, ReplayChunk, ReplayEvent, ReplayOutbox } from "./replay-outbox.ts";

export interface ReplayDelivery {
  beginSession(session: string): Promise<void>;
  append(event: ReplayEvent): Promise<void>;
  flush(): Promise<void>;
  finalHandoff(): void;
}
export interface ReplayDeliveryOptions {
  outbox: ReplayOutbox;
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
  const schedule = opts.schedule ?? ((run, ms) => { setTimeout(() => void run(), ms); });
  const maxRaw = opts.maxRawBytes ?? 512 * 1024;
  const maxDecompressed = opts.maxDecompressedBytes ?? 8 * 1024 * 1024;
  // Multi-event chunks roll over under the plain-JSON wire cap so small chunks
  // fit even without gzip. An indivisible event (e.g. a DOM FullSnapshot) may
  // exceed maxRaw uncompressed when CompressionStream can gzip it under maxRaw.
  const limit = Math.min(maxRaw > 1024 ? maxRaw - 1024 : maxRaw, maxDecompressed);
  const maxDecompressedCap = maxDecompressed > 1024 ? maxDecompressed - 1024 : maxDecompressed;
  const encoder = new TextEncoder();
  let session = "";
  let current: PendingReplay | null = null;
  let timer: number | NodeJS.Timeout | undefined;
  let serial = Promise.resolve();
  let draining: Promise<void> | null = null;
  let retryScheduled = false;
  const ready = new Map<string, PendingReplay>();

  function queue(run: () => Promise<void>): Promise<void> {
    const next = serial.then(run);
    serial = next.catch(() => {});
    return next;
  }
  async function seal(): Promise<void> {
    clearTimeout(timer);
    if (!current) return;
    const entry = current;
    current = null;
    ready.set(entry.chunk.chunk_id, entry);
    await opts.outbox.save(entry);
    const ids = new Set((await opts.outbox.pending()).map(pending => pending.chunk.chunk_id));
    for (const id of ready.keys()) if (!ids.has(id)) ready.delete(id);
  }
  async function compress(json: string): Promise<ArrayBuffer | null> {
    if (typeof CompressionStream !== "function") return null;
    let worker: Worker | null = null;
    try {
      worker = (opts.worker ?? replayCompressionWorker)();
      if (worker) {
        const { promise, resolve } = Promise.withResolvers<ArrayBuffer | null>();
        const timeout = setTimeout(() => resolve(null), 5000);
        worker.onmessage = event => resolve(event.data instanceof ArrayBuffer ? event.data : null);
        worker.onerror = () => resolve(null);
        worker.postMessage(json);
        const bytes = await promise;
        clearTimeout(timeout);
        if (bytes) return bytes;
      }
    } catch { /* CSP or Worker unavailable: use the same gzip format locally. */ }
    finally { worker?.terminate(); }
    try {
      return await new Response(new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer();
    } catch { return null; }
  }
  function target(token: string, gzip = false): string {
    return `${opts.ingestUrl}/_turmeric/r?${new URLSearchParams({ t: token, ...(gzip ? { c: "gzip" } : {}) })}`;
  }
  async function post(entry: PendingReplay, token: string, body: BodyInit, gzip: boolean, keepalive = false): Promise<"ok" | "retry" | "renew" | "drop" | "shred"> {
    try {
      const url = target(token, gzip);
      const origin = opts.origin ?? (typeof location !== "undefined" ? location.origin : undefined);
      const response = await fetchFn(url, { method: "POST", body, keepalive, referrerPolicy: "no-referrer",
        credentials: origin && new URL(url, origin).origin === origin ? "same-origin" : "omit",
        headers: { "Content-Type": "text/plain" } });
      if (response.status === 200) return "ok";
      if (response.status === 410) return "shred";
      if (response.status === 401 || response.status === 403) {
        const error = await response.json().then(value => value?.error).catch(() => null);
        if ((response.status === 401 && (error === "expired" || error === "not_yet_valid")) ||
          (response.status === 403 && error === "session_mismatch")) return "renew";
      }
      return response.status === 408 || response.status === 429 || response.status >= 500 ? "retry" : "drop";
    } catch { return "retry"; }
  }
  async function settle(entry: PendingReplay, outcome: string): Promise<boolean> {
    if (outcome === "shred") {
      await opts.outbox.shred(entry.chunk.session_id);
      for (const [id, e] of ready) if (e.chunk.session_id === entry.chunk.session_id) ready.delete(id);
      if (current?.chunk.session_id === entry.chunk.session_id) current = null;
      return true;
    }
    if (outcome === "ok" || outcome === "drop") {
      await opts.outbox.remove(entry.chunk.chunk_id);
      ready.delete(entry.chunk.chunk_id);
      return true;
    }
    await opts.outbox.save({ ...entry, attempt: entry.attempt + 1 });
    if (!retryScheduled) {
      retryScheduled = true;
      schedule(async () => { retryScheduled = false; await drain(); }, backoffDelay(entry.attempt, (opts.random ?? Math.random)()));
    }
    return false;
  }
  function drain(): Promise<void> {
    if (draining) return draining;
    // Capture and flush may seal more chunks during backoff, but only the
    // scheduled callback may make the oldest failed chunk eligible again.
    if (retryScheduled) return Promise.resolve();
    draining = (async () => {
      // Refresh after each acknowledgement so a shred cannot leave stale queued chunks.
      for (;;) {
        const entry = (await opts.outbox.pending())[0];
        if (!entry) break;
        const token = await opts.tokens.forSession(entry.chunk.session_id);
        if (!token) { await settle(entry, "retry"); break; }
        const json = JSON.stringify({ ...entry.chunk, sent_at: new Date().toISOString() });
        const compressed = await compress(json);
        const gzip = compressed !== null && compressed.byteLength <= maxRaw;
        const body = compressed !== null && gzip ? compressed : json;
        let outcome = await post(entry, token, body, gzip);
        if (outcome === "renew") {
          opts.tokens.invalidate(entry.chunk.session_id);
          const renewed = await opts.tokens.forSession(entry.chunk.session_id);
          outcome = renewed ? await post(entry, renewed, body, gzip) : "retry";
          if (outcome === "renew") outcome = "drop";
        }
        if (!await settle(entry, outcome)) break;
      }
    })().finally(() => { draining = null; });
    return draining;
  }
  return {
    beginSession(id) {
      return queue(async () => {
        await seal(); session = id; opts.tokens.setSession(id);
        for (const entry of await opts.outbox.pending()) ready.set(entry.chunk.chunk_id, entry);
      });
    },
    append(event) {
      return queue(async () => {
        if (!session) throw new Error("replay session not selected");
        const copy: ReplayEvent = JSON.parse(JSON.stringify(event));
        const timestamp = new Date(copy.timestamp).toISOString();
        const maxSingle = typeof CompressionStream === "function" ? maxDecompressedCap : limit;
        // Validate single-event size before sealing current or allocating a seq
        // so an oversize indivisible event can never burn a sequence number.
        const probe: ReplayChunk = { session_id: session, seq: 99999999,
          chunk_id: "00000000-0000-0000-0000-000000000000", first_ts: timestamp,
          last_ts: timestamp, sent_at: timestamp, events: [copy] };
        if (encoder.encode(JSON.stringify(probe)).length > maxSingle) return;
        if (current) {
          const candidate = { ...current.chunk, last_ts: timestamp, events: [...current.chunk.events, copy] };
          if (encoder.encode(JSON.stringify(candidate)).length > limit) {
            await seal();
            void drain();
          }
        }
        if (!current) {
          const seq = await opts.outbox.allocate(session);
          if (seq === null) return;
          const chunk: ReplayChunk = { session_id: session, seq, chunk_id: uuidv7(), first_ts: timestamp,
            last_ts: timestamp, sent_at: new Date().toISOString(), events: [] };
          current = { chunk, attempt: 1, createdAt: Date.now() };
          timer = setTimeout(() => { void queue(seal).then(drain); }, opts.chunkIntervalMs ?? 5000);
        }
        const candidate = { ...current.chunk, last_ts: timestamp, events: [...current.chunk.events, copy] };
        const bytes = encoder.encode(JSON.stringify(candidate)).length;
        if (bytes > maxSingle) {
          if (current.chunk.events.length === 0) { current = null; clearTimeout(timer); }
          return;
        }
        current.chunk = candidate;
        if (bytes > limit) {
          await seal();
          void drain();
        }
      });
    },
    async flush() { await queue(seal); await drain(); },
    finalHandoff() {
      clearTimeout(timer);
      const saved = seal();
      // seal clears current synchronously, but storage completion is asynchronous.
      // Snapshot the sealed chunk immediately so pagehide never waits on IndexedDB.
      for (const entry of ready.values()) {
        const token = opts.tokens.cachedFor(entry.chunk.session_id);
        if (!token) continue;
        const json = JSON.stringify({ ...entry.chunk, sent_at: new Date().toISOString() });
        const release = (opts.handoffBudget ?? sharedHandoffBudget).reserve(new TextEncoder().encode(json).length);
        if (!release) continue;
        let queued = false;
        try { queued = (opts.sendBeacon ?? ((url, body) => navigator.sendBeacon(url, body)))(target(token), new Blob([json], { type: "text/plain" })); }
        catch { /* Keepalive can still be available when beacon is blocked. */ }
        if (!queued) void post(entry, token, json, false, true).then(async outcome => {
          release();
          if (outcome === "renew") opts.tokens.invalidate(entry.chunk.session_id);
          await saved;
          await settle(entry, outcome);
        });
      }
    },
  };
}
