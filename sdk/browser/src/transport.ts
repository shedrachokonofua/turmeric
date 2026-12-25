import type { Tokens } from "./token.ts";
import { uuidv7 } from "./identity.ts";
import type { Outbox } from "./outbox.ts";
import type { Batch } from "./wire.gen.ts";
import { KEEPALIVE_BUDGET_BYTES, sharedHandoffBudget, type HandoffBudget } from "./handoff.ts";
export { KEEPALIVE_BUDGET_BYTES } from "./handoff.ts";

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;
export type ScheduleRetry = (run: () => Promise<void>, ms: number) => void;

export interface TransportOptions {
  handoffBudget?: HandoffBudget;
  ingestUrl: string;
  token?: string;
  tokens?: Tokens;
  renewUrl?: string;
  origin?: string;
  outbox: Outbox;
  fetch?: FetchLike;
  sendBeacon?: (url: string, body: Blob) => boolean;
  schedule?: ScheduleRetry;
  random?: () => number;
  gzip: boolean;
}

export interface Transport {
  send(batch: Batch): Promise<void>;
  replay(): Promise<void>;
  unload(batch: Batch): void;
}

type Outcome = "accepted" | "retry" | "dropped";
type PostOutcome = Outcome | "renew";

const BASE_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 60_000;
const CHANNELS = ["events", "network", "errors", "vitals"] as const;
const enc = new TextEncoder();

// Exponential backoff: 1 s doubling per failed attempt, capped at 60 s. Jitter
// scales the delay into [half, full] so a fleet of clients does not retry in step.
export function backoffDelay(attempt: number, jitter: number): number {
  const exponential = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** (attempt - 1));
  return Math.round(exponential * (0.5 + 0.5 * jitter));
}

// Normal delivery writes to the outbox before its first request, so an unload
// mid-send cannot lose it. Unload queues browser work synchronously. `attempt` counts send
// tries and is persisted as attempt+1 after each retryable failure, before the
// retry. Requests go out even when navigator.onLine is false, because that flag
// is unreliable; the network failure is what decides.
export function createTransport(opts: TransportOptions): Transport {
  const fetchFn = opts.fetch ?? ((url, init) => fetch(url, init));
  const sendBeacon = opts.sendBeacon ?? ((url, body) => navigator.sendBeacon(url, body));
  const schedule = opts.schedule ?? ((run, ms) => void setTimeout(() => void run(), ms));
  const random = opts.random ?? Math.random;
  // One decision for both the body and the c=gzip marker: without CompressionStream
  // the body goes out plain and the marker is dropped with it.
  const gzip = opts.gzip && typeof CompressionStream === "function";
  let retryScheduled = false;
  const droppedIds = new Set<string>();

  // A batch's session is whichever channel holds its records: an
  // events-only batch answers from events, a diagnostics-only batch from its
  // diagnostic arrays. Delivery guarantees every record in a batch shares one
  // session, so the first record found decides.
  function batchSession(batch: Batch): string {
    return batch?.events?.[0]?.session_id
      ?? batch?.network?.[0]?.session_id
      ?? batch?.errors?.[0]?.session_id
      ?? batch?.vitals?.[0]?.session_id
      ?? "";
  }

  // Serializes each record once, tracks exact UTF-8 byte lengths across slices
  // without re-stringifying on recursive splits, and hands prebuilt JSON to
  // handOff. Unsplit batches keep their batch_id; split pieces all get fresh
  // uuidv7() ids so no subset collides with the original batch fingerprint.
  function fitToBudget(batch: Batch): [Batch, string, number][] {
    const sentAt = new Date().toISOString();
    const sdkJson = JSON.stringify(batch.sdk);
    const items: { c: typeof CHANNELS[number]; r: unknown; j: string; n: number }[] = [];
    for (const c of CHANNELS) {
      for (const r of batch[c] ?? []) {
        const j = JSON.stringify(r);
        items.push({ c, r, j, n: byteLength(j) + 1 });
      }
    }
    const head = (id: string) =>
      `{"batch_id":${JSON.stringify(id)},"sent_at":${JSON.stringify(sentAt)},"attempt":${batch.attempt},"sdk":${sdkJson}`;
    const est = (slice: typeof items, base: number) => {
      let n = base, mask = 0;
      for (const x of slice) { n += x.n; mask |= 1 << CHANNELS.indexOf(x.c); }
      return n - (mask & 1) + (mask & 2 ? 12 : 0) + (mask & 4 ? 11 : 0) + (mask & 8 ? 11 : 0);
    };
    const pack = (slice: typeof items, id: string, bytes: number): [Batch, string, number] => {
      const piece: Record<string, unknown> = { batch_id: id, sent_at: sentAt, attempt: batch.attempt, sdk: batch.sdk, events: [] };
      const parts: Record<typeof CHANNELS[number], string[]> = { events: [], network: [], errors: [], vitals: [] };
      for (const { c, r, j } of slice) {
        ((piece[c] ??= []) as unknown[]).push(r);
        parts[c].push(j);
      }
      let json = `${head(id)},"events":[${parts.events.join(",")}]`;
      for (let i = 1; i < CHANNELS.length; i++) {
        const c = CHANNELS[i]!;
        if (parts[c].length) json += `,"${c}":[${parts[c].join(",")}]`;
      }
      return [piece as unknown as Batch, json + "}", bytes];
    };
    const base = est(items, byteLength(`${head(batch.batch_id)},"events":[]}`));
    if (items.length <= 1 || base <= KEEPALIVE_BUDGET_BYTES) {
      return [pack(items, batch.batch_id, base)];
    }
    const splitBase = byteLength(`${head(uuidv7())},"events":[]}`);
    const out: [Batch, string, number][] = [];
    const split = (s: typeof items) => {
      const size = est(s, splitBase);
      if (s.length <= 1 || size <= KEEPALIVE_BUDGET_BYTES) {
        out.push(pack(s, uuidv7(), size));
        return;
      }
      const m = Math.ceil(s.length / 2);
      split(s.slice(0, m));
      split(s.slice(m));
    };
    split(items);
    return out;
  }

  // A beacon is released as soon as the browser queues it, so only a keepalive
  // fetch holds budget while in flight. A piece that does not fit the remaining
  // budget stays in the outbox and goes out on the next replay.
  function handOff(prepared: [Batch, string, number], saved: Promise<void>): void {
    const [piece, json, size] = prepared;
    const release = (opts.handoffBudget ?? sharedHandoffBudget).reserve(size);
    if (!release) return;
    const token = opts.tokens ? opts.tokens.cachedFor(batchSession(piece)) : opts.token;
    if (!token) { release(); return; }
    const target = url(token, false);
    // sendBeacon has no referrerPolicy option and follows the document's policy,
    // so under a lax policy the query string can reach Referer. The fetch path sets no-referrer.
    if (sendBeacon(target, new Blob([json], { type: "text/plain" }))) {
      // Queued is not an ingest acknowledgement; replay retains the durable copy.
      return;
    }
    void post(target, json, { keepalive: true })
      .finally(() => {
        release();
      })
      .then(async (outcome) => {
        if (outcome === "renew") opts.tokens?.invalidate(batchSession(piece));
        await saved;
        return settleOutcome(piece, outcome === "renew" ? "retry" : outcome);
      });
  }

  async function post(target: string, body: BodyInit, init: RequestInit = {}): Promise<PostOutcome> {
    try {
      const res = await fetchFn(target, {
        method: "POST",
        credentials: credentials(target),
        referrerPolicy: "no-referrer",
        headers: { "Content-Type": "text/plain" },
        body,
        ...init,
      });
      if (opts.renewUrl && (res.status === 401 || res.status === 403)) {
        const error = await res.json().then((body) => body?.error).catch(() => null);
        if ((res.status === 403 && error === "session_mismatch") ||
            (res.status === 401 && (error === "expired" || error === "not_yet_valid"))) {
          return "renew";
        }
      }
      return outcomeOf(res.status);
    } catch {
      return "retry";
    }
  }

  async function attempt(batch: Batch): Promise<Outcome> {
    const session = batchSession(batch);
    const token = opts.tokens ? await opts.tokens.forSession(session) : opts.token;
    if (!token) return "retry";
    let body: BodyInit;
    try {
      body = await encode(batch, gzip);
    } catch {
      return "dropped";
    }
    const outcome = await post(url(token, gzip), body);
    if (outcome !== "renew") return outcome;
    if (!opts.tokens) return "dropped";
    opts.tokens.invalidate(session);
    const renewed = await opts.tokens.forSession(session);
    if (!renewed) return "retry";
    const retried = await post(url(renewed, gzip), body);
    return retried === "renew" ? "dropped" : retried;
  }

  function scheduleRetry(attemptNumber: number): void {
    if (retryScheduled) {
      return;
    }
    retryScheduled = true;
    schedule(async () => {
      retryScheduled = false;
      await replayPending();
    }, backoffDelay(attemptNumber, random()));
  }

  // Returns true when the batch is settled (accepted or dropped) and false when
  // it must wait for a retry, which stops the replay so later batches cannot overtake it.
  async function settleOutcome(batch: Batch, outcome: Outcome): Promise<boolean> {
    if (outcome !== "retry") {
      if (outcome === "dropped") droppedIds.add(batch.batch_id);
      try {
        await opts.outbox.remove(batch.batch_id);
        droppedIds.delete(batch.batch_id);
      } catch {
        // Keep terminal batches quarantined in memory so a failed delete cannot
        // HOL-block subsequent batches in replayPending().
      }
      return true;
    }
    await opts.outbox.save({ ...batch, attempt: batch.attempt + 1 });
    scheduleRetry(batch.attempt);
    return false;
  }

  async function settle(batch: Batch): Promise<boolean> {
    return settleOutcome(batch, await attempt(batch));
  }

  async function replayPending(): Promise<void> {
    for (const batch of await opts.outbox.pending()) {
      if (droppedIds.has(batch.batch_id)) {
        continue;
      }
      if (!(await settle(batch))) {
        return;
      }
    }
  }

  return {
    async send(batch) {
      await opts.outbox.save(batch);
      await settle(batch);
    },
    replay: replayPending,
    unload(batch) {
      for (const prepared of fitToBudget(batch)) {
        // pagehide cannot wait for IndexedDB callbacks before queuing keepalive work.
        const saved = opts.outbox.save(prepared[0]);
        handOff(prepared, saved);
      }
    },
  };

  function credentials(target: string): RequestCredentials {
    const origin = opts.origin ?? (typeof location !== "undefined" ? location.origin : undefined);
    if (!origin) return "omit";
    return new URL(target, origin).origin === new URL(origin).origin ? "same-origin" : "omit";
  }

  // The gzip marker tells ingest the body is compressed, so it must match the
  // body sent: unload bodies are always plain JSON and never carry it.
  function url(token: string, gzipped: boolean): string {
    const params = new URLSearchParams({ t: token });
    if (gzipped) {
      params.set("c", "gzip");
    }
    return `${opts.ingestUrl}/_turmeric/e?${params.toString()}`;
  }
}

function outcomeOf(status: number): Outcome {
  if (status === 200) {
    return "accepted";
  }
  return isRetryable(status) ? "retry" : "dropped";
}

function isRetryable(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}


function serialize(batch: Batch): string {
  return JSON.stringify({ ...batch, sent_at: new Date().toISOString() });
}

function byteLength(text: string): number {
  return enc.encode(text).length;
}

async function encode(batch: Batch, gzip: boolean): Promise<BodyInit> {
  const json = serialize(batch);
  if (!gzip || typeof CompressionStream !== "function") {
    return json;
  }
  const stream = new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}
