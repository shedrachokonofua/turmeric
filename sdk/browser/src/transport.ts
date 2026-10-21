import type { Tokens } from "./token.ts";
import { uuidv7 } from "./identity.ts";
import type { Outbox } from "./outbox.ts";
import type { Batch } from "./wire.gen.ts";

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;
export type ScheduleRetry = (run: () => Promise<void>, ms: number) => void;

export interface TransportOptions {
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
  let keepaliveInFlightBytes = 0;

  // Splits until every piece fits the keepalive budget on its own. A single
  // event over budget comes back unsplit, because no split makes it fit.
  function fitToBudget(batch: Batch): Batch[] {
    if (byteLength(serialize(batch)) <= KEEPALIVE_BUDGET_BYTES || batch.events.length <= 1) {
      return [batch];
    }
    const mid = Math.ceil(batch.events.length / 2);
    return [
      ...fitToBudget({ ...batch, events: batch.events.slice(0, mid) }),
      ...fitToBudget({ ...batch, batch_id: uuidv7(), events: batch.events.slice(mid) }),
    ];
  }

  // A beacon is released as soon as the browser queues it, so only a keepalive
  // fetch holds budget while in flight. A piece that does not fit the remaining
  // budget stays in the outbox and goes out on the next replay.
  function handOff(piece: Batch, saved: Promise<void>): void {
    const json = serialize(piece);
    const size = byteLength(json);
    if (size > KEEPALIVE_BUDGET_BYTES - keepaliveInFlightBytes) {
      return;
    }
    const token = opts.tokens ? opts.tokens.cachedFor(piece.events[0]?.session_id ?? "") : opts.token;
    if (!token) return;
    const target = url(token, false);
    // sendBeacon has no referrerPolicy option and follows the document's policy,
    // so under a lax policy the query string can reach Referer. The fetch path sets no-referrer.
    if (sendBeacon(target, new Blob([json], { type: "text/plain" }))) {
      void saved.then(() => opts.outbox.remove(piece.batch_id));
      return;
    }
    keepaliveInFlightBytes += size;
    void post(target, json, { keepalive: true })
      .finally(() => {
        keepaliveInFlightBytes -= size;
      })
      .then(async (outcome) => {
        if (outcome === "renew") opts.tokens?.invalidate(piece.events[0]?.session_id ?? "");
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
    const session = batch.events[0]?.session_id ?? "";
    const token = opts.tokens ? await opts.tokens.forSession(session) : opts.token;
    if (!token) return "retry";
    const body = await encode(batch, gzip);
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
      await opts.outbox.remove(batch.batch_id);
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
      for (const piece of fitToBudget(batch)) {
        // pagehide cannot wait for IndexedDB callbacks before queuing keepalive work.
        const saved = opts.outbox.save(piece);
        handOff(piece, saved);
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

// The page's keepalive quota is 64 KiB shared with every other request; staying
// under 80% of it leaves room for requests the SDK does not own.
export const KEEPALIVE_BUDGET_BYTES = 52_428;

function serialize(batch: Batch): string {
  return JSON.stringify({ ...batch, sent_at: new Date().toISOString() });
}

function byteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

async function encode(batch: Batch, gzip: boolean): Promise<BodyInit> {
  const json = serialize(batch);
  if (!gzip) {
    return json;
  }
  const stream = new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}
