import { uuidv7 } from "./identity.ts";
import type { Outbox } from "./outbox.ts";
import type { Batch } from "./wire.gen.ts";

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;
export type ScheduleRetry = (run: () => Promise<void>, ms: number) => void;

export interface TransportOptions {
  ingestUrl: string;
  token: string;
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

const BASE_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 60_000;

// Exponential backoff: 1 s doubling per failed attempt, capped at 60 s. Jitter
// scales the delay into [half, full] so a fleet of clients does not retry in step.
export function backoffDelay(attempt: number, jitter: number): number {
  const exponential = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** (attempt - 1));
  return Math.round(exponential * (0.5 + 0.5 * jitter));
}

// Delivery contract (docs/spec): a batch is written to the outbox before its
// first request, so an unload mid-send cannot lose it. `attempt` counts send
// tries and is persisted as attempt+1 after each retryable failure, before the
// retry. Requests go out even when navigator.onLine is false, because that flag
// is unreliable; the network failure is what decides.
export function createTransport(opts: TransportOptions): Transport {
  const fetchFn = opts.fetch ?? ((url, init) => fetch(url, init));
  const sendBeacon = opts.sendBeacon ?? ((url, body) => navigator.sendBeacon(url, body));
  const schedule = opts.schedule ?? ((run, ms) => void setTimeout(() => void run(), ms));
  const random = opts.random ?? Math.random;
  let retryScheduled = false;
  let keepaliveInFlightBytes = 0;

  // Checks the budget at each send, against the bytes already in flight, so
  // parts of one unload cannot together exceed the quota. A batch that does not
  // fit is halved; a single event that cannot fit is dropped, because no split
  // makes it fit and the browser would reject the whole flush.
  function sendWithinBudget(batch: Batch): void {
    const target = url(opts);
    const json = JSON.stringify({ ...batch, sent_at: new Date().toISOString() });
    const size = byteLength(json);
    if (size > KEEPALIVE_BUDGET_BYTES - keepaliveInFlightBytes) {
      if (batch.events.length > 1) {
        const mid = Math.ceil(batch.events.length / 2);
        sendWithinBudget({ ...batch, events: batch.events.slice(0, mid) });
        sendWithinBudget({ ...batch, batch_id: uuidv7(), events: batch.events.slice(mid) });
      }
      return;
    }
    keepaliveInFlightBytes += size;
    void opts.outbox
      .save(batch)
      .then(() => dispatchUnload(target, json, size));
  }

  function dispatchUnload(target: string, json: string, size: number): void {
    if (sendBeacon(target, new Blob([json], { type: "text/plain" }))) {
      keepaliveInFlightBytes -= size;
      return;
    }
    void fetchFn(target, {
      method: "POST",
      credentials: "omit",
      keepalive: true,
      headers: { "Content-Type": "text/plain" },
      body: json,
    })
      .catch(() => undefined)
      .finally(() => {
        keepaliveInFlightBytes -= size;
      });
  }

  async function attempt(batch: Batch): Promise<"accepted" | "retry" | "dropped"> {
    const body = await encode(batch, opts.gzip);
    let res: Response;
    try {
      res = await fetchFn(url(opts), {
        method: "POST",
        credentials: "omit",
        headers: { "Content-Type": "text/plain" },
        body,
      });
    } catch {
      return "retry";
    }
    if (res.status === 200) {
      return "accepted";
    }
    return isRetryable(res.status) ? "retry" : "dropped";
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
  async function settle(batch: Batch): Promise<boolean> {
    const result = await attempt(batch);
    if (result !== "retry") {
      await opts.outbox.remove(batch.batch_id);
      return true;
    }
    await opts.outbox.save({ ...batch, attempt: batch.attempt + 1 });
    scheduleRetry(batch.attempt);
    return false;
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
      sendWithinBudget(batch);
    },
  };

  function url(o: TransportOptions): string {
    const params = new URLSearchParams({ t: o.token });
    if (o.gzip) {
      params.set("c", "gzip");
    }
    return `${o.ingestUrl}/_turmeric/e?${params.toString()}`;
  }
}

function isRetryable(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}

// The page's keepalive quota is 64 KiB shared with every other request; staying
// under 80% of it leaves room for requests the SDK does not own.
export const KEEPALIVE_BUDGET_BYTES = 52_428;

function byteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

async function encode(batch: Batch, gzip: boolean): Promise<BodyInit> {
  const json = JSON.stringify({ ...batch, sent_at: new Date().toISOString() });
  if (!gzip) {
    return json;
  }
  const stream = new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}
