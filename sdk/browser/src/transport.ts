import type { Outbox } from "./outbox.ts";
import type { Batch } from "./wire.gen.ts";

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;
export type ScheduleRetry = (run: () => Promise<void>, ms: number) => void;

export interface TransportOptions {
  ingestUrl: string;
  token: string;
  outbox: Outbox;
  fetch?: FetchLike;
  schedule?: ScheduleRetry;
  random?: () => number;
  gzip: boolean;
}

export interface Transport {
  send(batch: Batch): Promise<void>;
  replay(): Promise<void>;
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
  const schedule = opts.schedule ?? ((run, ms) => void setTimeout(() => void run(), ms));
  const random = opts.random ?? Math.random;
  let retryScheduled = false;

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

async function encode(batch: Batch, gzip: boolean): Promise<BodyInit> {
  const json = JSON.stringify({ ...batch, sent_at: new Date().toISOString() });
  if (!gzip) {
    return json;
  }
  const stream = new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}
