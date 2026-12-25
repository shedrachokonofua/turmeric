import type { Tokens } from "./token.ts";
import { uuidv7 } from "./identity.ts";
import type { Outbox } from "./outbox.ts";
import type { Batch, ErrorRecord, Event, NetworkRecord, VitalRecord } from "./wire.gen.ts";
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
  // without re-stringifying on each recursive split, and returns prebuilt JSON
  // ready for handOff. Unsplit batches keep their original batch_id; once a
  // batch is split into multiple pieces, every piece gets a fresh batch_id so
  // no split subset can collide with the original batch's server fingerprint.
  function fitToBudget(batch: Batch): PreparedPiece[] {
    const entries: Slotted[] = [
      ...batch.events.map((record) => ({ channel: "events" as const, record })),
      ...(batch.network ?? []).map((record) => ({ channel: "network" as const, record })),
      ...(batch.errors ?? []).map((record) => ({ channel: "errors" as const, record })),
      ...(batch.vitals ?? []).map((record) => ({ channel: "vitals" as const, record })),
    ];
    if (entries.length <= 1) {
      const json = serialize(batch);
      return [{ batch, json, bytes: byteLength(json) }];
    }
    const sentAt = new Date().toISOString();
    const {
      batch_id: _batchId,
      sent_at: _sentAt,
      events: _events,
      network: _network,
      errors: _errors,
      vitals: _vitals,
      ...rest
    } = batch;
    const restJson = JSON.stringify(rest).slice(1, -1);
    const buildHeader = (batchId: string) =>
      `{"batch_id":${JSON.stringify(batchId)},"sent_at":${JSON.stringify(sentAt)}${restJson ? `,${restJson}` : ""}`;
    const headerBytes = (batchId: string) => byteLength(`${buildHeader(batchId)},"events":[]}`);
    const serialized = entries.map((entry) => {
      const json = JSON.stringify(entry.record);
      return { ...entry, json, bytes: byteLength(json) };
    });
    const measure = (start: number, end: number, baseBytes: number): number => {
      let total = baseBytes;
      let hasEvents = false;
      let hasNetwork = false;
      let hasErrors = false;
      let hasVitals = false;
      for (let i = start; i < end; i++) {
        const entry = serialized[i]!;
        total += entry.bytes + 1;
        if (entry.channel === "events") hasEvents = true;
        else if (entry.channel === "network") hasNetwork = true;
        else if (entry.channel === "errors") hasErrors = true;
        else hasVitals = true;
      }
      if (hasEvents) total -= 1;
      if (hasNetwork) total += 12;
      if (hasErrors) total += 11;
      if (hasVitals) total += 11;
      return total;
    };
    const buildPiece = (start: number, end: number, batchId: string, bytes: number, keepBase: boolean): PreparedPiece => {
      const evJson: string[] = [];
      const netJson: string[] = [];
      const errJson: string[] = [];
      const vitJson: string[] = [];
      const slice: Slotted[] = [];
      for (let i = start; i < end; i++) {
        const entry = serialized[i]!;
        slice.push(entry);
        if (entry.channel === "events") evJson.push(entry.json);
        else if (entry.channel === "network") netJson.push(entry.json);
        else if (entry.channel === "errors") errJson.push(entry.json);
        else vitJson.push(entry.json);
      }
      let json = `${buildHeader(batchId)},"events":[${evJson.join(",")}]`;
      if (netJson.length > 0) json += `,"network":[${netJson.join(",")}]`;
      if (errJson.length > 0) json += `,"errors":[${errJson.join(",")}]`;
      if (vitJson.length > 0) json += `,"vitals":[${vitJson.join(",")}]`;
      json += "}";
      const piece = keepBase ? { ...batch, sent_at: sentAt } : { ...assemble(batch, slice, batchId), sent_at: sentAt };
      return { batch: piece, json, bytes };
    };
    const fullSize = measure(0, serialized.length, headerBytes(batch.batch_id));
    if (fullSize <= KEEPALIVE_BUDGET_BYTES) {
      return [buildPiece(0, serialized.length, batch.batch_id, fullSize, true)];
    }
    const splitBaseBytes = headerBytes(uuidv7());
    const pieces: PreparedPiece[] = [];
    const split = (start: number, end: number): void => {
      const size = measure(start, end, splitBaseBytes);
      if (end - start <= 1 || size <= KEEPALIVE_BUDGET_BYTES) {
        pieces.push(buildPiece(start, end, uuidv7(), size, false));
        return;
      }
      const mid = start + Math.ceil((end - start) / 2);
      split(start, mid);
      split(mid, end);
    };
    split(0, serialized.length);
    return pieces;
  }

  // A beacon is released as soon as the browser queues it, so only a keepalive
  // fetch holds budget while in flight. A piece that does not fit the remaining
  // budget stays in the outbox and goes out on the next replay.
  function handOff(prepared: PreparedPiece, saved: Promise<void>): void {
    const { batch: piece, json, bytes: size } = prepared;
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
        const saved = opts.outbox.save(prepared.batch);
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
  return new TextEncoder().encode(text).length;
}

async function encode(batch: Batch, gzip: boolean): Promise<BodyInit> {
  const json = serialize(batch);
  if (!gzip || typeof CompressionStream !== "function") {
    return json;
  }
  const stream = new Blob([json]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}

type PreparedPiece = { batch: Batch; json: string; bytes: number };

// One record of any channel, tagged so a split piece can rebuild its channel
// arrays without guessing a record's type from its fields.
type Slotted =
  | { channel: "events"; record: Event }
  | { channel: "network"; record: NetworkRecord }
  | { channel: "errors"; record: ErrorRecord }
  | { channel: "vitals"; record: VitalRecord };

// Rebuilds a batch from a slice of the flattened records, keeping the base's
// sdk info and attempt count and stamping the piece's own batch id. Absent
// channels stay absent; `events` is required by the wire schema and is empty
// when the piece holds only diagnostics, which ingest reads as an empty
// channel.
function assemble(base: Batch, records: Slotted[], batchId: string): Batch {
  const events: Event[] = [];
  const network: NetworkRecord[] = [];
  const errors: ErrorRecord[] = [];
  const vitals: VitalRecord[] = [];
  for (const { channel, record } of records) {
    if (channel === "events") {
      events.push(record);
    } else if (channel === "network") {
      network.push(record);
    } else if (channel === "errors") {
      errors.push(record);
    } else {
      vitals.push(record);
    }
  }
  const piece: Batch = { ...base, batch_id: batchId, events };
  delete piece.network;
  delete piece.errors;
  delete piece.vitals;
  if (network.length > 0) piece.network = network;
  if (errors.length > 0) piece.errors = errors;
  if (vitals.length > 0) piece.vitals = vitals;
  return piece;
}
