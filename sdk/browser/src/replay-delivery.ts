import { MAX_AGE_MS } from "./outbox.ts";
import { uuidv7 } from "./identity.ts";
import { replayCompressionWorker } from "./replay-worker.ts";
import { sharedHandoffBudget, type HandoffBudget } from "./handoff.ts";
import { backoffDelay, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Tokens } from "./token.ts";

export type RenewalOutcome = { kind: "ok"; token: string } | { kind: "blocked" } | { kind: "retry" };

/** Classifies renewal outcome lazily without expanding the startup bundle or Tokens interface. */
export async function requestToken(tokens: Tokens, sessionId: string): Promise<RenewalOutcome> {
  const cached = tokens.cachedFor(sessionId);
  if (cached !== null) return { kind: "ok", token: cached };
  const token = await tokens.forSession(sessionId).catch(() => null);
  if (token !== null) return { kind: "ok", token };
  const readLast = Reflect.get(tokens, Symbol.for("turmeric.r"));
  const res: Response | 0 = typeof readLast === "function" ? readLast() : 0;
  if (!res) return { kind: "retry" };
  const s = res.status;
  return res.ok || res.type === "opaqueredirect" || (s >= 300 && s < 400) || s === 401 || s === 403
    ? { kind: "blocked" }
    : { kind: "retry" };
}
import type {
  OpenReplayRecord,
  PendingReplay,
  ReplayChunk,
  ReplayChunkLoss,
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
  onChunkUnsettled?: (unsettled: ReplayChunkLoss) => void;
  onBlocked?: (blocked: { reason: "queue_full" }) => void;
  onResume?: () => void;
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

const KNOWN_401_ERRORS = new Set(["malformed", "unknown_kid", "bad_signature", "origin_mismatch"]);
const KNOWN_403_ERRORS = new Set(["origin_not_allowed", "project_mismatch"]);
const MAX_BLOCK_BACKOFF_MS = 60_000;

export function createReplayDelivery(opts: ReplayDeliveryOptions): ReplayDelivery {
  const fetchFn = opts.fetch ?? fetch;
  const schedule =
    opts.schedule ??
    ((run, ms) => {
      setTimeout(() => void run(), ms);
    });
  const rand = opts.random ?? Math.random;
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
  let wakeAt: number | null = null;
  let wakeToken = 0;
  let blockedInMemory = false;
  let queueFull = false;
  let blockedNeedBytes = 0;
  const ready = new Map<string, { chunk: ReplayChunk; createdAt: number; stamp: () => string }>();
  const handedOff = new Set<string>();
  const box = opts.outbox;
  const locks = opts.locks === undefined ? (globalThis.navigator?.locks ?? null) : opts.locks;
  const ownerId = crypto.randomUUID();
  const now = opts.now ?? Date.now;
  const leaseMs = opts.leaseMs ?? 30000;
  const lockName = (owner: string) => `turmeric-replay-owner:${box.partition}:${owner}`;
  const probeLockName = `turmeric-replay-probe:${box.partition}`;
  let release: (() => void) | undefined;
  let recovery: ReturnType<typeof setInterval> | undefined;
  let writing = false;
  let stopped = false;
  let finalSave = Promise.resolve();

  function clearWake() {
    wakeAt = null;
    wakeToken++;
  }

  function scheduleWake(delayMs: number) {
    if (stopped) return;
    const clamped = Math.max(0, Math.min(MAX_BLOCK_BACKOFF_MS, Math.round(delayMs)));
    const targetAt = now() + clamped;
    if (wakeAt !== null && wakeAt <= targetAt) return;
    wakeAt = targetAt;
    const ticket = ++wakeToken;
    schedule(async () => {
      if (stopped || ticket !== wakeToken) return;
      wakeAt = null;
      await drain();
    }, clamped);
  }

  async function notifyResumeIfFree() {
    if (!queueFull) return;
    if ((await box.totalBytes(now())) + blockedNeedBytes <= box.budgetBytes) {
      queueFull = false;
      blockedNeedBytes = 0;
      try {
        opts.onResume?.();
      } catch {
        /* callbacks cannot abort delivery */
      }
    }
  }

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
  function remember(chunk: ReplayChunk, createdAt: number) {
    ready.set(chunk.chunk_id, { chunk, createdAt, stamp: prebuild(chunk) });
  }
  async function refreshReady() {
    const entries = await box.pending(now());
    ready.clear();
    for (const entry of entries) remember(entry.chunk, entry.createdAt);
    await notifyResumeIfFree();
  }
  async function recover() {
    for (const row of await box.listOpen(now())) {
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
    if (locks || now() - row.heartbeatAt < leaseMs) remember(row.chunk, row.createdAt);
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
  type Outcome =
    | { kind: "ok" | "shred" | "too_large" | "blocked" }
    | { kind: "retry"; is429?: boolean }
    | { kind: "renew" | "drop"; status: number };

  function isHtmlContentType(response: Response): boolean {
    const ct = response.headers.get("content-type")?.toLowerCase() ?? "";
    return ct.includes("text/html") || ct.includes("application/xhtml");
  }

  async function post(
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
        redirect: "manual",
        referrerPolicy: "no-referrer",
        credentials: origin && new URL(url, origin).origin === origin ? "same-origin" : "omit",
        headers: { "Content-Type": "text/plain" },
      });
      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        return { kind: "blocked" };
      }
      if (isHtmlContentType(response)) {
        return { kind: "blocked" };
      }
      if (response.status === 200) {
        // A login page with status 200 never acknowledges a chunk.
        const text = await response.text().catch(() => "");
        if (text.trimStart().startsWith("<")) return { kind: "blocked" };
        return { kind: "ok" };
      }
      if (response.status === 410) return { kind: "shred" };
      if (response.status === 401 || response.status === 403) {
        const json = await response.json().catch(() => null);
        const error = json && typeof json === "object" && "error" in json ? json.error : null;
        if (
          (response.status === 401 && (error === "expired" || error === "not_yet_valid")) ||
          (response.status === 403 && error === "session_mismatch")
        ) {
          return { kind: "renew", status: response.status };
        }
        if (
          (response.status === 401 && typeof error === "string" && KNOWN_401_ERRORS.has(error)) ||
          (response.status === 403 && typeof error === "string" && KNOWN_403_ERRORS.has(error))
        ) {
          return { kind: "drop", status: response.status };
        }
        return { kind: "blocked" };
      }
      if (response.status === 429) return { kind: "retry", is429: true };
      if (response.status === 408 || response.status >= 500) return { kind: "retry" };
      return { kind: "drop", status: response.status };
    } catch {
      return { kind: "retry" };
    }
  }

  async function enterBlocked(): Promise<number> {
    blockedInMemory = true;
    const dest = await box.getDestState();
    const delay = Math.min(MAX_BLOCK_BACKOFF_MS, backoffDelay(Math.max(1, dest.failures + 1), rand()));
    await box.recordBlocked(delay, now());
    scheduleWake(delay);
    return delay;
  }

  async function probeRenewal(probeSession: string): Promise<boolean> {
    const runProbe = async (): Promise<boolean> => {
      const t = now();
      const probeToken = crypto.randomUUID();
      const claimed = await box.claimProbe(probeToken, t, leaseMs);
      if (!claimed) {
        const dest = await box.getDestState();
        if (dest.blockedUntil > t) scheduleWake(Math.max(0, dest.probeAt - t));
        return false;
      }
      opts.tokens.invalidate(probeSession);
      const outcome = await requestToken(opts.tokens, probeSession);
      if (outcome.kind === "ok") {
        blockedInMemory = false;
        await box.finishProbe(probeToken, true, 0, now());
        clearWake();
        return true;
      }
      const nextDelay = Math.min(MAX_BLOCK_BACKOFF_MS, backoffDelay(Math.max(1, claimed.failures + 1), rand()));
      await box.finishProbe(probeToken, false, nextDelay, now());
      scheduleWake(nextDelay);
      return false;
    };
    if (!locks) return runProbe();
    let ok = false;
    await locks.request(probeLockName, { mode: "exclusive", ifAvailable: true }, async (lock) => {
      if (lock) {
        ok = await runProbe();
      } else {
        const dest = await box.getDestState();
        const t = now();
        if (dest.blockedUntil > t || dest.probeAt > t) scheduleWake(Math.max(0, dest.probeAt - t));
      }
    });
    return ok;
  }

  function drain(): Promise<void> {
    if (stopped) return Promise.resolve();
    if (draining) return draining;
    draining = (async () => {
      while (!stopped) {
        const t = now();
        const dest = await box.getDestState();
        if (dest.blockedUntil > 0) {
          blockedInMemory = true;
          if (dest.probeAt > t) {
            scheduleWake(dest.probeAt - t);
            break;
          }
          const entries = await box.pending(t);
          const probeSession = session || entries[0]?.chunk.session_id || "";
          if (!probeSession) break;
          const resumed = await probeRenewal(probeSession);
          if (!resumed) break;
          continue;
        }
        blockedInMemory = false;
        if (dest.nextEligibleAt > t) {
          scheduleWake(dest.nextEligibleAt - t);
          break;
        }
        const entries = await box.pending(t);
        if (!entries.length) {
          await notifyResumeIfFree();
          break;
        }
        let nextEntry: PendingReplay | undefined;
        let earliestWait = Infinity;
        for (const entry of entries) {
          const eligibleAt = entry.nextEligibleAt ?? 0;
          const claimUntil = entry.claim && entry.claim.expiresAt > t ? entry.claim.expiresAt : 0;
          const waitUntil = Math.max(eligibleAt, claimUntil);
          if (waitUntil <= t) {
            nextEntry = entry;
            break;
          }
          if (waitUntil < earliestWait) earliestWait = waitUntil;
        }
        if (!nextEntry) {
          if (Number.isFinite(earliestWait)) scheduleWake(earliestWait - t);
          break;
        }

        const { session_id, chunk_id } = nextEntry.chunk;
        const claimToken = crypto.randomUUID();
        const claimed = await box.claimSealed(chunk_id, claimToken, now(), leaseMs);
        if (!claimed.ok) {
          if (claimed.reason === "blocked") {
            const latestDest = await box.getDestState();
            scheduleWake(Math.max(0, Math.max(latestDest.probeAt, latestDest.nextEligibleAt) - now()));
            break;
          }
          if (claimed.reason === "gone" || claimed.reason === "acked" || claimed.reason === "shredded") {
            ready.delete(chunk_id);
          }
          continue;
        }

        const tokenOutcome = await requestToken(opts.tokens, session_id);
        if (tokenOutcome.kind === "blocked") {
          await box.releaseClaim(chunk_id, claimToken);
          await enterBlocked();
          break;
        }
        if (tokenOutcome.kind === "retry") {
          await box.releaseClaim(chunk_id, claimToken);
          const delay = backoffDelay(nextEntry.attempt, rand());
          const latestDest = await box.getDestState();
          const destDelay = backoffDelay(Math.max(1, latestDest.failures + 1), rand());
          const updated = await box.recordRetryableFailure(chunk_id, delay, false, destDelay, now());
          if (updated.nextEligibleAt > now()) {
            scheduleWake(updated.nextEligibleAt - now());
            break;
          }
          scheduleWake(delay);
          continue;
        }

        // Re-check claim and expiry after token acquisition.
        const afterToken = await box.checkClaim(chunk_id, claimToken, now(), leaseMs);
        if (!afterToken.ok) {
          if (afterToken.reason === "expired") await box.expireClaimed(chunk_id, claimToken, now());
          ready.delete(chunk_id);
          await notifyResumeIfFree();
          continue;
        }

        const prepareAndSend = async (
          tokenValue: string,
        ): Promise<{ outcome: Outcome; priorUncertain: boolean } | { skipped: true }> => {
          const stamp = prebuild(afterToken.entry.chunk);
          const json = stamp();
          const plainBytes = encoder.encode(json).length;
          const compressed = await compress(json);

          // Re-check claim and expiry after compression.
          const afterCompress = await box.checkClaim(chunk_id, claimToken, now(), leaseMs);
          if (!afterCompress.ok) {
            if (afterCompress.reason === "expired") await box.expireClaimed(chunk_id, claimToken, now());
            ready.delete(chunk_id);
            await notifyResumeIfFree();
            return { skipped: true };
          }
          if (plainBytes > maxDecompressed || (compressed?.byteLength ?? plainBytes) > maxRaw) {
            return { outcome: { kind: "too_large" }, priorUncertain: afterCompress.sendState !== "not_sent" };
          }

          // Durably mark may_have_reached_ingest BEFORE transmission.
          const marked = await box.markSending(chunk_id, claimToken, now(), leaseMs);
          if (!marked.ok) {
            if (marked.reason === "expired") {
              await box.expireClaimed(chunk_id, claimToken, now());
              ready.delete(chunk_id);
              await notifyResumeIfFree();
            } else if (marked.reason === "blocked") {
              await box.releaseClaim(chunk_id, claimToken);
              const latestDest = await box.getDestState();
              scheduleWake(Math.max(0, Math.max(latestDest.probeAt, latestDest.nextEligibleAt) - now()));
            } else {
              ready.delete(chunk_id);
            }
            return { skipped: true };
          }
          const outcome = await post(tokenValue, compressed ?? json, compressed !== null);
          return { outcome, priorUncertain: marked.priorUncertain };
        };

        let result = await prepareAndSend(tokenOutcome.token);
        if ("skipped" in result) {
          if (blockedInMemory || (await box.getDestState()).nextEligibleAt > now()) break;
          continue;
        }
        let { outcome, priorUncertain } = result;

        if (outcome.kind === "renew") {
          opts.tokens.invalidate(session_id);
          const renewed = await requestToken(opts.tokens, session_id);
          if (renewed.kind === "blocked") {
            await box.releaseClaim(chunk_id, claimToken);
            await enterBlocked();
            break;
          }
          if (renewed.kind === "retry") {
            await box.releaseClaim(chunk_id, claimToken);
            const delay = backoffDelay(nextEntry.attempt, rand());
            const latestDest = await box.getDestState();
            const destDelay = backoffDelay(Math.max(1, latestDest.failures + 1), rand());
            const updated = await box.recordRetryableFailure(chunk_id, delay, false, destDelay, now());
            if (updated.nextEligibleAt > now()) {
              scheduleWake(updated.nextEligibleAt - now());
              break;
            }
            scheduleWake(delay);
            continue;
          }
          const retryResult = await prepareAndSend(renewed.token);
          if ("skipped" in retryResult) {
            if (blockedInMemory || (await box.getDestState()).nextEligibleAt > now()) break;
            continue;
          }
          outcome = retryResult.outcome;
          // Preserve priorUncertain from before the first send if the first send
          // was an explicit ingest renewable rejection (401/403).
          priorUncertain = priorUncertain && retryResult.priorUncertain;
          if (outcome.kind === "renew") {
            outcome = { kind: "blocked" };
          }
        }

        if (outcome.kind === "shred") {
          await box.shred(session_id);
          for (const [id, e] of ready) if (e.chunk.session_id === session_id) ready.delete(id);
          if (session === session_id) {
            clearTimeout(timer);
            current = null;
            queueFull = false;
            blockedNeedBytes = 0;
            unlock();
          }
          continue;
        }
        if (outcome.kind === "ok") {
          blockedInMemory = false;
          clearWake();
          await box.acknowledge(chunk_id, claimToken);
          ready.delete(chunk_id);
          await notifyResumeIfFree();
          continue;
        }
        if (outcome.kind === "blocked") {
          await box.releaseClaim(chunk_id, claimToken);
          await enterBlocked();
          break;
        }
        if (outcome.kind === "too_large") {
          await box.discard(chunk_id, "too_large", { claimToken, priorUncertain });
          ready.delete(chunk_id);
          await notifyResumeIfFree();
          continue;
        }
        if (outcome.kind === "drop") {
          await box.discard(chunk_id, `http_${outcome.status}`, { claimToken, priorUncertain });
          ready.delete(chunk_id);
          await notifyResumeIfFree();
          continue;
        }
        // Retryable failure (network error, 408, 429, 5xx).
        const delay = backoffDelay(nextEntry.attempt, rand());
        const latestDest = await box.getDestState();
        const destDelay = backoffDelay(Math.max(1, latestDest.failures + 1), rand());
        const updated = await box.recordRetryableFailure(
          chunk_id,
          delay,
          outcome.kind === "retry" && outcome.is429 === true,
          destDelay,
          now(),
        );
        if (updated.nextEligibleAt > now()) {
          scheduleWake(updated.nextEligibleAt - now());
          break;
        }
        scheduleWake(delay);
      }
    })().finally(() => {
      draining = null;
    });
    return draining;
  }

  function handoff(saved: Promise<void>) {
    if (blockedInMemory) return;
    const t = now();
    for (const { chunk, createdAt, stamp } of Array.from(ready.values())) {
      const id = chunk.chunk_id;
      if (handedOff.has(id)) continue;
      if (t - createdAt > MAX_AGE_MS) continue;
      const token = opts.tokens.cachedFor(chunk.session_id);
      if (!token) continue;
      const json = stamp();
      const size = encoder.encode(json).length;
      if (size > maxRaw || size > maxDecompressed) continue;
      const free = (opts.handoffBudget ?? sharedHandoffBudget).reserve(size);
      if (!free) continue;
      // Synchronous mark MUST complete before transmitting. If it fails,
      // leave the chunk stored for the next recorder start without sending.
      if (!box.markSendingSync(id)) {
        free();
        continue;
      }
      handedOff.add(id);
      try {
        if (
          (opts.sendBeacon ?? ((url, body) => navigator.sendBeacon(url, body)))(
            target(token),
            new Blob([json], { type: "text/plain" }),
          )
        ) {
          continue;
        }
      } catch {
        /* Try keepalive if the browser blocks beacons. */
      }
      void post(token, json, false, true)
        .finally(free)
        .then(async (outcome) => {
          if (outcome.kind === "retry" || outcome.kind === "renew" || outcome.kind === "blocked") return;
          await saved;
          if (outcome.kind === "ok") {
            await box.acknowledge(id);
            ready.delete(id);
            await notifyResumeIfFree();
          } else if (outcome.kind === "shred") {
            await box.shred(chunk.session_id);
            for (const [rid, e] of ready) if (e.chunk.session_id === chunk.session_id) ready.delete(rid);
            await notifyResumeIfFree();
          } else if (outcome.kind === "too_large") {
            await box.discard(id, "too_large");
            ready.delete(id);
            await notifyResumeIfFree();
          } else if (outcome.kind === "drop") {
            await box.discard(id, `http_${outcome.status}`);
            ready.delete(id);
            await notifyResumeIfFree();
          }
        })
        .catch(() => {});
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
        const provisionalId = previous?.chunk.chunk_id ?? uuidv7();
        const candidateChunk: ReplayChunk = previous
          ? { ...previous.chunk, last_ts: timestamp, events: [...previous.chunk.events, copy] }
          : {
              session_id: session,
              seq: 0,
              chunk_id: provisionalId,
              first_ts: timestamp,
              last_ts: timestamp,
              sent_at: new Date(now()).toISOString(),
              events: [copy],
            };
        const candidateBytes = encoder.encode(JSON.stringify(candidateChunk)).length;
        // Admission control BEFORE allocating a sequence number.
        let admitted = await box.reserveBudget(provisionalId, candidateBytes, session, now());
        if (admitted === "full") {
          await box.pending(now());
          await box.listOpen(now());
          admitted = await box.reserveBudget(provisionalId, candidateBytes, session, now());
        }
        if (admitted === "shredded" || admitted === "acked") {
          if (admitted === "shredded") {
            clearTimeout(timer);
            current = null;
            queueFull = false;
            blockedNeedBytes = 0;
            unlock();
          }
          return;
        }
        if (admitted !== "ok") {
          if (current) {
            await seal();
          }
          if (!queueFull) {
            queueFull = true;
            blockedNeedBytes = candidateBytes;
            try {
              opts.onBlocked?.({ reason: "queue_full" });
            } catch {
              /* diagnostics cannot abort delivery */
            }
          } else if (candidateBytes > blockedNeedBytes) {
            blockedNeedBytes = candidateBytes;
          }
          void drain();
          return;
        }
        if (queueFull) {
          queueFull = false;
          blockedNeedBytes = 0;
          try {
            opts.onResume?.();
          } catch {
            /* callbacks cannot abort delivery */
          }
        }
        writing = true;
        try {
          if (!(await acquire())) {
            await box.releaseBudget(provisionalId);
            return;
          }
          const seq = previous?.chunk.seq ?? (await box.allocate(session));
          if (seq === null) {
            await box.releaseBudget(provisionalId);
            unlock();
            return;
          }
          const chunk: ReplayChunk = previous ? candidateChunk : { ...candidateChunk, seq };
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
            ...(previous?.sendState !== undefined ? { sendState: previous.sendState } : previous ? {} : { sendState: "not_sent" }),
          };
          if (!(await (previous ? box.updateOpen(row) : box.createOpen(row)))) {
            await box.releaseBudget(provisionalId);
            clearTimeout(timer);
            current = null;
            unlock();
            return;
          }
          current = row;
          if (!previous) {
            timer = setTimeout(() => {
              void queue(seal).then(drain);
            }, opts.chunkIntervalMs ?? 5000);
          }
          if (row.bytes > limit) {
            await seal();
            void drain();
          }
        } catch (error) {
          await box.releaseBudget(provisionalId);
          throw error;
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
      clearWake();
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
