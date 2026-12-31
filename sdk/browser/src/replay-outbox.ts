import { MAX_AGE_MS } from "./outbox.ts";

export interface ReplayEvent {
  timestamp: number;
  type: number;
  data: unknown;
}
export interface ReplayChunk {
  session_id: string;
  seq: number;
  chunk_id: string;
  first_ts: string;
  last_ts: string;
  sent_at: string;
  events: ReplayEvent[];
}
export type ReplaySendState = "not_sent" | "may_have_reached_ingest" | "unknown";
export interface UploadClaim {
  token: string;
  expiresAt: number;
}
export interface PendingReplay {
  chunk: ReplayChunk;
  attempt: number;
  createdAt: number;
  nextEligibleAt?: number;
  sendState?: ReplaySendState;
  claim?: UploadClaim | null;
}
export const REPLAY_BUDGET_BYTES = 16 * 1024 * 1024;
const MAX_MARKS = 256;
const MAX_MARK_BYTES = 16_384;

interface State {
  key: string;
  partition: string;
  next: number;
  shredded: boolean;
}
interface AckRecord {
  key: string;
  kind: "ack";
  partition: string;
  chunk_id: string;
  createdAt: number;
  ackedAt: number;
}
export interface DestState {
  key: string;
  kind: "dest";
  partition: string;
  nextEligibleAt: number;
  failures: number;
  blockedUntil: number;
  probeAt: number;
  probeToken: string | null;
  probeExpiresAt: number;
  lastFailedChunkId: string | null;
}
interface BudgetRecord {
  key: string;
  kind: "budget";
  partition: string;
  version: number;
  reserved: Record<string, { bytes: number; expiresAt: number }>;
}
interface Entry extends PendingReplay {
  key: string;
  partition: string;
  bytes: number;
}
export type ReplayChunkLoss = { session_id: string; seq: number; reason: string };
export interface OpenReplayRecord extends Omit<Entry, "attempt" | "nextEligibleAt" | "claim"> {
  ownerId: string;
  epoch: number;
  claimedBy: string | null;
  heartbeatAt: number;
}
export interface SyncMarkStore {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}
interface Claim {
  expectedOwnerId?: string;
  expectedEpoch?: number;
  now?: number;
  leaseMs?: number;
  // Only recovery inside the departed owner's exclusive lock may replace a claim.
  lockedOwner?: string;
}
export type ReserveBudgetResult = "ok" | "full" | "shredded" | "acked";
export type ClaimSealedResult =
  | { ok: true; entry: PendingReplay; sendState: ReplaySendState }
  | { ok: false; reason: "gone" | "expired" | "claim_lost" | "shredded" | "acked" | "blocked" };
export type MarkSendingResult =
  | { ok: true; entry: PendingReplay; priorUncertain: boolean }
  | { ok: false; reason: "gone" | "expired" | "claim_lost" | "shredded" | "acked" | "blocked" };
export interface ReplayOutboxOptions {
  now?: () => number;
  leaseMs?: number;
  onChunkLost?: (loss: ReplayChunkLoss) => void;
  onChunkUnsettled?: (unsettled: ReplayChunkLoss) => void;
  markStore?: SyncMarkStore | null;
  maxMarks?: number;
  maxMarkBytes?: number;
}
export interface ReplayOutbox {
  partition: string;
  budgetBytes: number;
  allocate(session: string): Promise<number | null>;
  save(entry: PendingReplay): Promise<void>;
  pending(now?: number): Promise<PendingReplay[]>;
  remove(id: string): Promise<void>;
  acknowledge(id: string, claimToken?: string): Promise<void>;
  discard(id: string, reason: string, opts?: { claimToken?: string; priorUncertain?: boolean }): Promise<boolean>;
  shred(session: string): Promise<void>;
  createOpen(row: OpenReplayRecord): Promise<boolean>;
  updateOpen(row: OpenReplayRecord): Promise<boolean>;
  listOpen(now?: number): Promise<OpenReplayRecord[]>;
  claimOpen(id: string, token: string, opts?: Claim): Promise<OpenReplayRecord | null>;
  completeOpen(row: OpenReplayRecord, token: string): Promise<void>;
  reserveBudget(chunkId: string, bytes: number, sessionId?: string, now?: number): Promise<ReserveBudgetResult>;
  releaseBudget(chunkId: string): Promise<void>;
  totalBytes(now?: number): Promise<number>;
  markSendingSync(chunkId: string): boolean;
  effectiveSendState(row: { chunk: ReplayChunk; sendState?: ReplaySendState }): ReplaySendState;
  claimSealed(chunkId: string, token: string, now?: number, leaseMs?: number): Promise<ClaimSealedResult>;
  checkClaim(chunkId: string, token: string, now?: number, leaseMs?: number): Promise<ClaimSealedResult>;
  releaseClaim(chunkId: string, token: string): Promise<void>;
  markSending(chunkId: string, token: string, now?: number, leaseMs?: number): Promise<MarkSendingResult>;
  expireClaimed(chunkId: string, token: string, now?: number): Promise<boolean>;
  getDestState(): Promise<DestState>;
  recordRetryableFailure(chunkId: string, delayMs: number, is429: boolean, destDelayMs: number, now?: number): Promise<DestState>;
  recordBlocked(delayMs: number, now?: number): Promise<DestState>;
  claimProbe(token: string, now?: number, leaseMs?: number): Promise<DestState | null>;
  finishProbe(token: string, ok: boolean, nextDelayMs?: number, now?: number): Promise<DestState>;
  clearDestPause(): Promise<void>;
}

type Row = Entry | OpenReplayRecord;
type SessionValue = State | AckRecord | DestState | BudgetRecord;

function oldest(a: Row, b: Row) {
  return a.createdAt - b.createdAt || a.chunk.seq - b.chunk.seq || a.chunk.chunk_id.localeCompare(b.chunk.chunk_id);
}
function stores(factory: IDBFactory, name: string, meta: string) {
  return new Promise<IDBDatabase>((resolve, reject) => {
    const req = factory.open(name, 1);
    req.onupgradeneeded = () => {
      req.result.createObjectStore("chunks", { keyPath: "key" });
      req.result.createObjectStore(meta, { keyPath: "key" });
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

// All dependent requests run in IDB success handlers. Request success alone
// is not a commit: even the last write can still abort for lack of space.
function transaction<T>(db: IDBDatabase, run: (chunks: IDBObjectStore, meta: IDBObjectStore, done: (v: T) => void) => void) {
  return new Promise<T>((resolve, reject) => {
    const tx = db.transaction(db.objectStoreNames, "readwrite");
    let value: T;
    tx.oncomplete = () => resolve(value);
    tx.onabort = () => reject(tx.error ?? new Error("Replay transaction aborted"));
    run(tx.objectStore("chunks"), tx.objectStore(db.name === "turmeric-replay" ? "sessions" : "meta"), (v) => {
      value = v;
    });
  });
}

function defaultDest(key: string, partition: string): DestState {
  return {
    key,
    kind: "dest",
    partition,
    nextEligibleAt: 0,
    failures: 0,
    blockedUntil: 0,
    probeAt: 0,
    probeToken: null,
    probeExpiresAt: 0,
    lastFailedChunkId: null,
  };
}

function mergeSendState(a: ReplaySendState | undefined, b: ReplaySendState | undefined): ReplaySendState | undefined {
  if (a === "may_have_reached_ingest" || b === "may_have_reached_ingest") return "may_have_reached_ingest";
  if (a === undefined || a === "unknown" || b === undefined || b === "unknown") return undefined;
  return "not_sent";
}

function encodeBytes(chunk: ReplayChunk): number {
  return new TextEncoder().encode(JSON.stringify(chunk)).length;
}

export async function openReplayOutbox(
  partition: string,
  factory: IDBFactory = indexedDB,
  budget = REPLAY_BUDGET_BYTES,
  options: ReplayOutboxOptions = {},
): Promise<ReplayOutbox> {
  const [sealed, open] = await Promise.all([
    stores(factory, "turmeric-replay", "sessions"),
    stores(factory, "turmeric-replay-open", "meta"),
  ]);
  const key = (id: string) => JSON.stringify([partition, id]);
  const ackKey = (chunkId: string) => JSON.stringify(["ack", partition, chunkId]);
  const destKey = JSON.stringify(["dest", partition]);
  const budgetKey = JSON.stringify(["budget", partition]);
  const markKey = `turmeric:replay:marks:${partition}`;
  const clock = options.now ?? Date.now;
  const leaseMs = options.leaseMs ?? 30000;
  const markStore: SyncMarkStore | null =
    options.markStore === undefined ? (typeof localStorage !== "undefined" ? localStorage : null) : options.markStore;
  const maxMarks = options.maxMarks ?? MAX_MARKS;
  const maxMarkBytes = options.maxMarkBytes ?? MAX_MARK_BYTES;
  const reported = new Set<string>();

  function readMarks(): Record<string, number> | null {
    if (!markStore) return null;
    try {
      const raw = markStore.getItem(markKey);
      if (raw === null) return {};
      const parsed: unknown = JSON.parse(raw);
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
      const out: Record<string, number> = {};
      for (const [k, v] of Object.entries(parsed)) {
        if (typeof v !== "number" || !Number.isFinite(v)) return null;
        out[k] = v;
      }
      return out;
    } catch {
      return null;
    }
  }

  function hasMark(chunkId: string): boolean {
    const marks = readMarks();
    return marks !== null && Object.prototype.hasOwnProperty.call(marks, chunkId);
  }

  function markSendingSync(chunkId: string): boolean {
    if (!markStore) return false;
    const marks = readMarks();
    if (marks === null) return false;
    if (Object.prototype.hasOwnProperty.call(marks, chunkId)) return true;
    if (Object.keys(marks).length >= maxMarks) return false;
    marks[chunkId] = clock();
    const serialized = JSON.stringify(marks);
    if (serialized.length > maxMarkBytes) return false;
    try {
      markStore.setItem(markKey, serialized);
      return true;
    } catch {
      return false;
    }
  }

  function pruneMarks(liveIds: Set<string>, ackedIds: Set<string>, now: number) {
    if (!markStore) return;
    const marks = readMarks();
    if (marks === null) return;
    let changed = false;
    for (const [id, ts] of Object.entries(marks)) {
      if (ackedIds.has(id) || (!liveIds.has(id) && now - ts > MAX_AGE_MS)) {
        delete marks[id];
        changed = true;
      }
    }
    if (!changed) return;
    try {
      markStore.setItem(markKey, JSON.stringify(marks));
    } catch {
      /* best-effort cleanup */
    }
  }

  function effectiveSendState(row: { chunk: ReplayChunk; sendState?: ReplaySendState }): ReplaySendState {
    if (row.sendState === "may_have_reached_ingest" || hasMark(row.chunk.chunk_id)) return "may_have_reached_ingest";
    if (row.sendState === "not_sent") return "not_sent";
    return "unknown";
  }

  function toPending(entry: Entry): PendingReplay {
    return {
      chunk: entry.chunk,
      attempt: entry.attempt,
      createdAt: entry.createdAt,
      ...(entry.nextEligibleAt !== undefined ? { nextEligibleAt: entry.nextEligibleAt } : {}),
      sendState: effectiveSendState(entry),
      ...(entry.claim !== undefined ? { claim: entry.claim } : {}),
    };
  }

  function emitOutcome({ session_id, seq }: ReplayChunk, reason: string, uncertain: boolean) {
    const id = `${session_id}:${seq}`;
    if (reported.has(id)) return;
    reported.add(id);
    const payload: ReplayChunkLoss = { session_id, seq, reason };
    try {
      if (uncertain) options.onChunkUnsettled?.(payload);
      else options.onChunkLost?.(payload);
    } catch {
      /* diagnostics cannot abort storage */
    }
  }

  function read<T>(db: IDBDatabase, rawKey: string, meta = false) {
    return transaction<T | undefined>(db, (chunks, state, done) => {
      const req = (meta ? state : chunks).get(rawKey);
      req.onsuccess = () => done(req.result);
    });
  }

  function rows<T extends Row>(db: IDBDatabase) {
    return transaction<T[]>(db, (chunks, _, done) => {
      const req = chunks.getAll();
      req.onsuccess = () => done(req.result.filter((row: T) => row.partition === partition).sort(oldest));
    });
  }

  function isSessionState(value: SessionValue | undefined): value is State {
    return !!value && !("kind" in value);
  }

  function isAckRecord(value: SessionValue | undefined): value is AckRecord {
    return !!value && "kind" in value && value.kind === "ack";
  }

  function isDestState(value: SessionValue | undefined): value is DestState {
    return !!value && "kind" in value && value.kind === "dest";
  }

  function isBudgetRecord(value: SessionValue | undefined): value is BudgetRecord {
    return !!value && "kind" in value && value.kind === "budget";
  }

  async function isAcked(chunkId: string): Promise<boolean> {
    return isAckRecord(await read<SessionValue>(sealed, ackKey(chunkId), true));
  }

  async function deleteOpenCopy(chunkId: string) {
    await transaction<void>(open, (chunks) => {
      chunks.delete(key(chunkId));
    });
  }

  async function pruneAcksAndMarks(now: number) {
    const [openRows, sealedRows] = await Promise.all([rows<OpenReplayRecord>(open), rows<Entry>(sealed)]);
    const liveIds = new Set<string>();
    for (const r of openRows) liveIds.add(r.chunk.chunk_id);
    for (const r of sealedRows) liveIds.add(r.chunk.chunk_id);
    const ackedIds = await transaction<Set<string>>(sealed, (_, sessions, done) => {
      const req = sessions.getAll();
      req.onsuccess = () => {
        const ids = new Set<string>();
        for (const rec of req.result as SessionValue[]) {
          if (!isAckRecord(rec) || rec.partition !== partition) continue;
          if (!liveIds.has(rec.chunk_id) && now - rec.createdAt > MAX_AGE_MS) {
            sessions.delete(rec.key);
          } else {
            ids.add(rec.chunk_id);
          }
        }
        done(ids);
      };
    });
    // Prune sync marks strictly AFTER inspecting both open and sealed IDB stores.
    pruneMarks(liveIds, ackedIds, now);
  }

  async function releaseBudget(chunkId: string) {
    await transaction<void>(sealed, (_, sessions) => {
      const req = sessions.get(budgetKey);
      req.onsuccess = () => {
        const rec: BudgetRecord | undefined = isBudgetRecord(req.result) ? req.result : undefined;
        if (!rec || !(chunkId in rec.reserved)) return;
        delete rec.reserved[chunkId];
        rec.version = (rec.version ?? 0) + 1;
        sessions.put(rec);
      };
    });
  }

  async function reserveBudget(
    chunkId: string,
    bytes: number,
    sessionId?: string,
    now = clock(),
  ): Promise<ReserveBudgetResult> {
    // Read budget version BEFORE openRows so a concurrent commit+release on
    // another tab forces a re-read instead of leaving a cross-DB blind spot.
    for (let attempt = 0; attempt < 8; attempt++) {
      const versionRec = await read<SessionValue>(sealed, budgetKey, true);
      const observedVersion = isBudgetRecord(versionRec) ? (versionRec.version ?? 0) : 0;
      const openRows = await rows<OpenReplayRecord>(open);
      const result = await transaction<ReserveBudgetResult | "retry">(sealed, (chunks, sessions, done) => {
        const allSessionsReq = sessions.getAll();
        allSessionsReq.onsuccess = () => {
          const sessionRows = allSessionsReq.result as SessionValue[];
          const shredded = new Set<string>();
          const acked = new Set<string>();
          let budgetRec: BudgetRecord = { key: budgetKey, kind: "budget", partition, version: 0, reserved: {} };
          for (const rec of sessionRows) {
            if (isSessionState(rec) && rec.partition === partition && rec.shredded) {
              const parsed = JSON.parse(rec.key) as unknown;
              if (Array.isArray(parsed) && parsed.length === 2 && typeof parsed[1] === "string") shredded.add(parsed[1]);
            } else if (isAckRecord(rec) && rec.partition === partition) {
              acked.add(rec.chunk_id);
            } else if (isBudgetRecord(rec) && rec.partition === partition) {
              budgetRec = rec;
            }
          }
          if ((budgetRec.version ?? 0) !== observedVersion) return done("retry");
          if (sessionId !== undefined && shredded.has(sessionId)) return done("shredded");
          if (acked.has(chunkId)) return done("acked");

          const allChunksReq = chunks.getAll();
          allChunksReq.onsuccess = () => {
            const byChunk = new Map<string, number>();
            const add = (id: string, session: string, size: number) => {
              if (acked.has(id) || shredded.has(session)) return;
              byChunk.set(id, Math.max(byChunk.get(id) ?? 0, size));
            };
            for (const row of openRows) add(row.chunk.chunk_id, row.chunk.session_id, row.bytes);
            for (const row of allChunksReq.result as Entry[]) {
              if (row.partition === partition) add(row.chunk.chunk_id, row.chunk.session_id, row.bytes);
            }
            const activeReserved: Record<string, { bytes: number; expiresAt: number }> = {};
            for (const [id, info] of Object.entries(budgetRec.reserved)) {
              if (info.expiresAt > now && !acked.has(id)) {
                activeReserved[id] = info;
                byChunk.set(id, Math.max(byChunk.get(id) ?? 0, info.bytes));
              }
            }
            byChunk.set(chunkId, Math.max(byChunk.get(chunkId) ?? 0, bytes));
            let total = 0;
            for (const size of byChunk.values()) total += size;
            if (total > budget) {
              budgetRec.reserved = activeReserved;
              sessions.put(budgetRec);
              return done("full");
            }
            activeReserved[chunkId] = { bytes, expiresAt: now + leaseMs };
            budgetRec.reserved = activeReserved;
            budgetRec.version = (budgetRec.version ?? 0) + 1;
            sessions.put(budgetRec);
            done("ok");
          };
        };
      });
      if (result !== "retry") return result;
    }
    return "full";
  }

  async function totalBytes(now = clock()): Promise<number> {
    const [openRows, sealedRows, sessionRows] = await Promise.all([
      rows<OpenReplayRecord>(open),
      rows<Entry>(sealed),
      transaction<SessionValue[]>(sealed, (_, sessions, done) => {
        const req = sessions.getAll();
        req.onsuccess = () => done(req.result as SessionValue[]);
      }),
    ]);
    const acked = new Set<string>();
    const shredded = new Set<string>();
    const byChunk = new Map<string, number>();
    let budgetRec: BudgetRecord | undefined;
    for (const rec of sessionRows) {
      if (isAckRecord(rec) && rec.partition === partition) acked.add(rec.chunk_id);
      else if (isSessionState(rec) && rec.partition === partition && rec.shredded) {
        const parsed = JSON.parse(rec.key) as unknown;
        if (Array.isArray(parsed) && parsed.length === 2 && typeof parsed[1] === "string") shredded.add(parsed[1]);
      } else if (isBudgetRecord(rec) && rec.partition === partition) {
        budgetRec = rec;
      }
    }
    for (const row of openRows) {
      if (!acked.has(row.chunk.chunk_id) && !shredded.has(row.chunk.session_id)) {
        byChunk.set(row.chunk.chunk_id, Math.max(byChunk.get(row.chunk.chunk_id) ?? 0, row.bytes));
      }
    }
    for (const row of sealedRows) {
      if (!acked.has(row.chunk.chunk_id) && !shredded.has(row.chunk.session_id)) {
        byChunk.set(row.chunk.chunk_id, Math.max(byChunk.get(row.chunk.chunk_id) ?? 0, row.bytes));
      }
    }
    if (budgetRec) {
      for (const [id, info] of Object.entries(budgetRec.reserved)) {
        if (info.expiresAt > now && !acked.has(id)) {
          byChunk.set(id, Math.max(byChunk.get(id) ?? 0, info.bytes));
        }
      }
    }
    let total = 0;
    for (const size of byChunk.values()) total += size;
    return total;
  }

  async function eraseSealed(
    id: string,
    reason?: string,
    opts?: { claimToken?: string; priorUncertain?: boolean; onlyIfExpiredAt?: number },
  ): Promise<boolean> {
    const result = await transaction<{ removed?: Entry; acked: boolean; shredded: boolean; uncertain: boolean }>(
      sealed,
      (chunks, sessions, done) => {
        const rowReq = chunks.get(key(id));
        const ackReq = sessions.get(ackKey(id));
        ackReq.onsuccess = () => {
          const row: Entry | undefined = rowReq.result;
          if (!row) return done({ acked: isAckRecord(ackReq.result), shredded: false, uncertain: false });
          if (opts?.claimToken !== undefined && row.claim?.token !== opts.claimToken) {
            return done({ acked: false, shredded: false, uncertain: false });
          }
          if (opts?.onlyIfExpiredAt !== undefined) {
            if (row.claim && row.claim.expiresAt > opts.onlyIfExpiredAt && row.claim.token !== opts.claimToken) {
              return done({ acked: false, shredded: false, uncertain: false });
            }
            if (opts.onlyIfExpiredAt - row.createdAt <= MAX_AGE_MS) {
              return done({ acked: false, shredded: false, uncertain: false });
            }
          }
          const stateReq = sessions.get(key(row.chunk.session_id));
          stateReq.onsuccess = () => {
            const acked = isAckRecord(ackReq.result);
            const shredded = isSessionState(stateReq.result) && stateReq.result.shredded;
            const uncertain = opts?.priorUncertain ?? effectiveSendState(row) !== "not_sent";
            chunks.delete(row.key);
            done({ removed: row, acked, shredded, uncertain });
          };
        };
      },
    );
    if (!result.removed) return false;
    await deleteOpenCopy(id);
    await releaseBudget(id);
    if (reason && !result.acked && !result.shredded) {
      emitOutcome(result.removed.chunk, reason, result.uncertain);
    }
    if (result.acked || (reason && !result.shredded)) {
      await pruneAcksAndMarks(clock());
    }
    return true;
  }

  async function eraseOpen(id: string, reason?: string, now?: number): Promise<boolean> {
    if (await isAcked(id)) {
      await deleteOpenCopy(id);
      await releaseBudget(id);
      return true;
    }
    const existingSealed = await read<Entry>(sealed, key(id));
    if (existingSealed) {
      // Interrupted promotion left both copies: keep sealed authoritative and drop open silently.
      await syncOpenMarkIntoSealed(id);
      await deleteOpenCopy(id);
      await releaseBudget(id);
      return false;
    }
    const result = await transaction<{ removed?: OpenReplayRecord }>(open, (chunks, meta, done) => {
      const req = chunks.get(key(id));
      req.onsuccess = () => {
        const row: OpenReplayRecord | undefined = req.result;
        if (!row) return done({});
        if (row.claimedBy) return done({});
        if (now !== undefined && now - row.createdAt <= MAX_AGE_MS) return done({});
        const tomb = meta.get(key(row.chunk.session_id));
        tomb.onsuccess = () => {
          chunks.delete(row.key);
          done({ removed: tomb.result ? undefined : row });
        };
      };
    });
    if (!result.removed) return false;
    await releaseBudget(id);
    if (reason && !(await isAcked(id)) && !(await read<Entry>(sealed, key(id)))) {
      const state = effectiveSendState(result.removed);
      emitOutcome(result.removed.chunk, reason, state !== "not_sent");
      await pruneAcksAndMarks(clock());
    }
    return true;
  }

  async function syncOpenMarkIntoSealed(chunkId: string) {
    if (!hasMark(chunkId)) return;
    await transaction<void>(sealed, (chunks) => {
      const req = chunks.get(key(chunkId));
      req.onsuccess = () => {
        const row: Entry | undefined = req.result;
        if (!row || row.sendState === "may_have_reached_ingest") return;
        chunks.put({ ...row, sendState: "may_have_reached_ingest" });
      };
    });
  }

  async function expireAll(now: number) {
    const sealedRows = await rows<Entry>(sealed);
    for (const row of sealedRows) {
      if (await isAcked(row.chunk.chunk_id)) {
        await eraseSealed(row.chunk.chunk_id);
        continue;
      }
      if (row.claim && row.claim.expiresAt > now) continue;
      if (now - row.createdAt > MAX_AGE_MS) {
        await eraseSealed(row.chunk.chunk_id, "expired", { onlyIfExpiredAt: now });
      } else if (hasMark(row.chunk.chunk_id) && row.sendState !== "may_have_reached_ingest") {
        await syncOpenMarkIntoSealed(row.chunk.chunk_id);
      }
    }
    await pruneAcksAndMarks(now);
  }

  async function writeOpen(row: OpenReplayRecord, insert: boolean): Promise<boolean> {
    const { chunk } = row;
    if (row.partition !== partition || row.key !== key(chunk.chunk_id)) return false;
    if (await isAcked(chunk.chunk_id)) return false;
    if ((await reserveBudget(chunk.chunk_id, row.bytes, chunk.session_id)) !== "ok") return false;
    let committed = false;
    try {
      committed = await transaction<boolean>(open, (chunks, meta, done) => {
        const tombstone = meta.get(key(chunk.session_id));
        const req = chunks.get(row.key);
        req.onsuccess = () => {
          const old: OpenReplayRecord | undefined = req.result;
          if (
            tombstone.result ||
            (insert ? !!old : !old || old.ownerId !== row.ownerId || old.epoch !== row.epoch || old.claimedBy !== null)
          ) {
            return done(false);
          }
          const nextSendState: ReplaySendState | undefined = insert
            ? hasMark(chunk.chunk_id)
              ? "may_have_reached_ingest"
              : "not_sent"
            : mergeSendState(old?.sendState, hasMark(chunk.chunk_id) ? "may_have_reached_ingest" : row.sendState);
          const stored: OpenReplayRecord = {
            ...row,
            heartbeatAt: clock(),
            ...(nextSendState !== undefined ? { sendState: nextSendState } : {}),
          };
          if (nextSendState === undefined) delete stored.sendState;
          chunks.put(stored);
          done(true);
        };
      });
    } catch {
      await releaseBudget(chunk.chunk_id);
      if (
        insert &&
        !(await read(open, key(chunk.chunk_id))) &&
        !(await read(sealed, key(chunk.chunk_id))) &&
        !(await isAcked(chunk.chunk_id)) &&
        !(await read(open, key(chunk.session_id), true))
      ) {
        emitOutcome(chunk, "storage_failed", false);
      }
      return false;
    }
    await releaseBudget(chunk.chunk_id);
    return committed && !!(await read(open, key(chunk.chunk_id)));
  }

  function store(entry: Entry, insert: boolean): Promise<"stored" | "skipped"> {
    return transaction<"stored" | "skipped">(sealed, (chunks, sessions, done) => {
      const state = sessions.get(key(entry.chunk.session_id));
      const ack = sessions.get(ackKey(entry.chunk.chunk_id));
      const old = chunks.get(entry.key);
      old.onsuccess = () => {
        if ((isSessionState(state.result) && state.result.shredded) || isAckRecord(ack.result)) {
          return done("skipped");
        }
        const existing: Entry | undefined = old.result;
        if (insert && existing) {
          const merged = mergeSendState(existing.sendState, hasMark(entry.chunk.chunk_id) ? "may_have_reached_ingest" : entry.sendState);
          if (merged !== existing.sendState) {
            const next: Entry = { ...existing };
            if (merged !== undefined) next.sendState = merged;
            else delete next.sendState;
            chunks.put(next);
          }
          return done("skipped");
        }
        // A response can race a successful acknowledgement or removal in another tab.
        if (entry.attempt > 1 && !existing) return done("skipped");
        const nextSendState = existing
          ? mergeSendState(existing.sendState, hasMark(entry.chunk.chunk_id) ? "may_have_reached_ingest" : entry.sendState)
          : hasMark(entry.chunk.chunk_id)
            ? "may_have_reached_ingest"
            : entry.sendState;
        const next: Entry = {
          ...(existing ?? {}),
          ...entry,
        };
        if (nextSendState !== undefined) next.sendState = nextSendState;
        else delete next.sendState;
        chunks.put(next);
        done("stored");
      };
    });
  }

  async function shred(session: string) {
    // Persist the open fence first. Recovery replays it if the page dies
    // before the legacy sessions watermark can be marked shredded.
    for (const db of [open, sealed]) {
      await transaction<void>(db, (chunks, meta) => {
        meta.put({ key: key(session), partition, next: 0, shredded: true });
        const req = chunks.getAll();
        req.onsuccess = () => {
          for (const row of req.result as Row[]) {
            if (row.partition === partition && row.chunk.session_id === session) chunks.delete(row.key);
          }
        };
      });
    }
  }

  async function acknowledge(chunkId: string, _claimToken?: string) {
    const now = clock();
    await transaction<void>(sealed, (chunks, sessions) => {
      const req = chunks.get(key(chunkId));
      const destReq = sessions.get(destKey);
      destReq.onsuccess = () => {
        const row: Entry | undefined = req.result;
        const createdAt = row?.createdAt ?? now;
        const ack: AckRecord = {
          key: ackKey(chunkId),
          kind: "ack",
          partition,
          chunk_id: chunkId,
          createdAt,
          ackedAt: now,
        };
        // Commit durable acknowledgement BEFORE removing the last recoverable copy.
        sessions.put(ack);
        if (row) chunks.delete(row.key);
        const dest: DestState = isDestState(destReq.result) ? destReq.result : defaultDest(destKey, partition);
        dest.lastFailedChunkId = null;
        dest.failures = 0;
        dest.blockedUntil = 0;
        dest.nextEligibleAt = 0;
        dest.probeAt = 0;
        dest.probeToken = null;
        dest.probeExpiresAt = 0;
        sessions.put(dest);
      };
    });
    await deleteOpenCopy(chunkId);
    await releaseBudget(chunkId);
    await pruneAcksAndMarks(now);
  }

  async function claimSealed(
    chunkId: string,
    token: string,
    now = clock(),
    claimLeaseMs = leaseMs,
  ): Promise<ClaimSealedResult> {
    return transaction<ClaimSealedResult>(sealed, (chunks, sessions, done) => {
      const rowReq = chunks.get(key(chunkId));
      const ackReq = sessions.get(ackKey(chunkId));
      const destReq = sessions.get(destKey);
      destReq.onsuccess = () => {
        if (isAckRecord(ackReq.result)) return done({ ok: false, reason: "acked" });
        const row: Entry | undefined = rowReq.result;
        if (!row) return done({ ok: false, reason: "gone" });
        const stateReq = sessions.get(key(row.chunk.session_id));
        stateReq.onsuccess = () => {
          if (isSessionState(stateReq.result) && stateReq.result.shredded) return done({ ok: false, reason: "shredded" });
          const dest: DestState = isDestState(destReq.result) ? destReq.result : defaultDest(destKey, partition);
          if (dest.blockedUntil > now || dest.nextEligibleAt > now) return done({ ok: false, reason: "blocked" });
          if (now - row.createdAt > MAX_AGE_MS) return done({ ok: false, reason: "expired" });
          if (row.claim && row.claim.expiresAt > now && row.claim.token !== token) {
            return done({ ok: false, reason: "claim_lost" });
          }
          const updated: Entry = { ...row, claim: { token, expiresAt: now + claimLeaseMs } };
          if (hasMark(chunkId)) updated.sendState = "may_have_reached_ingest";
          chunks.put(updated);
          done({ ok: true, entry: toPending(updated), sendState: effectiveSendState(updated) });
        };
      };
    });
  }

  async function checkClaim(
    chunkId: string,
    token: string,
    now = clock(),
    claimLeaseMs = leaseMs,
  ): Promise<ClaimSealedResult> {
    return transaction<ClaimSealedResult>(sealed, (chunks, sessions, done) => {
      const rowReq = chunks.get(key(chunkId));
      const ackReq = sessions.get(ackKey(chunkId));
      ackReq.onsuccess = () => {
        if (isAckRecord(ackReq.result)) return done({ ok: false, reason: "acked" });
        const row: Entry | undefined = rowReq.result;
        if (!row) return done({ ok: false, reason: "gone" });
        const stateReq = sessions.get(key(row.chunk.session_id));
        stateReq.onsuccess = () => {
          if (isSessionState(stateReq.result) && stateReq.result.shredded) return done({ ok: false, reason: "shredded" });
          if (row.claim?.token !== token) return done({ ok: false, reason: "claim_lost" });
          if (now - row.createdAt > MAX_AGE_MS) return done({ ok: false, reason: "expired" });
          const updated: Entry = { ...row, claim: { token, expiresAt: now + claimLeaseMs } };
          if (hasMark(chunkId)) updated.sendState = "may_have_reached_ingest";
          chunks.put(updated);
          done({ ok: true, entry: toPending(updated), sendState: effectiveSendState(updated) });
        };
      };
    });
  }

  async function releaseClaim(chunkId: string, token: string): Promise<void> {
    await transaction<void>(sealed, (chunks) => {
      const req = chunks.get(key(chunkId));
      req.onsuccess = () => {
        const row: Entry | undefined = req.result;
        if (!row || row.claim?.token !== token) return;
        chunks.put({ ...row, claim: null });
      };
    });
  }

  async function markSending(
    chunkId: string,
    token: string,
    now = clock(),
    claimLeaseMs = leaseMs,
  ): Promise<MarkSendingResult> {
    return transaction<MarkSendingResult>(sealed, (chunks, sessions, done) => {
      const rowReq = chunks.get(key(chunkId));
      const ackReq = sessions.get(ackKey(chunkId));
      const destReq = sessions.get(destKey);
      destReq.onsuccess = () => {
        if (isAckRecord(ackReq.result)) return done({ ok: false, reason: "acked" });
        const row: Entry | undefined = rowReq.result;
        if (!row) return done({ ok: false, reason: "gone" });
        const stateReq = sessions.get(key(row.chunk.session_id));
        stateReq.onsuccess = () => {
          if (isSessionState(stateReq.result) && stateReq.result.shredded) return done({ ok: false, reason: "shredded" });
          if (row.claim?.token !== token) return done({ ok: false, reason: "claim_lost" });
          if (now - row.createdAt > MAX_AGE_MS) return done({ ok: false, reason: "expired" });
          const dest: DestState = isDestState(destReq.result) ? destReq.result : defaultDest(destKey, partition);
          if (dest.blockedUntil > now || dest.nextEligibleAt > now) return done({ ok: false, reason: "blocked" });
          const priorState = effectiveSendState(row);
          const updated: Entry = {
            ...row,
            sendState: "may_have_reached_ingest",
            claim: { token, expiresAt: now + claimLeaseMs },
          };
          chunks.put(updated);
          done({ ok: true, entry: toPending(updated), priorUncertain: priorState !== "not_sent" });
        };
      };
    });
  }

  async function getDestState(): Promise<DestState> {
    const rec = await read<SessionValue>(sealed, destKey, true);
    return isDestState(rec) ? rec : defaultDest(destKey, partition);
  }

  async function recordRetryableFailure(
    chunkId: string,
    delayMs: number,
    is429: boolean,
    destDelayMs: number,
    now = clock(),
  ): Promise<DestState> {
    return transaction<DestState>(sealed, (chunks, sessions, done) => {
      const rowReq = chunks.get(key(chunkId));
      const destReq = sessions.get(destKey);
      destReq.onsuccess = () => {
        const dest: DestState = isDestState(destReq.result) ? destReq.result : defaultDest(destKey, partition);
        const row: Entry | undefined = rowReq.result;
        if (row) {
          const nextAttempt = row.attempt + 1;
          chunks.put({
            ...row,
            attempt: nextAttempt,
            nextEligibleAt: now + delayMs,
            claim: null,
          });
        }
        const twoDifferent = dest.lastFailedChunkId !== null && dest.lastFailedChunkId !== chunkId;
        if (is429 || twoDifferent) {
          dest.failures += 1;
          dest.nextEligibleAt = Math.max(dest.nextEligibleAt, now + Math.min(60_000, destDelayMs));
        }
        dest.lastFailedChunkId = chunkId;
        sessions.put(dest);
        done(dest);
      };
    });
  }

  async function recordBlocked(delayMs: number, now = clock()): Promise<DestState> {
    const clamped = Math.min(60_000, Math.max(0, delayMs));
    return transaction<DestState>(sealed, (_, sessions, done) => {
      const req = sessions.get(destKey);
      req.onsuccess = () => {
        const dest: DestState = isDestState(req.result) ? req.result : defaultDest(destKey, partition);
        dest.failures += 1;
        const deadline = now + clamped;
        dest.blockedUntil = Math.max(dest.blockedUntil, deadline);
        dest.probeAt = deadline;
        dest.nextEligibleAt = Math.max(dest.nextEligibleAt, deadline);
        dest.probeToken = null;
        dest.probeExpiresAt = 0;
        sessions.put(dest);
        done(dest);
      };
    });
  }

  async function claimProbe(token: string, now = clock(), probeLeaseMs = leaseMs): Promise<DestState | null> {
    return transaction<DestState | null>(sealed, (_, sessions, done) => {
      const req = sessions.get(destKey);
      req.onsuccess = () => {
        const dest: DestState = isDestState(req.result) ? req.result : defaultDest(destKey, partition);
        if (dest.probeAt > now) return done(null);
        if (dest.probeToken && dest.probeExpiresAt > now && dest.probeToken !== token) return done(null);
        dest.probeToken = token;
        dest.probeExpiresAt = now + probeLeaseMs;
        sessions.put(dest);
        done(dest);
      };
    });
  }

  async function finishProbe(token: string, ok: boolean, nextDelayMs = 1000, now = clock()): Promise<DestState> {
    return transaction<DestState>(sealed, (_, sessions, done) => {
      const req = sessions.get(destKey);
      req.onsuccess = () => {
        const dest: DestState = isDestState(req.result) ? req.result : defaultDest(destKey, partition);
        if (ok) {
          if (dest.probeToken === token || dest.probeExpiresAt <= now) {
            dest.probeToken = null;
            dest.probeExpiresAt = 0;
          }
          dest.blockedUntil = 0;
          dest.probeAt = 0;
          dest.nextEligibleAt = 0;
          // Preserve dest.failures and dest.lastFailedChunkId until an upload succeeds.
          sessions.put(dest);
          return done(dest);
        }
        if (dest.probeToken === token || dest.probeExpiresAt <= now) {
          dest.probeToken = null;
          dest.probeExpiresAt = 0;
        }
        dest.failures += 1;
        const clamped = Math.min(60_000, Math.max(0, nextDelayMs));
        const deadline = now + clamped;
        dest.blockedUntil = Math.max(dest.blockedUntil, deadline);
        dest.probeAt = deadline;
        dest.nextEligibleAt = Math.max(dest.nextEligibleAt, deadline);
        sessions.put(dest);
        done(dest);
      };
    });
  }

  async function clearDestPause(): Promise<void> {
    await transaction<void>(sealed, (_, sessions) => {
      sessions.put(defaultDest(destKey, partition));
    });
  }

  const fences = await transaction<State[]>(open, (_, meta, done) => {
    const req = meta.getAll();
    req.onsuccess = () => done(req.result);
  });
  for (const f of fences) {
    if (f.partition === partition) {
      const session = JSON.parse(f.key)[1];
      if (!(await read<State>(sealed, key(session), true))?.shredded) await shred(session);
    }
  }

  return {
    partition,
    budgetBytes: budget,
    shred,
    allocate(session) {
      return transaction(sealed, (_, sessions, done) => {
        const req = sessions.get(key(session));
        req.onsuccess = () => {
          const state: State = isSessionState(req.result)
            ? req.result
            : { key: key(session), partition, next: 0, shredded: false };
          if (state.shredded) return done(null);
          done(state.next++);
          sessions.put(state);
        };
      });
    },
    async save(entry) {
      const bytes = encodeBytes(entry.chunk);
      const raw: Entry = {
        key: key(entry.chunk.chunk_id),
        partition,
        chunk: entry.chunk,
        bytes,
        createdAt: entry.createdAt,
        attempt: entry.attempt,
        ...(entry.nextEligibleAt !== undefined ? { nextEligibleAt: entry.nextEligibleAt } : {}),
        ...(entry.sendState !== undefined ? { sendState: entry.sendState } : {}),
        ...(entry.claim !== undefined ? { claim: entry.claim } : {}),
      };
      if (entry.sendState === undefined) delete raw.sendState;
      await store(raw, false);
    },
    async pending(now = clock()) {
      await expireAll(now);
      const entries = await rows<Entry>(sealed);
      return entries.map(toPending);
    },
    async remove(id) {
      await acknowledge(id);
    },
    acknowledge,
    discard: (id, reason, opts) => eraseSealed(id, reason, opts),
    createOpen: (row) => writeOpen(row, true),
    updateOpen: (row) => writeOpen(row, false),
    async listOpen(now = clock()) {
      const result: OpenReplayRecord[] = [];
      for (const row of await rows<OpenReplayRecord>(open)) {
        const session = row.chunk.session_id;
        const id = row.chunk.chunk_id;
        if ((await read<State>(sealed, key(session), true))?.shredded || (await read(open, key(session), true))) {
          await shred(session);
        } else if (await isAcked(id)) {
          await deleteOpenCopy(id);
          await releaseBudget(id);
        } else if (await read<Entry>(sealed, key(id))) {
          await syncOpenMarkIntoSealed(id);
          await deleteOpenCopy(id);
          await releaseBudget(id);
        } else if (now - row.createdAt > MAX_AGE_MS) {
          await eraseOpen(id, "expired", now);
        } else {
          result.push({ ...row, sendState: effectiveSendState(row) });
        }
      }
      await pruneAcksAndMarks(now);
      return result;
    },
    claimOpen(id, token, opts = {}) {
      return transaction(open, (chunks, _, done) => {
        const req = chunks.get(key(id));
        req.onsuccess = () => {
          const row: OpenReplayRecord | undefined = req.result;
          if (
            !row ||
            (opts.expectedOwnerId !== undefined && row.ownerId !== opts.expectedOwnerId) ||
            (opts.expectedEpoch !== undefined && row.epoch !== opts.expectedEpoch) ||
            (row.claimedBy !== null && opts.lockedOwner !== row.ownerId) ||
            (opts.now !== undefined && opts.now - row.heartbeatAt < (opts.leaseMs ?? leaseMs))
          ) {
            return done(null);
          }
          row.claimedBy = token;
          chunks.put(row);
          done(row);
        };
      });
    },
    async completeOpen(row, token) {
      const { key: id, chunk, createdAt, bytes } = row;
      if (row.partition !== partition || id !== key(chunk.chunk_id)) return;
      const openState = effectiveSendState(row);
      const sealedEntry: Entry = {
        key: id,
        partition,
        chunk,
        createdAt,
        bytes,
        attempt: 1,
        ...(openState === "unknown" ? {} : { sendState: openState }),
      };
      if (openState === "unknown") delete sealedEntry.sendState;
      try {
        await store(sealedEntry, true);
      } catch (error) {
        // Relinquish our own claim on a known abort, including on platforms
        // without Web Locks. Never clear a later recovery claim.
        await transaction<void>(open, (chunks) => {
          const req = chunks.get(id);
          req.onsuccess = () => {
            if (req.result?.claimedBy === token) chunks.put({ ...req.result, claimedBy: null });
          };
        });
        throw error;
      }
      await transaction<void>(open, (chunks) => {
        const req = chunks.get(id);
        req.onsuccess = () => {
          if (req.result?.claimedBy === token || JSON.stringify(req.result?.chunk) === JSON.stringify(chunk)) {
            chunks.delete(id);
          }
        };
      });
      await releaseBudget(chunk.chunk_id);
      await pruneAcksAndMarks(clock());
    },
    reserveBudget,
    releaseBudget,
    totalBytes,
    markSendingSync,
    effectiveSendState,
    claimSealed,
    checkClaim,
    releaseClaim,
    markSending,
    expireClaimed: (id, token, now = clock()) => eraseSealed(id, "expired", { claimToken: token, onlyIfExpiredAt: now }),
    getDestState,
    recordRetryableFailure,
    recordBlocked,
    claimProbe,
    finishProbe,
    clearDestPause,
  };
}
