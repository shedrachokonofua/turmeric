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
export interface PendingReplay {
  chunk: ReplayChunk;
  attempt: number;
  createdAt: number;
}
export const REPLAY_BUDGET_BYTES = 16 * 1024 * 1024;
interface State {
  key: string;
  partition: string;
  next: number;
  shredded: boolean;
}
interface Entry extends PendingReplay {
  key: string;
  partition: string;
  bytes: number;
}
export type ReplayChunkLoss = { session_id: string; seq: number; reason: string };
export interface OpenReplayRecord extends Omit<Entry, "attempt"> {
  ownerId: string;
  epoch: number;
  claimedBy: string | null;
  heartbeatAt: number;
}
interface Claim {
  expectedOwnerId?: string;
  expectedEpoch?: number;
  now?: number;
  leaseMs?: number;
  // Only recovery inside the departed owner's exclusive lock may replace a claim.
  lockedOwner?: string;
}
interface Options {
  now?: () => number;
  leaseMs?: number;
  onChunkLost?: (loss: ReplayChunkLoss) => void;
}
export interface ReplayOutbox {
  partition: string;
  allocate(session: string): Promise<number | null>;
  save(entry: PendingReplay): Promise<void>;
  pending(now?: number): Promise<PendingReplay[]>;
  remove(id: string): Promise<void>;
  discard(id: string, reason: string): Promise<boolean>;
  shred(session: string): Promise<void>;
  createOpen(row: OpenReplayRecord): Promise<boolean>;
  updateOpen(row: OpenReplayRecord): Promise<boolean>;
  listOpen(): Promise<OpenReplayRecord[]>;
  claimOpen(id: string, token: string, opts?: Claim): Promise<OpenReplayRecord | null>;
  completeOpen(row: OpenReplayRecord, token: string): Promise<void>;
}

type Row = Entry | OpenReplayRecord;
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

export async function openReplayOutbox(
  partition: string,
  factory: IDBFactory = indexedDB,
  budget = REPLAY_BUDGET_BYTES,
  options: Options = {},
): Promise<ReplayOutbox> {
  const [sealed, open] = await Promise.all([
    stores(factory, "turmeric-replay", "sessions"),
    stores(factory, "turmeric-replay-open", "meta"),
  ]);
  const key = (id: string) => JSON.stringify([partition, id]);
  const clock = options.now ?? Date.now;
  const reported = new Set<string>();
  function emitLoss({ session_id, seq }: ReplayChunk, reason: string) {
    const id = `${session_id}:${seq}`;
    if (reported.has(id)) return;
    reported.add(id);
    try {
      options.onChunkLost?.({ session_id, seq, reason });
    } catch {
      /* diagnostics cannot abort storage */
    }
  }
  function read<T>(db: IDBDatabase, id: string, meta = false) {
    return transaction<T | undefined>(db, (chunks, state, done) => {
      const req = (meta ? state : chunks).get(key(id));
      req.onsuccess = () => done(req.result);
    });
  }
  function rows<T extends Row>(db: IDBDatabase) {
    return transaction<T[]>(db, (chunks, _, done) => {
      const req = chunks.getAll();
      req.onsuccess = () => done(req.result.filter((row: T) => row.partition === partition).sort(oldest));
    });
  }
  async function erase(db: IDBDatabase, id: string, reason?: string, expected?: Row) {
    const removed = await transaction<Row | undefined>(db, (chunks, _, done) => {
      const req = chunks.get(key(id));
      req.onsuccess = () => {
        const row: Row = req.result;
        if (!row || (expected && "claimedBy" in row && row.claimedBy)) return;
        chunks.delete(row.key);
        done(row);
      };
    });
    if (removed && reason && (db === sealed || !(await read(sealed, id)))) emitLoss(removed.chunk, reason);
    return !!removed;
  }
  async function trim() {
    const [a, b] = await Promise.all([rows<Entry>(sealed), rows<OpenReplayRecord>(open)]);
    // A promotion interrupted between commits leaves two copies of one body.
    const promoting = new Set(b.filter((row) => row.claimedBy).map((row) => row.key));
    const all = [...a.filter((row) => !promoting.has(row.key)), ...b].sort(oldest);
    let bytes = all.reduce((sum, row) => sum + row.bytes, 0);
    const now = clock();
    for (const row of all) {
      const expired = now - row.createdAt > MAX_AGE_MS;
      if (!expired && bytes <= budget) break;
      // Another transaction may have deleted the same oldest row. Do not
      // charge its bytes again and evict a second, newer chunk.
      await erase("claimedBy" in row ? open : sealed, row.chunk.chunk_id, expired ? "expired" : "budget_evicted", row);
      bytes -= row.bytes;
    }
  }
  async function writeOpen(row: OpenReplayRecord, insert: boolean) {
    const { chunk } = row;
    if (row.partition !== partition || row.key !== key(chunk.chunk_id)) return false;
    let committed: boolean;
    try {
      committed = await transaction<boolean>(open, (chunks, meta, done) => {
        const tombstone = meta.get(key(chunk.session_id)),
          req = chunks.get(row.key);
        req.onsuccess = () => {
          const old: OpenReplayRecord = req.result;
          if (
            tombstone.result ||
            (insert ? !!old : !old || old.ownerId !== row.ownerId || old.epoch !== row.epoch || old.claimedBy !== null)
          )
            return done(false);
          chunks.put({ ...row, heartbeatAt: clock() });
          done(true);
        };
      });
    } catch {
      if (
        insert &&
        !(await read(open, chunk.chunk_id)) &&
        !(await read(sealed, chunk.chunk_id)) &&
        !(await read(open, chunk.session_id, true))
      )
        emitLoss(chunk, "storage_failed");
      return false;
    }
    if (committed) await trim();
    return committed && !!(await read(open, chunk.chunk_id));
  }
  function store(entry: Entry, insert: boolean) {
    return transaction<void>(sealed, (chunks, sessions) => {
      const state = sessions.get(key(entry.chunk.session_id));
      const old = insert || entry.attempt > 1 ? chunks.get(entry.key) : undefined;
      (old ?? state).onsuccess = () => {
        if (state.result?.shredded || (insert && old?.result)) return;
        // A response can race a successful acknowledgement or eviction in another tab.
        if (entry.attempt > 1 && !old?.result) return;
        chunks.put(entry);
      };
    });
  }
  async function shred(session: string) {
    // Persist the open fence first. Recovery replays it if the page dies
    // before the legacy sessions watermark can be marked shredded.
    for (const db of [open, sealed])
      await transaction<void>(db, (chunks, meta) => {
        meta.put({ key: key(session), partition, next: 0, shredded: true });
        const req = chunks.getAll();
        req.onsuccess = () => {
          for (const row of req.result as Row[])
            if (row.partition === partition && row.chunk.session_id === session) chunks.delete(row.key);
        };
      });
  }
  const fences = await transaction<State[]>(open, (_, meta, done) => {
    const req = meta.getAll();
    req.onsuccess = () => done(req.result);
  });
  for (const f of fences)
    if (f.partition === partition) {
      const session = JSON.parse(f.key)[1];
      if (!(await read<State>(sealed, session, true))?.shredded) await shred(session);
    }
  return {
    partition,
    shred,
    allocate(session) {
      return transaction(sealed, (_, sessions, done) => {
        const req = sessions.get(key(session));
        req.onsuccess = () => {
          const state: State = req.result ?? { key: key(session), partition, next: 0, shredded: false };
          if (state.shredded) return done(null);
          done(state.next++);
          sessions.put(state);
        };
      });
    },
    async save(entry) {
      await store(
        {
          ...entry,
          key: key(entry.chunk.chunk_id),
          partition,
          bytes: new TextEncoder().encode(JSON.stringify(entry.chunk)).length,
        },
        false,
      );
      await trim();
    },
    async pending(now = clock()) {
      const entries = await rows<Entry>(sealed);
      const pending: PendingReplay[] = [];
      for (const { chunk, attempt, createdAt } of entries) {
        if (now - createdAt > MAX_AGE_MS) await erase(sealed, chunk.chunk_id, "expired");
        else pending.push({ chunk, attempt, createdAt });
      }
      return pending;
    },
    async remove(id) {
      await erase(sealed, id);
    },
    discard: (id, reason) => erase(sealed, id, reason),
    createOpen: (row) => writeOpen(row, true),
    updateOpen: (row) => writeOpen(row, false),
    async listOpen() {
      const result: OpenReplayRecord[] = [];
      for (const row of await rows<OpenReplayRecord>(open)) {
        const session = row.chunk.session_id;
        if ((await read<State>(sealed, session, true))?.shredded || (await read(open, session, true))) await shred(session);
        else if (clock() - row.createdAt > MAX_AGE_MS) await erase(open, row.chunk.chunk_id, "expired");
        else result.push(row);
      }
      return result;
    },
    claimOpen(id, token, opts = {}) {
      return transaction(open, (chunks, _, done) => {
        const req = chunks.get(key(id));
        req.onsuccess = () => {
          const row: OpenReplayRecord = req.result;
          if (
            !row ||
            (opts.expectedOwnerId !== undefined && row.ownerId !== opts.expectedOwnerId) ||
            (opts.expectedEpoch !== undefined && row.epoch !== opts.expectedEpoch) ||
            (row.claimedBy !== null && opts.lockedOwner !== row.ownerId) ||
            (opts.now !== undefined && opts.now - row.heartbeatAt < (opts.leaseMs ?? options.leaseMs ?? 30000))
          )
            return done(null);
          row.claimedBy = token;
          chunks.put(row);
          done(row);
        };
      });
    },
    async completeOpen(row, token) {
      const { key: id, chunk, createdAt, bytes } = row;
      if (row.partition !== partition || id !== key(chunk.chunk_id)) return;
      try {
        await store({ key: id, partition, chunk, createdAt, bytes, attempt: 1 }, true);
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
          if (req.result?.claimedBy === token || JSON.stringify(req.result?.chunk) === JSON.stringify(chunk))
            chunks.delete(id);
        };
      });
      await trim();
    },
  };
}
