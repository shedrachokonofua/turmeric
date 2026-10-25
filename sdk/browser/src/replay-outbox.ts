import { MAX_AGE_MS } from "./outbox.ts";

export interface ReplayEvent { timestamp: number; type: number; data: unknown }
export interface ReplayChunk {
  session_id: string;
  seq: number;
  chunk_id: string;
  first_ts: string;
  last_ts: string;
  sent_at: string;
  events: ReplayEvent[];
}
export interface PendingReplay { chunk: ReplayChunk; attempt: number; createdAt: number }
export const REPLAY_BUDGET_BYTES = 16 * 1024 * 1024;
interface State { key: string; partition: string; next: number; shredded: boolean }
interface Entry extends PendingReplay { key: string; partition: string; bytes: number }
export interface ReplayOutbox {
  allocate(session: string): Promise<number | null>;
  save(entry: PendingReplay): Promise<void>;
  pending(now?: number): Promise<PendingReplay[]>;
  remove(id: string): Promise<void>;
  shred(session: string): Promise<void>;
}

// A separate database keeps replay's byte budget independent of event batches.
// Sequence watermarks and terminal markers deliberately outlive chunk expiry.
export async function openReplayOutbox(partition: string, factory: IDBFactory = indexedDB,
  budget = REPLAY_BUDGET_BYTES): Promise<ReplayOutbox> {
  const opened = Promise.withResolvers<IDBDatabase>();
  const req = factory.open("turmeric-replay", 1);
  req.onupgradeneeded = () => {
    req.result.createObjectStore("chunks", { keyPath: "key" });
    req.result.createObjectStore("sessions", { keyPath: "key" });
  };
  req.onsuccess = () => opened.resolve(req.result);
  req.onerror = () => opened.reject(req.error);
  const db = await opened.promise;
  const key = (id: string) => JSON.stringify([partition, id]);
  function transaction<T>(run: (chunks: IDBObjectStore, sessions: IDBObjectStore, result: (v: T) => void) => void): Promise<T> {
    const { promise, resolve, reject } = Promise.withResolvers<T>();
    const tx = db.transaction(["chunks", "sessions"], "readwrite");
    let value: T;
    tx.oncomplete = () => resolve(value);
    tx.onerror = tx.onabort = () => reject(tx.error);
    run(tx.objectStore("chunks"), tx.objectStore("sessions"), v => { value = v; });
    return promise;
  }
  return {
    allocate(session) {
      return transaction((_, sessions, result) => {
        const req = sessions.get(key(session));
        req.onsuccess = () => {
          const state: State = req.result ?? { key: key(session), partition, next: 0, shredded: false };
          if (state.shredded) { result(null); return; }
          result(state.next++);
          sessions.put(state);
        };
      });
    },
    save(entry) {
      return transaction((chunks, sessions, result) => {
        const state = sessions.get(key(entry.chunk.session_id));
        state.onsuccess = () => {
          if (state.result?.shredded) { result(undefined); return; }
          const req = chunks.getAll();
          req.onsuccess = () => {
            const entries: Entry[] = req.result.filter((e: Entry) => e.key !== key(entry.chunk.chunk_id));
            const next: Entry = { ...entry, key: key(entry.chunk.chunk_id), partition,
              bytes: new TextEncoder().encode(JSON.stringify(entry.chunk)).length };
            entries.push(next);
            entries.sort((a, b) => a.createdAt - b.createdAt);
            let bytes = entries.reduce((sum, e) => sum + e.bytes, 0);
            for (const e of entries) {
              if (Date.now() - e.createdAt > MAX_AGE_MS || bytes > budget) {
                chunks.delete(e.key); bytes -= e.bytes;
              } else if (e === next) chunks.put(next);
            }
            result(undefined);
          };
        };
      });
    },
    pending(now = Date.now()) {
      return transaction((chunks, _, result) => {
        const req = chunks.getAll();
        req.onsuccess = () => {
          const entries: Entry[] = req.result;
          for (const e of entries) if (now - e.createdAt > MAX_AGE_MS) chunks.delete(e.key);
          result(entries.filter(e => e.partition === partition && now - e.createdAt <= MAX_AGE_MS)
            .sort((a, b) => a.createdAt - b.createdAt || a.chunk.seq - b.chunk.seq)
            .map(({ chunk, attempt, createdAt }) => ({ chunk, attempt, createdAt })));
        };
      });
    },
    remove(id) { return transaction((chunks, _, result) => { chunks.delete(key(id)); result(undefined); }); },
    shred(session) {
      return transaction((chunks, sessions, result) => {
        sessions.put({ key: key(session), partition, next: 0, shredded: true } satisfies State);
        const req = chunks.getAll();
        req.onsuccess = () => {
          for (const e of req.result as Entry[]) {
            if (e.partition === partition && e.chunk.session_id === session) chunks.delete(e.key);
          }
          result(undefined);
        };
      });
    },
  };
}
