import type { Batch } from "./wire.gen.ts";

export const MAX_BATCHES = 200;
export const MAX_AGE_MS = 24 * 60 * 60 * 1000;

const DB_NAME = "turmeric";
const STORE = "outbox";
const DB_VERSION = 1;

interface Entry {
  batch: Batch;
  createdAt: number;
  partition: string;
}

export interface Outbox {
  save(batch: Batch, now?: number): Promise<void>;
  remove(batchId: string): Promise<void>;
  pending(now?: number): Promise<Batch[]>;
  scoped(partition: string): Outbox;
}

const UNSCOPED = "";

// Persists each batch before its first send so a page that closes mid-flight
// still delivers it on the next load. The factory is a parameter so tests can
// supply an in-memory IndexedDB. `createdAt` survives re-saves, so the 24 h
// expiry counts from first capture, not from the latest attempt.
export async function openOutbox(factory: IDBFactory = indexedDB): Promise<Outbox> {
  const db = await open(factory);
  return bind(db, UNSCOPED);
}

// In-memory outbox implementation for cookieless mode or environments without
// persistent storage. No IndexedDB or localStorage access.
export function createMemoryOutbox(): Outbox {
  const store = new Map<string, Entry>();

  function bindMemory(partition: string): Outbox {
    return {
      async save(batch, now = Date.now()) {
        const existing = store.get(batch.batch_id);
        store.set(batch.batch_id, {
          batch,
          createdAt: existing?.createdAt ?? now,
          partition,
        });
        if (store.size > MAX_BATCHES) {
          const oldest = [...store.values()].sort((a, b) => a.createdAt - b.createdAt);
          for (const e of oldest.slice(0, store.size - MAX_BATCHES)) {
            store.delete(e.batch.batch_id);
          }
        }
      },
      async remove(batchId) {
        store.delete(batchId);
      },
      async pending(now = Date.now()) {
        return [...store.values()]
          .filter((e) => e.partition === partition && now - e.createdAt <= MAX_AGE_MS)
          .sort((a, b) => a.createdAt - b.createdAt)
          .map((e) => e.batch);
      },
      scoped: (next) => bindMemory(next),
    };
  }

  return bindMemory(UNSCOPED);
}

// A scoped view saves into and replays only its own partition. The partition
// bounds replay, so a batch is only ever sent under the destination it was
// captured for. The 200-batch bound is shared across partitions.
function bind(db: IDBDatabase, partition: string): Outbox {
  return {
    async save(batch, now = Date.now()) {
      const existing = await readEntry(db, batch.batch_id);
      await write(db, { batch, createdAt: existing?.createdAt ?? now, partition });
      await evictOverflow(db);
    },
    async remove(batchId) {
      await transact(db, "readwrite", (store) => store.delete(batchId));
    },
    async pending(now = Date.now()) {
      const entries = await readAll(db);
      return entries
        .filter((e) => e.partition === partition && now - e.createdAt <= MAX_AGE_MS)
        .sort((a, b) => a.createdAt - b.createdAt)
        .map((e) => e.batch);
    },
    scoped: (next) => bind(db, next),
  };
}

// The key is the batch's own batch_id (keyPath), so writes pass no explicit key.
function open(factory: IDBFactory): Promise<IDBDatabase> {
  const { promise, resolve, reject } = Promise.withResolvers<IDBDatabase>();
  const req = factory.open(DB_NAME, DB_VERSION);
  req.onupgradeneeded = () => {
    req.result.createObjectStore(STORE, { keyPath: "batch.batch_id" });
  };
  req.onsuccess = () => resolve(req.result);
  req.onerror = () => reject(req.error);
  return promise;
}

// Resolves only after the transaction commits, so a resolved save is durable
// even if the page is torn down immediately afterwards.
function transact<T>(
  db: IDBDatabase,
  mode: IDBTransactionMode,
  op: (store: IDBObjectStore) => IDBRequest<T>,
): Promise<T | undefined> {
  const { promise, resolve, reject } = Promise.withResolvers<T | undefined>();
  const tx = db.transaction(STORE, mode);
  let result: T | undefined;
  const req = op(tx.objectStore(STORE));
  req.onsuccess = () => {
    result = req.result;
  };
  tx.oncomplete = () => resolve(result);
  tx.onerror = () => reject(tx.error);
  tx.onabort = () => reject(tx.error);
  return promise;
}

async function readEntry(db: IDBDatabase, batchId: string): Promise<Entry | undefined> {
  return transact<Entry | undefined>(db, "readonly", (store) => store.get(batchId));
}

async function write(db: IDBDatabase, entry: Entry): Promise<void> {
  await transact(db, "readwrite", (store) => store.put(entry));
}

async function readAll(db: IDBDatabase): Promise<Entry[]> {
  return (await transact<Entry[]>(db, "readonly", (store) => store.getAll())) ?? [];
}

async function evictOverflow(db: IDBDatabase): Promise<void> {
  const entries = await readAll(db);
  if (entries.length <= MAX_BATCHES) {
    return;
  }
  const oldest = [...entries].sort((a, b) => a.createdAt - b.createdAt);
  for (const e of oldest.slice(0, entries.length - MAX_BATCHES)) {
    await transact(db, "readwrite", (store) => store.delete(e.batch.batch_id));
  }
}
