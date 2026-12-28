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
  // Atomically removes oldBatchId (if not null) and saves batches in order.
  // Writes nothing and resolves false when oldBatchId is already gone.
  replaceAll(oldBatchId: string | null, batches: Batch[], now?: number): Promise<boolean>;
  scoped(partition: string): Outbox;
}

const UNSCOPED = "";

// Persists each batch before its first send so a page that closes mid-flight
// still delivers it on the next load. The factory is a parameter so tests can
// supply an in-memory IndexedDB. `createdAt` survives re-saves, so the 24 h
// expiry counts from first capture, not from the latest attempt.
export async function openOutbox(factory: IDBFactory = indexedDB): Promise<Outbox> {
  const db = await open(factory);
  return view({
    all: async () => (await transact<Entry[]>(db, "readonly", (store) => store.getAll())) ?? [],
    remove: async (batchId) => void await transact(db, "readwrite", (store) => store.delete(batchId)),
    // One transaction: the writes are queued from the read's own callback.
    write: async (plan) => {
      let written = false;
      await transact(db, "readwrite", (store) => {
        const read = store.getAll();
        read.addEventListener("success", () => {
          written = plan(read.result, (e) => store.put(e), (id) => store.delete(id));
        });
        return read;
      });
      return written;
    },
  });
}

// In-memory outbox implementation for cookieless mode or environments without
// persistent storage. No IndexedDB or localStorage access.
export function createMemoryOutbox(): Outbox {
  const entries = new Map<string, Entry>();
  return view({
    all: async () => [...entries.values()],
    remove: async (batchId) => void entries.delete(batchId),
    write: async (plan) => plan([...entries.values()],
      (e) => entries.set(e.batch.batch_id, e), (id) => entries.delete(id)),
  });
}

// What the two outboxes differ in: where the entries live.
interface Storage extends Pick<Outbox, "remove"> {
  all(): Promise<Entry[]>;
  // Runs plan against the current entries and applies its writes atomically.
  write(plan: (
    entries: Entry[],
    put: (entry: Entry) => void,
    drop: (batchId: string) => void,
  ) => boolean): Promise<boolean>;
}

// A scoped view saves into and replays only its own partition. The partition
// bounds replay, so a batch is only ever sent under the destination it was
// captured for. The 200-batch bound is shared across partitions.
function view(storage: Storage, partition = UNSCOPED): Outbox {
  const replaceAll: Outbox["replaceAll"] = (oldBatchId, batches, now = Date.now()) =>
    storage.write((entries, put, drop) => {
      const next = new Map(entries.map((e) => [e.batch.batch_id, e]));
      if (oldBatchId !== null) {
        if (!next.delete(oldBatchId)) return false;
        drop(oldBatchId);
      }
      batches.forEach((batch, index) => {
        const entry = { batch, createdAt: next.get(batch.batch_id)?.createdAt ?? now + index, partition };
        next.set(batch.batch_id, entry);
        put(entry);
      });
      // Evict the oldest entries beyond the bound.
      [...next.values()]
        .sort((a, b) => a.createdAt - b.createdAt)
        .slice(0, -MAX_BATCHES)
        .forEach((e) => drop(e.batch.batch_id));
      return true;
    });
  return {
    async save(batch, now) {
      await replaceAll(null, [batch], now);
    },
    replaceAll,
    remove: storage.remove,
    async pending(now = Date.now()) {
      return (await storage.all())
        .filter((e) => e.partition === partition && now - e.createdAt <= MAX_AGE_MS)
        .sort((a, b) => a.createdAt - b.createdAt)
        .map((e) => e.batch);
    },
    scoped: (next) => view(storage, next),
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
