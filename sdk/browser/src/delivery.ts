import { uuidv7 } from "./identity.ts";
import { SDK_INFO } from "./sdk.ts";
import type { Transport } from "./transport.ts";
import type { Batch, ErrorRecord, Event, NetworkRecord, VitalRecord } from "./wire.gen.ts";

// The cut bound counts records in every channel, not just events: diagnostics
// are bounded by the same memory rule, and an events-only session flushes at 50
// exactly as before.
export const MAX_EVENTS_PER_BATCH = 50;

export interface Delivery {
  push(event: Event): void;
  /** Internal producer entry point for network capture. */
  pushNetwork(record: NetworkRecord): void;
  /** Internal producer entry point for console and error capture. */
  pushError(record: ErrorRecord): void;
  /** Internal producer entry point for web-vitals capture. */
  pushVital(record: VitalRecord): void;
  flush(): Promise<void>;
  flushOnUnload(): void;
}

// Records wait in memory until a flush cuts them into one batch. A batch holds
// records of exactly one session across all channels: the first record of a
// different session flushes what is pending, whichever channel either record
// arrived on, so a diagnostics-only batch is cut on rotation too. The batch_id
// is minted at cut time, so every batch has exactly one id for all of its
// retries. Absent channel arrays stay absent, which the wire schema reads as
// empty.
interface Pending {
  session: string;
  events: Event[];
  network: NetworkRecord[];
  errors: ErrorRecord[];
  vitals: VitalRecord[];
}

export function createDelivery(transport: Transport, now: () => number = Date.now): Delivery {
  let pending: Pending | null = null;

  function cut(): Batch | null {
    if (pending === null) {
      return null;
    }
    const at = now();
    const source = pending;
    pending = null;
    const batch: Batch = {
      batch_id: uuidv7(at),
      sent_at: new Date(at).toISOString(),
      attempt: 1,
      sdk: { ...SDK_INFO },
      events: source.events,
    };
    if (source.network.length > 0) batch.network = source.network;
    if (source.errors.length > 0) batch.errors = source.errors;
    if (source.vitals.length > 0) batch.vitals = source.vitals;
    return batch;
  }

  async function flush(): Promise<void> {
    const batch = cut();
    if (batch !== null) {
      await transport.send(batch);
    }
  }

  // A session rotation flushes synchronously (async bodies run to the first
  // await), so the record being queued never joins the previous session's
  // batch.
  function accept(session: string, add: (p: Pending) => void): void {
    if (pending !== null && pending.session !== session) {
      void flush();
    }
    if (pending === null) {
      pending = { session, events: [], network: [], errors: [], vitals: [] };
    }
    add(pending);
    const records = pending.events.length + pending.network.length + pending.errors.length + pending.vitals.length;
    if (records >= MAX_EVENTS_PER_BATCH) {
      void flush();
    }
  }

  return {
    push(event) {
      accept(event.session_id, (p) => p.events.push(event));
    },
    pushNetwork(record) {
      accept(record.session_id, (p) => p.network.push(record));
    },
    pushError(record) {
      accept(record.session_id, (p) => p.errors.push(record));
    },
    pushVital(record) {
      accept(record.session_id, (p) => p.vitals.push(record));
    },
    flush,
    flushOnUnload() {
      const batch = cut();
      if (batch !== null) {
        transport.unload(batch);
      }
    },
  };
}
