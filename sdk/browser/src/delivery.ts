import { uuidv7 } from "./identity.ts";
import { SDK_INFO } from "./sdk.ts";
import type { Transport } from "./transport.ts";
import type { Batch, Event } from "./wire.gen.ts";

export const MAX_EVENTS_PER_BATCH = 50;

export interface Delivery {
  push(event: Event): void;
  flush(): Promise<void>;
  flushOnUnload(): void;
}

// Events wait in memory until a flush cuts them into one batch. The batch_id is
// minted at cut time, so every batch has exactly one id for all of its retries.
export function createDelivery(transport: Transport, now: () => number = Date.now): Delivery {
  let pending: Event[] = [];

  function cut(): Batch | null {
    if (pending.length === 0) {
      return null;
    }
    const events = pending;
    pending = [];
    const at = now();
    return {
      batch_id: uuidv7(at),
      sent_at: new Date(at).toISOString(),
      attempt: 1,
      sdk: { ...SDK_INFO },
      events,
    };
  }

  async function flush(): Promise<void> {
    const batch = cut();
    if (batch !== null) {
      await transport.send(batch);
    }
  }

  return {
    push(event) {
      if (pending.length > 0 && pending[0]!.session_id !== event.session_id) {
        void flush();
      }
      pending.push(event);
      if (pending.length >= MAX_EVENTS_PER_BATCH) {
        void flush();
      }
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
