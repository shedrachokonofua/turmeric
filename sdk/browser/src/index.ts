import { createCapture, type BeforeSend, type PageContext, type RateLimit } from "./capture.ts";
import { createDelivery } from "./delivery.ts";
import { anonymousDistinctId, normalizeIdentifyId, uuidv7, DISTINCT_ID_KEY } from "./identity.ts";
import { openOutbox, type Outbox } from "./outbox.ts";
import { endSession, touchSession } from "./session.ts";
import { createTransport, type FetchLike } from "./transport.ts";
import type { Event } from "./wire.gen.ts";

export interface TurmericOptions {
  token: string;
  ingestUrl: string;
  release?: string;
  before_send?: BeforeSend;
  flushIntervalMs?: number;
  rateLimit?: RateLimit;
  outbox: Outbox;
  fetch?: FetchLike;
  page?: () => PageContext;
  gzip?: boolean;
  setInterval?: (run: () => void, ms: number) => unknown;
}

export interface Turmeric {
  capture(event: string, properties?: Record<string, unknown>): void;
  identify(distinctId: unknown, properties?: Record<string, unknown>): void;
  reset(): void;
  flush(): Promise<void>;
  getSessionId(): string;
  getDistinctId(): string;
}

const DEFAULT_RATE_LIMIT: RateLimit = { perSecond: 10, burst: 100 };
const DEFAULT_FLUSH_INTERVAL_MS = 3000;

export async function createTurmeric(opts: TurmericOptions): Promise<Turmeric> {
  const transport = createTransport({
    ingestUrl: opts.ingestUrl,
    token: opts.token,
    outbox: opts.outbox,
    fetch: opts.fetch,
    gzip: opts.gzip ?? true,
  });
  const delivery = createDelivery(transport);
  const schedule = opts.setInterval ?? ((run, ms) => setInterval(run, ms));
  schedule(() => void delivery.flush(), opts.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS);
  const page = opts.page ?? defaultPage;
  const capture = createCapture({
    distinctId: () => anonymousDistinctId(),
    sessionId: () => touchSession().id,
    release: opts.release,
    beforeSend: opts.before_send,
    rateLimit: opts.rateLimit ?? DEFAULT_RATE_LIMIT,
    push: (event: Event) => delivery.push(event),
    clock: () => Date.now(),
    uuid: () => uuidv7(),
    page,
  });

  await transport.replay();

  return {
    capture(event, properties = {}) {
      capture.enqueue(event, properties);
    },
    identify(distinctId, properties = {}) {
      const id = normalizeIdentifyId(distinctId);
      if (id === null) {
        return;
      }
      capture.enqueue(
        "$identify",
        { ...properties, $anon_distinct_id: anonymousDistinctId() },
        { distinctId: id },
      );
    },
    reset() {
      localStorage.removeItem(DISTINCT_ID_KEY);
      endSession();
    },
    flush: delivery.flush,
    getSessionId: () => touchSession().id,
    getDistinctId: () => anonymousDistinctId(),
  };
}

function defaultPage(): PageContext {
  return {
    url: location.href,
    referrer: document.referrer,
    title: document.title,
    viewportWidth: innerWidth,
    viewportHeight: innerHeight,
    screenWidth: screen.width,
    screenHeight: screen.height,
  };
}

