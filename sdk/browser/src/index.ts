import { initAutocapture } from "./autocapture.ts";
import { createCapture, registerCapture, type BeforeSend, type PageContext, type RateLimit } from "./capture.ts";
import { createDelivery } from "./delivery.ts";
import { anonymousDistinctId, normalizeIdentifyId, uuidv7, DISTINCT_ID_KEY } from "./identity.ts";
import { initNavigation } from "./navigation.ts";
import { openOutbox, type Outbox } from "./outbox.ts";
import { currentSessionId, endSession, touchSession, SESSION_KEY } from "./session.ts";
import { createTokens, decodeClaims } from "./token.ts";
import { createTransport, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Event } from "./wire.gen.ts";

export interface TurmericOptions {
  token: string;
  ingestUrl: string;
  renewUrl?: string;
  sessionId?: string;
  origin?: string;
  release?: string;
  before_send?: BeforeSend;
  flushIntervalMs?: number;
  rateLimit?: Partial<RateLimit>;
  outbox?: Outbox;
  fetch?: FetchLike;
  page?: () => PageContext;
  gzip?: boolean;
  setInterval?: (run: () => void, ms: number) => unknown;
  lifecycle?: Lifecycle;
  sendBeacon?: (url: string, body: Blob) => boolean;
  schedule?: ScheduleRetry;
  clock?: () => number;
  autocapture?: boolean;
  navigation?: boolean;
}

export interface Lifecycle {
  on(name: "pagehide" | "pageshow" | "hidden" | "online", run: (e?: { persisted: boolean }) => void): void;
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

export async function init(opts: TurmericOptions): Promise<Turmeric> {
  const outbox = (opts.outbox ?? (await openOutbox())).scoped(destinationOf(opts.ingestUrl, opts.token));
  const clock = opts.clock ?? (() => Date.now());
  const claims = decodeClaims(opts.token);
  const pinnedSessionId = opts.renewUrl ? null : claims?.session_id ?? null;
  if (opts.renewUrl) {
    const initialSessionId = opts.sessionId ?? (localStorage.getItem(SESSION_KEY) === null ? claims?.session_id : undefined);
    if (initialSessionId !== undefined) {
      const now = clock();
      localStorage.setItem(SESSION_KEY, JSON.stringify({ id: initialSessionId, startedAt: now, lastActivityAt: now }));
    }
  }
  const tokens = createTokens({
    initial: opts.token,
    renewUrl: opts.renewUrl,
    fetch: opts.fetch,
    clock,
    schedule: opts.schedule,
  });
  const transport = createTransport({
    ingestUrl: opts.ingestUrl,
    token: opts.token,
    tokens,
    renewUrl: opts.renewUrl,
    origin: opts.origin,
    outbox,
    fetch: opts.fetch,
    sendBeacon: opts.sendBeacon,
    schedule: opts.schedule,
    gzip: opts.gzip ?? true,
  });
  const delivery = createDelivery(transport);
  const schedule = opts.setInterval ?? ((run, ms) => setInterval(run, ms));
  schedule(() => void delivery.flush(), opts.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS);
  const page = opts.page ?? defaultPage;
  let sessionId = pinnedSessionId ?? currentSessionId(clock());
  tokens.setSession(sessionId);
  function observeSession(id: string): string {
    if (id !== sessionId) {
      void delivery.flush();
      sessionId = id;
      tokens.setSession(id);
    }
    return id;
  }
  const recordActivity = () => observeSession(pinnedSessionId ?? touchSession(clock()).id);
  const capture = createCapture({
    distinctId: () => anonymousDistinctId(),
    sessionId: recordActivity,
    release: opts.release,
    beforeSend: opts.before_send,
    rateLimit: {
      perSecond: opts.rateLimit?.perSecond ?? DEFAULT_RATE_LIMIT.perSecond,
      burst: opts.rateLimit?.burst ?? DEFAULT_RATE_LIMIT.burst,
    },
    push: (event: Event) => delivery.push(event),
    clock,
    uuid: () => uuidv7(),
    page,
  });

  registerCapture(capture);
  await transport.replay();

  if (opts.autocapture ?? true) {
    initAutocapture({
      enqueue: capture.enqueue,
      touchSession: () => void recordActivity(),
    });
  }
  if (opts.navigation ?? true) {
    initNavigation({
      enqueue: (name, properties) => {
        capture.enqueue(name, properties, {
          pageUrl: properties.$current_url ? String(properties.$current_url) : undefined,
        });
      },
      touchSession: () => void recordActivity(),
    });
  }

  const lifecycle = opts.lifecycle ?? defaultLifecycle;
  lifecycle.on("pagehide", () => delivery.flushOnUnload());
  lifecycle.on("hidden", () => delivery.flushOnUnload());
  lifecycle.on("online", () => void transport.replay());
  lifecycle.on("pageshow", (e) => {
    if (e?.persisted) {
      recordActivity();
    }
  });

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
      if (pinnedSessionId === null) {
        void delivery.flush();
        endSession();
      }
    },
    flush: delivery.flush,
    getSessionId: () => observeSession(pinnedSessionId ?? currentSessionId(clock())),
    getDistinctId: () => anonymousDistinctId(),
  };
}

const defaultLifecycle: Lifecycle = {
  on(name, run) {
    if (name === "hidden") {
      document.addEventListener("visibilitychange", () => {
        if (document.visibilityState === "hidden") {
          run();
        }
      });
      return;
    }
    addEventListener(name, (e) => run(e as unknown as { persisted: boolean }));
  },
};

// The partition is the ingest endpoint plus the project claim. The token itself is
// never the key: it is a credential and it rotates. The claim is read without
// checking the signature, which is safe because it only selects a local partition;
// ingest still verifies every request.
function destinationOf(ingestUrl: string, token: string): string {
  return JSON.stringify([ingestUrl, projectClaim(token)]);
}

function projectClaim(token: string): string | null {
  const payload = token.split(".")[1];
  if (payload === undefined) {
    return null;
  }
  try {
    const claims: unknown = JSON.parse(atob(payload.replace(/-/g, "+").replace(/_/g, "/")));
    if (typeof claims !== "object" || claims === null || !("project" in claims)) {
      return null;
    }
    return typeof claims.project === "string" ? claims.project : null;
  } catch {
    return null;
  }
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

