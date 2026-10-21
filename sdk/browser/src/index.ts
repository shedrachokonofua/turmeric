import { initAutocapture } from "./autocapture.ts";
import { createCapture, registerCapture, type BeforeSend, type PageContext, type RateLimit } from "./capture.ts";
import { createDelivery } from "./delivery.ts";
import {
  adoptInjectedDistinctId,
  anonymousDistinctId,
  clearStoredDistinctId,
  normalizeIdentifyId,
  uuidv7,
} from "./identity.ts";
import { initNavigation } from "./navigation.ts";
import { createMemoryOutbox, openOutbox, type Outbox } from "./outbox.ts";
import {
  activeStoredSession,
  advanceSession,
  currentSessionId,
  endSession,
  SESSION_KEY,
  touchSession,
  writeSidCookie,
  type Session,
} from "./session.ts";
import { createTokens, decodeClaims } from "./token.ts";
import { createTransport, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Event } from "./wire.gen.ts";

export interface TurmericOptions {
  token: string;
  ingestUrl: string;
  renewUrl?: string;
  sessionId?: string;
  distinctId?: string;
  cookieless?: boolean;
  sampleRate?: number;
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
  const clock = opts.clock ?? (() => Date.now());
  const claims = decodeClaims(opts.token);
  const outbox = (opts.outbox ?? (opts.cookieless ? createMemoryOutbox() : await openOutbox()))
    .scoped(destinationOf(opts.ingestUrl, opts.token));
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

  // Cookieless keeps identity/session/outbox in memory only: no localStorage,
  // IndexedDB, or cookie writes. Full mode adopts the injected session only when
  // no active stored one exists, and records it in the sid cookie on touch.
  const pinnedSessionId = opts.renewUrl ? null : claims?.session_id ?? null;
  let memory: Session | null = null;
  if (opts.cookieless) {
    const now = clock();
    memory = { id: opts.sessionId ?? claims?.session_id ?? uuidv7(now), startedAt: now, lastActivityAt: now };
  } else {
    if (opts.distinctId !== undefined) {
      adoptInjectedDistinctId(opts.distinctId);
    }
    if (opts.renewUrl) {
      const adoption = opts.sessionId !== undefined ? null : activeStoredSession(clock());
      const seeded = opts.sessionId ?? adoption?.id ?? claims?.session_id;
      if (seeded !== undefined && seeded !== adoption?.id) {
        const now = clock();
        localStorage.setItem(SESSION_KEY, JSON.stringify({ id: seeded, startedAt: now, lastActivityAt: now }));
        writeSidCookie(seeded);
      }
    }
  }

  let sessionId = pinnedSessionId ?? (memory !== null ? memory.id : currentSessionId(clock()));
  function observeSession(id: string): string {
    if (id !== sessionId) {
      void delivery.flush();
      sessionId = id;
      tokens.setSession(id);
    }
    return id;
  }
  function activeMemorySession(): string {
    memory = advanceSession(memory, clock());
    return memory!.id;
  }
  const recordActivity = () => observeSession(
    memory !== null
      ? activeMemorySession()
      : pinnedSessionId ?? touchSession(clock()).id,
  );
  const capture = createCapture({
    distinctId: () => (memory !== null ? memory!.id : anonymousDistinctId()),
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
    sampleRate: opts.sampleRate,
    peekSessionId: memory !== null ? () => memory!.id : undefined,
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
        { ...properties, $anon_distinct_id: memory !== null ? memory!.id : anonymousDistinctId() },
        { distinctId: id },
      );
    },
    reset() {
      if (memory !== null) {
        void delivery.flush();
        observeSession(activeMemorySession());
      } else {
        clearStoredDistinctId();
        if (pinnedSessionId === null) {
          void delivery.flush();
          endSession();
        }
      }
    },
    flush: delivery.flush,
    getSessionId: () => observeSession(memory !== null ? activeMemorySession() : pinnedSessionId ?? currentSessionId(clock())),
    getDistinctId: () => (memory !== null ? memory!.id : anonymousDistinctId()),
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

