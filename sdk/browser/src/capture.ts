import {interaction} from "./interaction.ts";
import { redactText, redactUrl } from "./redact.ts";
import { isSessionSampled } from "./sampling.ts";
import { SDK_INFO } from "./sdk.ts";
import type { Event, EventProperties } from "./wire.gen.ts";

export interface PageContext {
  url: string;
  referrer: string;
  title: string;
  viewportWidth: number;
  viewportHeight: number;
  screenWidth: number;
  screenHeight: number;
}

export interface RateLimit {
  perSecond: number;
  burst: number;
}

export type BeforeSend = (event: Event) => Event | null;

export interface CaptureOptions {
  distinctId: () => string;
  sessionId: () => string;
  release: string | undefined;
  beforeSend: BeforeSend | undefined;
  rateLimit: RateLimit;
  push: (event: Event) => void;
  clock: () => number;
  uuid: () => string;
  page: () => PageContext;
  sampleRate?: number;
  // Read-only view of the current session for the sampling gate, so deciding
  // whether to drop never advances or mints a session. Defaults to sessionId.
  peekSessionId?: () => string;
}

export interface Capture {
  enqueue(
    eventName: string,
    properties: Record<string, unknown>,
    options?: { distinctId?: string; pageUrl?: string; touchSession?: boolean },
  ): void;
  droppedByRateLimit(): number;
}

// Order matters: the rate cap runs first so a flood is cheap to discard,
// sampling drops before the session is touched so unsampled sessions mint no
// activity, and before_send runs before queueing so it can drop or rewrite.
export function createCapture(opts: CaptureOptions): Capture {
  const bucket = createTokenBucket(opts.rateLimit, opts.clock);
  let dropped = 0;

  return {
    enqueue(eventName, properties, options = {}) {
      if (!bucket.take()) {
        dropped += 1;
        return;
      }
      if (opts.sampleRate !== undefined) {
        const id = opts.peekSessionId ? opts.peekSessionId() : opts.sessionId();
        if (!isSessionSampled(id, opts.sampleRate)) {
          return;
        }
      }
      // Timer-derived signals must not keep a session alive. Reading the id
      // may still start one when none exists, because every event carries one.
      const sessionId = options.touchSession === false && opts.peekSessionId
        ? opts.peekSessionId()
        : opts.sessionId();
      const event = buildEvent(opts, sessionId, eventName, properties, options.distinctId, options.pageUrl);
      const final = opts.beforeSend ? opts.beforeSend(event) : event;
      if (final !== null) {
        opts.push(final);
      }
    },
    droppedByRateLimit: () => dropped,
  };
}

let registered: Capture | null = null;

// Called by init so the module-level enqueue delivers through the configured pipeline.
export function registerCapture(capture: Capture): void {
  registered = capture;
}

// The integration entry point for code that runs after init. Calling it before
// init is a programming error, so it throws instead of dropping the event.
export function enqueue(
  eventName: string,
  properties: Record<string, unknown>,
  options?: { distinctId?: string; pageUrl?: string; touchSession?: boolean },
): void {
  if (registered === null) {
    throw new Error("enqueue called before init");
  }
  registered.enqueue(eventName, properties, options);
}

function buildEvent(
  opts: CaptureOptions,
  sessionId: string,
  eventName: string,
  properties: Record<string, unknown>,
  distinctId: string | undefined,
  pageUrlOverride?: string,
): Event {
  const page = opts.page();
  const pageUrl = pageUrlOverride ?? page.url;
  const url = new URL(pageUrl);
  const defaults: EventProperties = {
    $lib: SDK_INFO.name,
    $lib_version: SDK_INFO.version,
    $release: opts.release,
    $host: url.host,
    $title: redactText(page.title),
    $viewport_width: page.viewportWidth,
    $viewport_height: page.viewportHeight,
    $screen_width: page.screenWidth,
    $screen_height: page.screenHeight,
  };
  return {
    uuid: opts.uuid(),
    event: eventName,
    ts: new Date(opts.clock()).toISOString(),
    distinct_id: distinctId ?? opts.distinctId(),
    session_id: sessionId,
    properties: {
      ...defaults, ...interaction(),
      ...properties,
      $current_url: redactUrl(pageUrl),
      $referrer: redactUrl(page.referrer),
      $pathname: redactUrl(url.pathname),
    },
  };
}

export interface TokenBucket {
  take(): boolean;
}

// A bucket holding `burst` tokens and refilling at `perSecond`, shared by the
// event gate and the diagnostics gates (one bucket per channel, so a flood in
// one channel cannot eat another's budget). Dropping rather than queueing an
// excess record keeps a runaway loop from growing memory or the outbox.
export function createTokenBucket(limit: RateLimit, clock: () => number): TokenBucket {
  let tokens = limit.burst;
  let last = clock();
  return {
    take(): boolean {
      const now = clock();
      tokens = Math.min(limit.burst, tokens + ((now - last) / 1000) * limit.perSecond);
      last = now;
      if (tokens < 1) {
        return false;
      }
      tokens -= 1;
      return true;
    },
  };
}
