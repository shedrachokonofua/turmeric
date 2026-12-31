import {trackInteractions} from "./interaction.ts";
import { initAutocapture } from "./autocapture.ts";
import { createCapture, registerCapture, type BeforeSend, type Capture, type PageContext, type RateLimit } from "./capture.ts";
import { createDelivery } from "./delivery.ts";
import { createDiagnostics, enqueueError, enqueueVital, registerDiagnostics, type BeforeSendError, type BeforeSendNetwork, type BeforeSendVital } from "./diagnostics.ts";
import { flushErrorCapture, initErrorCapture } from "./errors.ts";
import {
  adoptInjectedDistinctId,
  anonymousDistinctId,
  clearStoredDistinctId,
  normalizeIdentifyId,
  uuidv7,
  uuidv7Timestamp,
} from "./identity.ts";
import { resolveFeatures, type EffectiveFeatures } from "./features.ts";
import { initNavigation, initNavigationFacts } from "./navigation.ts";
import { initNetwork } from "./network.ts";
import { isSessionSampled } from "./sampling.ts";
import { parseTraceparent } from "./trace.ts";
import { createMemoryOutbox, openOutbox, type Outbox } from "./outbox.ts";
import {
  activeStoredSession,
  advanceSession,
  currentSessionId,
  endSession,
  sessionActive,
  sessionExpiresAt,
  SESSION_KEY,
  touchSession,
  writeSidCookie,
  type Session,
} from "./session.ts";
import { createTokens, decodeClaims } from "./token.ts";
import { createTransport, type FetchLike, type ScheduleRetry } from "./transport.ts";
import type { Event, VitalRecord } from "./wire.gen.ts";
import { loadAsset } from "./load.ts";
import type { CanvasRegion, Recorder, RecorderOptions } from "./recorder.ts";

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
  // Typed per-channel hooks for diagnostic records. They never see Events and
  // before_send never sees diagnostics: each callback receives its own record
  // type after the client redaction floor, and returns null to drop it or a
  // record to replace it. Contract documented on the types in diagnostics.ts.
  before_send_network?: BeforeSendNetwork;
  redact_network?: BeforeSendNetwork;
  traceOrigins?: string[];
  before_send_errors?: BeforeSendError;
  before_send_vitals?: BeforeSendVital;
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
  features?: Partial<EffectiveFeatures>;
  maskAllText?: boolean;
  maskCanvasRegions?: (canvas: HTMLCanvasElement) => CanvasRegion[] | null;
}

export interface Lifecycle {
  on(name: "pagehide" | "pageshow" | "hidden" | "online", run: (e?: { persisted: boolean }) => void): void;
}

export interface Turmeric {
  outcome(name:string, properties:{ok:boolean;[key:string]:unknown}):void;
  capture(event: string, properties?: Record<string, unknown>): void;
  identify(distinctId: unknown, properties?: Record<string, unknown>): void;
  reset(): void;
  flush(): Promise<void>;
  getSessionId(): string;
  getDistinctId(): string;
}

const DEFAULT_RATE_LIMIT: RateLimit = { perSecond: 10, burst: 100 };
const DEFAULT_FLUSH_INTERVAL_MS = 3000;
let recorderGeneration = 0;
let stopRecorder: (() => void) | undefined;

export function init(opts: TurmericOptions): Promise<Turmeric> {
  const generation = ++recorderGeneration;
  stopRecorder?.();
  const created = startInit(opts, generation);
  Reflect.set(globalThis, INIT_KEY, created);
  created.catch(() => {
    if (recordedInit() === created) {
      Reflect.deleteProperty(globalThis, INIT_KEY);
    }
  });
  return created;
}

// The record lets the IIFE auto-bootstrap see that this page already started an
// instance, whichever entry point started it. It sits on globalThis under a
// shared symbol so a bundled copy of the SDK and the IIFE agree on it.
const INIT_KEY = Symbol.for("turmeric.init");

export function recordedInit(): Promise<Turmeric> | undefined {
  return Reflect.get(globalThis, INIT_KEY);
}
async function startInit(opts: TurmericOptions, generation: number): Promise<Turmeric> {
  const features = resolveFeatures(opts.features, opts.autocapture, opts.navigation);
  const clock = opts.clock ?? (() => Date.now());
  const claims = decodeClaims(opts.token);
  const cookieless = opts.cookieless === true;
  const outbox = (opts.outbox ?? (cookieless ? createMemoryOutbox() : await openOutbox()))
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
  schedule(() => { flushErrorCapture(); void delivery.flush(); }, opts.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS);
  const page = opts.page ?? defaultPage;

  // A readable token without renewal pins its session in full mode. Cookieless
  // never pins: its session rotates on idle and lives only in memory.
  const pinnedSessionId = !cookieless && !opts.renewUrl ? claims?.session_id ?? null : null;
  let memory: Session | null = null;
  if (cookieless) {
    const now = clock();
    memory = { id: opts.sessionId ?? claims?.session_id ?? uuidv7(now), startedAt: now, lastActivityAt: now };
  }
  if (!cookieless) {
    if (opts.distinctId !== undefined) {
      adoptInjectedDistinctId(opts.distinctId);
    }
    if (opts.renewUrl) {
      const adopted = opts.sessionId === undefined ? activeStoredSession(clock()) : null;
      const seeded = opts.sessionId ?? adopted?.id ?? claims?.session_id;
      if (seeded !== undefined && seeded !== adopted?.id) {
        const now = clock();
        localStorage.setItem(SESSION_KEY, JSON.stringify({ id: seeded, startedAt: uuidv7Timestamp(seeded) ?? now, lastActivityAt: now }));
        writeSidCookie(seeded);
      }
    }
  }

  // Reading a session never counts as activity, so an idle session still rolls
  // over after being read. Only recording activity advances the session.
  function sessionId(record: boolean): string {
    if (pinnedSessionId !== null) return pinnedSessionId;
    const now = clock();
    if (memory === null) return record ? touchSession(now).id : currentSessionId(now);
    if (record || !sessionActive(memory, now)) memory = advanceSession(memory, now);
    return memory.id;
  }
  const distinctId = () => (cookieless ? sessionId(false) : anonymousDistinctId());

  let lastAct = clock();
  const activeCap = () => document.visibilityState !== "hidden" && clock() - lastAct < 3e5;

  let activeId = sessionId(false);
  let recorder: Recorder | undefined;
  let activateReplay: (() => void) | undefined;
  tokens.setSession(activeId);
  let observedSession = activeStoredSession(clock());
  const vitalIdentities = [{ at: -Infinity, session_id: activeId, distinct_id: distinctId() }];
  function observeSession(id: string): string {
    if (id !== activeId) {
      lastAct = clock();
      activeId = id;
      tokens.setSession(id);
      const now = clock();
      const at = observedSession !== null && !sessionActive(observedSession, now)
        ? sessionExpiresAt(observedSession) : now;
      vitalIdentities.push({ at, session_id: id, distinct_id: distinctId() });
      recorder?.session(id);
      activateReplay?.();
    }
    observedSession = activeStoredSession(clock());
    return id;
  }
  const recordActivity = () => {
    lastAct = clock();
    return observeSession(sessionId(true));
  };
  const capture = createCapture({
    distinctId,
    sessionId: recordActivity,
    peekSessionId: () => sessionId(false),
    sampleRate: opts.sampleRate,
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

  // The diagnostics gate runs the same order as the event gate and shares the
  // rate-limit configuration, one bucket per channel.
  const diagnostics = createDiagnostics({
    sampleRate: opts.sampleRate,
    peekSessionId: () => sessionId(false),
    rateLimit: {
      perSecond: opts.rateLimit?.perSecond ?? DEFAULT_RATE_LIMIT.perSecond,
      burst: opts.rateLimit?.burst ?? DEFAULT_RATE_LIMIT.burst,
    },
    clock,
    beforeSendNetwork(record) {
      const redacted = opts.redact_network ? opts.redact_network(record) : record;
      return redacted === null ? null : opts.before_send_network ? opts.before_send_network(redacted) : redacted;
    },
    beforeSendErrors: opts.before_send_errors,
    beforeSendVitals: opts.before_send_vitals,
    pushNetwork: delivery.pushNetwork,
    pushError: delivery.pushError,
    pushVital: delivery.pushVital,
  });

  if(!cookieless && features.autocapture)trackInteractions();
  const reported=new Set<string>();
  let coverageSession=activeId;
  function coverage(reason:string){
    if(coverageSession!==activeId){coverageSession=activeId;reported.clear()}
    if(!reported.has(reason)){reported.add(reason);capture.enqueue("$coverage",{reason},{touchSession:false})}
  }
  registerCapture(capture);
  registerDiagnostics(diagnostics);
  await transport.replay();
  initErrorCapture(!cookieless && (features.console || features.errors) ? {
    console: features.console,
    errors: features.errors,
    // Reads only: a background console call or rejection must not count as
    // user activity and roll the session.
    identity: () => ({ session_id: sessionId(false), distinct_id: distinctId() }),
    release: opts.release ?? "",
    capped:()=>coverage("errors_rate_capped"),enqueue: enqueueError,
    clock,
    uuid: () => uuidv7(clock()),
  } : null);
  // Optional chunks resolve from the SDK script location. A load failure leaves
  // event capture and flush installed.
  if (features.vitals && !cookieless) {
    void loadAsset("vitals").then(loaded => {
      const install = exportOf<(options: {
        profiling: boolean;
        identity: () => { session_id: string; distinct_id: string };
        identityAt: (timestamp: number) => { session_id: string; distinct_id: string; at: number };
        enqueue: (record: VitalRecord) => void;
        clock: () => number;
        uuid: () => string;
        maskAllText: boolean;
        release: string;
      }) => unknown>(loaded, "installVitals");
      install?.({
        profiling: features.profiling,
        // Reads only: a background vital or profile must not count as activity.
        identity: () => ({ session_id: sessionId(false), distinct_id: distinctId() }),
        identityAt: (timestamp) => {
          observeSession(sessionId(false));
          for (let i = vitalIdentities.length - 1; i >= 0; i--) {
            const identity = vitalIdentities[i]!;
            if (identity.at <= timestamp) return identity;
          }
          return vitalIdentities[0]!;
        },
        enqueue: enqueueVital,
        clock,
        uuid: () => uuidv7(clock()),
        maskAllText: opts.maskAllText === true,
        release: opts.release ?? "",
      });
    }).catch(() => {});
  } else {
    Reflect.set(globalThis, Symbol.for("turmeric.vitals.stop"), true);
  }

  const replayActive = () => generation === recorderGeneration && features.replay && !cookieless;
  let replayPending = false;
  activateReplay = () => {
    if (recorder || replayPending || !replayActive() || !isSessionSampled(sessionId(false), opts.sampleRate ?? 1)) return;
    replayPending = true;
    const run = () => {
      if (!replayActive() || !isSessionSampled(sessionId(false), opts.sampleRate ?? 1)) { replayPending = false; return; }
      void loadAsset("recorder").then(async loaded => {
        if (!replayActive() || !isSessionSampled(sessionId(false), opts.sampleRate ?? 1)) return;
        const install = exportOf<(options: RecorderOptions) => Promise<Recorder | undefined>>(loaded, "installRecorder");
        if (!install) throw new Error("recorder did not install");
        recorder = await install({
          onChunkLost: loss => capture.enqueue("$replay_chunk_lost", loss, { touchSession: false }),
          onChunkUnsettled: unsettled => capture.enqueue("$replay_chunk_unsettled", unsettled, { touchSession: false }),
          onBlocked: blocked => capture.enqueue("$replay_blocked", blocked, { touchSession: false }),
          partition: destinationOf(opts.ingestUrl, opts.token), tokens, ingestUrl: opts.ingestUrl,
          origin: opts.origin, fetch: opts.fetch, sendBeacon: opts.sendBeacon, schedule: opts.schedule,
          session: () => observeSession(sessionId(false)),
          sampled: () => isSessionSampled(sessionId(false), opts.sampleRate ?? 1),
          active: replayActive,
          shouldRecord: ()=>{const on=activeCap();if(!on)coverage("idle_paused");return on;},
          maskAllText: opts.maskAllText === true,
          canvas: features.canvas, maskRegions: opts.maskCanvasRegions,
        });
        if (!replayActive()) recorder?.stop();
      }).catch(() => { if (replayActive()) capture.enqueue("$replay_blocked", {}); })
        .finally(() => { replayPending = false; });
    };
    if (typeof requestIdleCallback === "function") {
      const idle = requestIdleCallback(run);
      stopRecorder = () => { cancelIdleCallback(idle); recorder?.stop(); };
    } else {
      const idle = setTimeout(run, 0);
      stopRecorder = () => { clearTimeout(idle); recorder?.stop(); };
    }
  };
  activateReplay();

  const frustrationStop = Symbol.for("turmeric.frustration.stop");
  (Reflect.get(globalThis, frustrationStop) as (() => void) | undefined)?.();
  const navigationFactsStop = Symbol.for("turmeric.navigation.facts.stop");
  (Reflect.get(globalThis, navigationFactsStop) as (() => void) | undefined)?.();
  if (features.frustration && !cookieless) {
    await loadAsset("frustration").then(loaded => {
      const install = exportOf<(options: { enqueue: Capture["enqueue"]; maskAllText: boolean }) => unknown>(loaded, "installFrustration");
      install?.({ enqueue: capture.enqueue, maskAllText: opts.maskAllText === true });
    }).catch(() => {});
    // Suppression needs URL-change facts even when pageview/pageleave is off.
    if (!features.navigation) {
      Reflect.set(globalThis, navigationFactsStop, initNavigationFacts());
    }
  }

  initNetwork(features.network && !cookieless ? {
    lifecycle:(channel,state)=>capture.enqueue("$stream",{channel,state},{touchSession:false}),bodies: features.networkBodies,
    sampled: () => isSessionSampled(sessionId(false), opts.sampleRate ?? 1),
    // Reads only: background polling fetches must never extend an idle session.
    identity: () => ({ session_id: sessionId(false), distinct_id: distinctId() }),
    enqueue: r => {
      if(r.request_body?.truncated||r.response_body?.truncated)coverage("network_body_truncated");
      if (clock() - lastAct <= 18e5 && (activeCap() || (r.status ?? 0) >= 400 || r.error)) diagnostics.enqueueNetwork(r);
    },
    ownUrls: [`${opts.ingestUrl}/_turmeric/e`, `${opts.ingestUrl}/_turmeric/r`, opts.renewUrl ?? "/_turmeric/renew"],
    traceOrigins: opts.traceOrigins,
    clock,
  } : null);
  if (features.autocapture) {
    initAutocapture({
      enqueue: capture.enqueue,
      touchSession: () => void recordActivity(),
      maskAllText: opts.maskAllText === true,
    });
  }
  if (features.navigation) {
    let firstPageview = true;
    initNavigation({
      enqueue: (name, properties) => {
        if (name === "$pageview" && firstPageview) {
          firstPageview = false;
          const trace = parseTraceparent(document.querySelector('meta[name="traceparent"]')?.getAttribute("content") ?? null);
          if (trace) properties = { ...properties, $trace_id: trace.trace_id, $span_id: trace.span_id };
        }
        capture.enqueue(name, properties, {
          pageUrl: properties.$current_url ? String(properties.$current_url) : undefined,
        });
      },
      touchSession: () => void recordActivity(),
    });
  }

  const lifecycle = opts.lifecycle ?? defaultLifecycle;
  lifecycle.on("pagehide", () => { flushErrorCapture(); delivery.flushOnUnload(); recorder?.finalHandoff(); });
  lifecycle.on("hidden", () => { flushErrorCapture(); delivery.flushOnUnload(); recorder?.finalHandoff(); });
  lifecycle.on("online", () => void transport.replay());
  lifecycle.on("pageshow", (e) => {
    if (e?.persisted) {
      recordActivity();
    }
  });

  return {
    outcome(name,properties){capture.enqueue("$outcome",{...properties,name})},
    capture(event, properties = {}) {
      capture.enqueue(event, properties);
    },
    identify(id, properties = {}) {
      const normalized = normalizeIdentifyId(id);
      if (normalized === null) {
        return;
      }
      capture.enqueue(
        "$identify",
        { ...properties, $anon_distinct_id: distinctId() },
        { distinctId: normalized },
      );
    },
    reset() {
      if (cookieless) {
        if (pinnedSessionId === null) {
          memory = advanceSession(null, clock());
          observeSession(memory.id);
        }
        return;
      }
      flushErrorCapture();
      clearStoredDistinctId();
      if (pinnedSessionId === null) {
        void delivery.flush();
        endSession();
      }
    },
    flush: () => { flushErrorCapture(); return Promise.all([delivery.flush(), recorder?.flush()]).then(() => {}); },
    getSessionId: () => observeSession(sessionId(false)),
    getDistinctId: distinctId,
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

function exportOf<T extends (...args: never[]) => unknown>(loaded: unknown, name: string): T | undefined {
  if (typeof loaded !== "object" || loaded === null || !(name in loaded)) return undefined;
  const value = Reflect.get(loaded, name);
  return typeof value === "function" ? value as T : undefined;
}
