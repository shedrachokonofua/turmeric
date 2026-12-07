import type { MetricWithAttribution } from "web-vitals/attribution";
import { isIgnored, isSensitive, resolveElementName } from "./elements.ts";
import { uuidv7 } from "./identity.ts";
import type { LoafScript, VitalAttribution, VitalName, VitalRating, VitalRecord } from "./wire.gen.ts";
import { redactText, redactUrl } from "./redact.ts";

/**
 * Performance capture (§5): web-vitals attribution, long animation frames, a
 * RAF jank fallback where LoAF is missing, and bounded JS self-profiling.
 *
 * The core loads this file with a dynamic import (`installVitals`), so
 * web-vitals and the profiler stay out of `dist/turmeric.js`. A static import
 * here would pull the chunk into the measured core. Reporting a vital reads
 * the existing session; it never counts as user activity.
 */

/** Frames slower than this are jank. Same threshold LoAF uses for a long frame. */
export const JANK_THRESHOLD_MS = 50;
/** LoAF scripts retained on one record, longest first. */
export const MAX_LOAF_SCRIPTS = 10;
/** Samples kept in one profile. At 10 ms this is about two seconds. */
export const MAX_PROFILE_SAMPLES = 200;
/** Hard cap on the gzipped profile so one vital still fits a beacon piece. */
export const MAX_PROFILE_GZIP_BYTES = 24 * 1024;
/** How long a profiler runs around one interaction or long task. */
export const PROFILE_WINDOW_MS = 200;
/** Sample interval passed to the JS Self-Profiling API. */
export const PROFILE_SAMPLE_INTERVAL_MS = 10;

export interface VitalsIdentity {
  session_id: string;
  distinct_id: string;
}

interface ProfilerTrace {
  samples: Array<{ timestamp: number; stackId?: number }>;
  stacks: Array<{ frameId: number; parentId?: number }>;
  resources?: string[];
  frames?: Array<{ name?: string; resourceId?: number; line?: number; column?: number }>;
}

interface ProfilerStop {
  stop(): Promise<ProfilerTrace>;
}

/** Resolves when the in-flight profile window has stopped. Tests await this. */
let inflight: Promise<boolean> = Promise.resolve(false);
export async function profileSettled(): Promise<void> {
  await inflight;
}

interface ProfilerConstructor {
  new (options: { sampleInterval: number; maxBufferSize: number }): ProfilerStop;
}

interface LoafScriptEntry {
  sourceURL?: string;
  sourceFunctionName?: string;
  invoker?: string;
  invokerType?: string;
  startTime?: number;
  duration?: number;
  forcedStyleAndLayoutDuration?: number;
}

interface LoafEntryLike {
  startTime: number;
  duration: number;
  scripts?: LoafScriptEntry[];
}

export interface VitalsHost {
  PerformanceObserver: typeof PerformanceObserver;
  performance: Performance;
  requestAnimationFrame: (callback: FrameRequestCallback) => number;
  cancelAnimationFrame: (handle: number) => void;
  document: Document;
  Profiler?: ProfilerConstructor;
}

export interface VitalsOptions {
  /** Effective `features.profiling`. The Profiler API must also exist. */
  profiling: boolean;
  /** Reads the session that already exists. Must not mint or refresh one. */
  identity: () => VitalsIdentity;
  /** Resolves an epoch-millisecond measurement against document session history. */
  identityAt?: (timestamp: number) => VitalsIdentity;
  enqueue: (record: VitalRecord) => void;
  clock: () => number;
  uuid: () => string;
  maskAllText?: boolean;
  release?: string;
  url?: () => string;
  /** Test host. Production uses the page globals. */
  host?: Partial<VitalsHost>;
  /** Replaces the profile window timer. Production uses setTimeout. */
  schedule?: (run: () => void, ms: number) => void;
}

interface MetricLike {
  name: string;
  value: number;
  rating?: VitalRating;
  navigationType?: string;
  entries?: PerformanceEntry[];
  attribution?: object;
}

interface State {
  options: VitalsOptions | null;
  stopped: boolean;
  disconnect: Array<() => void>;
  jankHandle: number;
  lastFrame: number;
}

const STATE_KEY = Symbol.for("turmeric.vitals");

function state(): State {
  const existing = Reflect.get(globalThis, STATE_KEY) as State | undefined;
  if (existing !== undefined) return existing;
  const created: State = { options: null, stopped: true, disconnect: [], jankHandle: 0, lastFrame: 0 };
  Reflect.set(globalThis, STATE_KEY, created);
  return created;
}

function hostOf(options: VitalsOptions): VitalsHost {
  const provided = options.host ?? {};
  const root = globalThis as { Profiler?: ProfilerConstructor };
  return {
    PerformanceObserver: provided.PerformanceObserver ?? globalThis.PerformanceObserver,
    performance: provided.performance ?? globalThis.performance,
    requestAnimationFrame: provided.requestAnimationFrame ?? globalThis.requestAnimationFrame.bind(globalThis),
    cancelAnimationFrame: provided.cancelAnimationFrame ?? globalThis.cancelAnimationFrame.bind(globalThis),
    document: provided.document ?? globalThis.document,
    Profiler: provided.Profiler ?? root.Profiler,
  };
}

function entryTypes(host: VitalsHost): readonly string[] {
  try {
    return host.PerformanceObserver?.supportedEntryTypes ?? [];
  } catch {
    return [];
  }
}

/**
 * Installs performance capture for the already resolved vitals flag.
 *
 * A later init replaces the policy and disconnects the previous observers, so
 * ESM and IIFE copies do not double-report. `null` (vitals off, including
 * cookieless) tears the observers down and starts nothing.
 */
export function initVitals(options: VitalsOptions | null): void {
  const current = state();
  teardown(current);
  current.options = options;
  current.stopped = options === null;
  if (options === null) return;
  const host = hostOf(options);
  try {
    if (entryTypes(host).includes("long-animation-frame")) observeLoaf(current, host);
    else startJank(current, host);
    if (options.profiling && typeof host.Profiler === "function") armProfiler(current, host);
  } catch {
    // A missing observer or a refused profiler must not break the page.
  }
}

/** Disconnects observers and the RAF loop. Safe to call when nothing is running. */
export function stopVitals(): void {
  const current = state();
  current.options = null;
  teardown(current);
}

function teardown(current: State): void {
  current.stopped = true;
  for (const disconnect of current.disconnect.splice(0)) {
    try {
      disconnect();
    } catch {
      // Tearing down must not throw into pagehide or a later init.
    }
  }
  current.jankHandle = 0;
}
function stoppedByCore(current: State): boolean {
  if (Reflect.get(globalThis, Symbol.for("turmeric.vitals.stop")) === true) {
    stopVitals();
    return true;
  }
  return current.stopped || current.options === null;
}


function observeLoaf(current: State, host: VitalsHost): void {
  const observer = new host.PerformanceObserver((list) => {
    if (stoppedByCore(current)) return;
    for (const entry of list.getEntries()) emitLoaf(current, entry as LoafEntryLike);
  });
  observer.observe({ type: "long-animation-frame", buffered: true });
  current.disconnect.push(() => observer.disconnect());
}

function startJank(current: State, host: VitalsHost): void {
  if (typeof host.requestAnimationFrame !== "function") return;
  current.lastFrame = host.performance?.now?.() ?? 0;
  const tick = (now: number) => {
    if (stoppedByCore(current)) return;
    const delta = now - current.lastFrame;
    current.lastFrame = now;
    if (delta > JANK_THRESHOLD_MS) {
      emit(current, {
        name: "jank",
        value: delta,
        attribution: emptyAttribution(),
        loaf_scripts: [],
        navigation_type: null,
      });
    }
    current.jankHandle = host.requestAnimationFrame(tick);
  };
  current.jankHandle = host.requestAnimationFrame(tick);
  current.disconnect.push(() => {
    if (current.jankHandle) host.cancelAnimationFrame(current.jankHandle);
  });
}

function armProfiler(current: State, host: VitalsHost): void {
  const Profiler = host.Profiler;
  const options = current.options;
  if (Profiler === undefined || options === null) return;
  let relevant = false;
  for (const type of ["event", "longtask", "long-animation-frame"]) {
    if (!entryTypes(host).includes(type)) continue;
    const observer = new host.PerformanceObserver((list) => {
      if (!stoppedByCore(current) && list.getEntries().length > 0) relevant = true;
    });
    try {
      observer.observe({ type, buffered: false });
      current.disconnect.push(() => observer.disconnect());
    } catch {
      observer.disconnect();
    }
  }
  // Sampling precedes task execution; observers select windows, not start them.
  const next = () => {
    if (stoppedByCore(current) || current.options !== options) return;
    relevant = false;
    inflight = captureProfile(current, Profiler, options, () => relevant);
    void inflight.then((available) => { if (available) next(); });
  };
  next();
}

async function captureProfile(current: State, Profiler: ProfilerConstructor, options: VitalsOptions, relevant: () => boolean): Promise<boolean> {
  const identity = { ...options.identity() };
  const captured = { ...options, identity: () => identity };
  let trace: ProfilerTrace | null = null;
  try {
    const profiler = new Profiler({
      sampleInterval: PROFILE_SAMPLE_INTERVAL_MS,
      maxBufferSize: MAX_PROFILE_SAMPLES,
    });
    const { promise, resolve } = Promise.withResolvers<void>();
    (options.schedule ?? ((run, ms) => setTimeout(run, ms)))(resolve, PROFILE_WINDOW_MS);
    await promise;
    if (!current.stopped && current.options === options) trace = await profiler.stop();
    else await profiler.stop().catch(() => undefined);
  } catch {
    return false;
  }
  if (trace === null || current.options !== options || stoppedByCore(current)) return false;
  if (!relevant()) return true;
  const profile = await encodeProfile(trace);
  if (profile === null) return true;
  // The trace is its own record. It is not attached to the LoAF or INP that
  // triggered it: those finalise on their own clocks, and a reference with no
  // payload would not resolve. `loaf` keeps it on the vitals channel; value is
  // the sampled window in milliseconds.
  const record = buildRecord(captured, {
    name: "loaf",
    value: trace.samples.length * PROFILE_SAMPLE_INTERVAL_MS,
    attribution: emptyAttribution(),
    loaf_scripts: [],
    navigation_type: null,
    profile,
  });
  if (record !== null) options.enqueue(record);
  return true;
}

/**
 * Compact trace: `tp1.` plus standard base64 of gzipped JSON
 * `{samples, stacks, frames, resources}` (`spec/profile.md`).
 * Null when gzip is unavailable or the payload exceeds the cap, so a profile
 * is never a dangling reference and never blows the 64 KiB beacon.
 */
export async function encodeProfile(trace: ProfilerTrace): Promise<string | null> {
  const body = JSON.stringify({
    samples: trace.samples.slice(0, MAX_PROFILE_SAMPLES).map((sample) => [sample.timestamp, sample.stackId ?? null]),
    stacks: trace.stacks.map((stack) => [stack.frameId, stack.parentId ?? null]),
    frames: (trace.frames ?? []).map((frame) => [redactText(frame.name ?? ""), frame.resourceId ?? null, frame.line ?? null, frame.column ?? null]),
    resources: (trace.resources ?? []).map(redactUrl),
  });
  // Bound both the pre-compression allocation and the transmitted payload.
  if (byteLength(body) > MAX_PROFILE_GZIP_BYTES || typeof CompressionStream !== "function") return null;
  try {
    const stream = new Blob([body]).stream().pipeThrough(new CompressionStream("gzip"));
    const bytes = new Uint8Array(await new Response(stream).arrayBuffer());
    if (bytes.byteLength > MAX_PROFILE_GZIP_BYTES) return null;
    let binary = "";
    for (const byte of bytes) binary += String.fromCharCode(byte);
    return `tp1.${btoa(binary)}`;
  } catch {
    return null;
  }
}

function byteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

/** Decodes a `tp1.` profile payload back to the compact trace object. */
export async function decodeProfile(payload: string): Promise<unknown> {
  if (!payload.startsWith("tp1.")) throw new Error("not a turmeric profile");
  const binary = atob(payload.slice(4));
  const bytes = Uint8Array.from(binary, (char) => char.charCodeAt(0));
  const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
  return JSON.parse(await new Response(stream).text());
}

function emitLoaf(current: State, entry: LoafEntryLike): void {
  emit(current, {
    name: "loaf",
    value: entry.duration,
    attribution: emptyAttribution(),
    loaf_scripts: mapScripts(entry.scripts ?? []),
    navigation_type: null,
  }, performance.timeOrigin + entry.startTime);
}

export interface MappedVital {
  name: VitalName;
  value: number;
  rating: VitalRating | null;
  navigation_type: string | null;
  attribution: VitalAttribution;
  loaf_scripts: LoafScript[];
}

/**
 * Maps one attribution-build metric onto wire fields. A live element goes
 * through the sensitive-name filter; a library selector is kept only when the
 * node is already gone, and redaction still runs on egress.
 */
export function mapMetric(metric: MetricLike, maskAllText = false): MappedVital {
  const attribution = recordOf(metric.attribution);
  const loaf = scriptsFromFrames(attribution.longAnimationFrameEntries);
  const longest = scriptEntry(attribution.longestScript);
  if (loaf.length === 0 && longest !== null) loaf.push(...mapScripts([longest]));
  return {
    name: metric.name.toLowerCase() as VitalName,
    value: metric.value,
    rating: metric.rating ?? null,
    navigation_type: metric.navigationType ?? null,
    loaf_scripts: loaf.slice(0, MAX_LOAF_SCRIPTS),
    attribution: {
      input_delay: finite(attribution.inputDelay),
      processing_duration: finite(attribution.processingDuration),
      presentation_delay: finite(attribution.presentationDelay),
      interaction_target: selectorOf(nodeOf(recordOf(metric.entries?.[0]), "target") ?? nodeOf(attribution, "interactionTargetElement"), attribution.interactionTarget, maskAllText),
      time_to_first_byte: finite(attribution.timeToFirstByte),
      resource_load_delay: finite(attribution.resourceLoadDelay),
      resource_load_duration: finite(attribution.resourceLoadDuration),
      element_render_delay: finite(attribution.elementRenderDelay),
      element: selectorOf(lcpElement(metric), attribution.target, maskAllText),
      resource_url: text(attribution.url),
      largest_shift_target: selectorOf(shiftNode(attribution), attribution.largestShiftTarget, maskAllText),
      largest_shift_value: finite(attribution.largestShiftValue),
      load_state: text(attribution.loadState),
      dns_duration: finite(attribution.dnsDuration),
      connection_duration: finite(attribution.connectionDuration),
      request_duration: finite(attribution.requestDuration),
      waiting_duration: finite(attribution.waitingDuration),
      cache_duration: finite(attribution.cacheDuration),
    },
  };
}

function scriptEntry(value: unknown): LoafScriptEntry | null {
  if (value === null || typeof value !== "object" || !("entry" in value)) return null;
  const entry = value.entry;
  return entry !== null && typeof entry === "object" ? entry as LoafScriptEntry : null;
}

function scriptsFromFrames(value: unknown): LoafScript[] {
  if (!Array.isArray(value)) return [];
  const scripts: LoafScriptEntry[] = [];
  for (const entry of value) {
    if (entry !== null && typeof entry === "object" && "scripts" in entry && Array.isArray(entry.scripts)) {
      scripts.push(...(entry.scripts as LoafScriptEntry[]));
    }
  }
  return mapScripts(scripts);
}

function nodeOf(record: Record<string, unknown>, key: string): Node | null {
  const value = record[key];
  return value instanceof Node ? value : null;
}

function lcpElement(metric: MetricLike): Node | null {
  const fromAttribution = nodeOf(recordOf(recordOf(metric.attribution).lcpEntry), "element");
  if (fromAttribution) return fromAttribution;
  const first = metric.entries?.[0];
  return first ? nodeOf(recordOf(first), "element") : null;
}

function shiftNode(attribution: Record<string, unknown>): Node | null {
  const source = nodeOf(recordOf(attribution.largestShiftSource), "node");
  if (source) return source;
  const entry = recordOf(attribution.largestShiftEntry);
  const sources = entry.sources;
  if (!Array.isArray(sources)) return null;
  for (const item of sources) {
    const node = nodeOf(recordOf(item), "node");
    if (node) return node;
  }
  return null;
}

function recordOf(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" ? value as Record<string, unknown> : {};
}

function selectorOf(node: Node | null, fallback: unknown, maskAllText: boolean): string | null {
  if (node instanceof Element) {
    if (isIgnored(node)) return null;
    const sensitive = isSensitive(node);
    const named = resolveElementName(node, sensitive, maskAllText);
    if (named !== null) return named;
    return sensitive ? null : node.localName || null;
  }
  return text(fallback);
}

function finite(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

/** Maps LoAF script timing entries onto the wire script list. */
export function mapScripts(scripts: LoafScriptEntry[]): LoafScript[] {
  return scripts
    .map((script) => ({
      source_url: script.sourceURL ?? "",
      function: script.sourceFunctionName ?? "",
      invoker: script.invoker ?? "",
      invoker_type: script.invokerType ?? "",
      start: script.startTime ?? 0,
      duration: script.duration ?? 0,
      forced_style_and_layout_duration: script.forcedStyleAndLayoutDuration ?? 0,
    }))
    .sort((left, right) => right.duration - left.duration)
    .slice(0, MAX_LOAF_SCRIPTS);
}

export function emptyAttribution(): VitalAttribution {
  return {
    input_delay: null,
    processing_duration: null,
    presentation_delay: null,
    interaction_target: null,
    time_to_first_byte: null,
    resource_load_delay: null,
    resource_load_duration: null,
    element_render_delay: null,
    element: null,
    resource_url: null,
    largest_shift_target: null,
    largest_shift_value: null,
    load_state: null,
    dns_duration: null,
    connection_duration: null,
    request_duration: null,
    waiting_duration: null,
    cache_duration: null,
  };
}

interface EmitInput {
  name: VitalName;
  value: number;
  attribution: VitalAttribution;
  loaf_scripts: LoafScript[];
  navigation_type: string | null;
  rating?: VitalRating | null;
  profile?: string | null;
}

function emit(current: State, input: EmitInput, timestamp?: number): void {
  const options = current.options;
  if (options === null || current.stopped) return;
  const identity = timestamp === undefined ? undefined : options.identityAt?.(timestamp);
  const record = buildRecord(identity === undefined ? options : { ...options, identity: () => identity }, input);
  if (record === null) return;
  try {
    options.enqueue(record);
  } catch {
    // A failing consumer cannot break the observer callback.
  }
}

function buildRecord(options: VitalsOptions, input: EmitInput): VitalRecord | null {
  let identity: VitalsIdentity;
  try {
    identity = options.identity();
  } catch {
    return null;
  }
  return {
    uuid: options.uuid(),
    ts: new Date(options.clock()).toISOString(),
    session_id: identity.session_id,
    distinct_id: identity.distinct_id,
    name: input.name,
    value: input.value,
    rating: input.rating ?? null,
    navigation_type: input.navigation_type,
    attribution: input.attribution,
    loaf_scripts: input.loaf_scripts,
    profile: input.profile ?? null,
    url: options.url ? options.url() : (typeof location === "undefined" ? "" : location.href),
    release: options.release ?? "",
  };
}

type ReportFn = (onReport: (metric: MetricWithAttribution) => void, opts?: object) => void;

/**
 * Subscribes to the attribution build. Report-all is off: LCP, CLS and INP
 * finalise when the page becomes hidden, which is the pagehide flush.
 */
export async function startWebVitals(currentOptions: () => VitalsOptions | null): Promise<void> {
  // Dynamic: this module is itself the lazy chunk, and tests call the mapper
  // without loading observers. The specifier is fixed; the import is deferred
  // so a unit test of mapping does not require the observers to construct.
  const { onCLS, onFCP, onINP, onLCP, onTTFB } = await import("web-vitals/attribution");
  const report = (metric: MetricWithAttribution) => {
    const options = currentOptions();
    if (options === null) return;
    const record = recordMetric(options, metric);
    if (record === null) return;
    try {
      options.enqueue(record);
    } catch {
      // Delivery failure must not surface from a web-vitals callback.
    }
  };
  const reporters: ReportFn[] = [onLCP, onINP, onCLS, onTTFB, onFCP];
  for (const reporter of reporters) {
    try {
      reporter(report, {
        generateTarget: (node: Node | null) => {
          const options = currentOptions();
          // Nullish results make web-vitals fall back to its raw selector.
          // Empty string suppresses that fallback for rejected targets.
          return options === null ? "" : selectorOf(node, null, options.maskAllText === true) ?? "";
        },
      });
    } catch {
      // One unsupported metric does not cancel the others.
    }
  }
}

export function recordMetric(options: VitalsOptions, metric: MetricLike): VitalRecord | null {
  const attribution = recordOf(metric.attribution);
  const entryTime = metric.name === "CLS"
    ? finite(recordOf(attribution.largestShiftEntry).startTime)
    : metric.name === "INP" ? finite(attribution.interactionTime) : null;
  const startTime = entryTime ?? metric.entries?.[0]?.startTime ?? 0;
  const identity = options.identityAt?.(performance.timeOrigin + startTime) ?? options.identity();
  return buildRecord({ ...options, identity: () => identity }, mapMetric(metric, options.maskAllText === true));
}

let subscribed = false;

/** Entry used by the core. Loads web-vitals only when vitals are enabled. */
export function installVitals(options: VitalsOptions | null): void {
  const stopKey = Symbol.for("turmeric.vitals.stop");
  Reflect.deleteProperty(globalThis, stopKey);
  initVitals(options);
  if (options !== null && !subscribed) {
    subscribed = true;
    void startWebVitals(() => {
      if (Reflect.get(globalThis, stopKey) === true) {
        stopVitals();
        return null;
      }
      return state().options;
    }).catch(() => {
      subscribed = false;
    });
  }
}
