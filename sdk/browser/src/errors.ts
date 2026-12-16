import {interaction} from "./interaction.ts";
import { redactErrorRecord, redactText, redactUrl } from "./redact.ts";
import type { ConsoleLevel, ErrorRecord, StackFrame } from "./wire.gen.ts";

/**
 * Console and error capture (§5).
 *
 * `features.console` installs one shared wrapper for the five console
 * methods; `features.errors` installs `error` and `unhandledrejection`
 * listeners on the window. Both producers build an {@link ErrorRecord} and
 * hand it to diagnostics through `enqueueError`, which applies the shared
 * redaction floor, sampling and this channel's rate cap before delivery.
 * Capture never starts or overrides consent: callers pass the already
 * resolved effective feature flags.
 */

export const CONSOLE_LEVELS = ["log", "info", "warn", "error", "debug"] as const;

/** Maximum console arguments retained in one record. */
export const MAX_ARGS = 8;
/** Maximum serialized characters retained for one console argument. */
export const MAX_ARG_LENGTH = 1000;
/** Maximum characters retained for an error message. */
export const MAX_MESSAGE_LENGTH = 1000;
/** Maximum object depth expanded by safe serialization. */
export const MAX_ARG_DEPTH = 4;
/** Maximum parsed stack frames retained in one record. */
export const MAX_FRAMES = 50;
/** Maximum error records queued for one page; later records are dropped. */
export const MAX_RECORDS_PER_PAGE = 200;
/** Identical records coalesce while they repeat inside this window. */
export const DEDUPE_WINDOW_MS = 1000;
/** Upper bound on tracked coalescing keys, so a burst cannot grow memory. */
const MAX_DEDUPE_ENTRIES = 100;
/** Maximum expanded keys or items at one serialization depth. */
const MAX_COLLECTION_SIZE = 20;

type ConsoleMethod = (...args: unknown[]) => unknown;

export type ConsoleLike = Record<(typeof CONSOLE_LEVELS)[number], ConsoleMethod>;

/** A captured error record, notified before delivery gates drop or redact it. */
export type ErrorListener = (record: ErrorRecord) => void;

export interface ErrorCaptureOptions {
  capped?:()=>void; console: boolean;
  errors: boolean;
  /** Capture-time identity; it must not mint or refresh session activity. */
  identity: () => { session_id: string; distinct_id: string };
  release: string;
  enqueue: (record: ErrorRecord) => void;
  clock: () => number;
  uuid: () => string;
  /** Test and non-window hosts. Production passes the global console. */
  consoleTarget?: ConsoleLike;
  /** Test and non-window hosts. Production passes the globalThis. */
  target?: EventTarget;
  pageUrl?: () => string;
}

interface DedupeEntry {
  record: ErrorRecord;
  at: number;
  options: ErrorCaptureOptions;
}

interface State {
  options: ErrorCaptureOptions | null;
  consoles: WeakSet<object>;
  targets: WeakSet<object>;
  dedupe: Map<string, DedupeEntry>;
  records: number;
  capturing: boolean;
  listeners: Set<ErrorListener>;
}

const STATE_KEY = Symbol.for("turmeric.errors");

function state(): State {
  const existing = Reflect.get(globalThis, STATE_KEY) as State | undefined;
  if (existing !== undefined) {
    return existing;
  }
  const created: State = {
    options: null,
    consoles: new WeakSet(),
    targets: new WeakSet(),
    dedupe: new Map(),
    records: 0,
    capturing: false,
    listeners: new Set(),
  };
  Reflect.set(globalThis, STATE_KEY, created);
  return created;
}

/**
 * Registers an internal consumer for every captured error record.
 *
 * This hook serves error-click detection (§5 frustration): the listener gets
 * the same record, hence the same UUID, as the one queued for the errors
 * channel, including records a burst coalesced or the page cap dropped. It is
 * not a public delivery path and never receives Event objects. Returns the
 * unsubscribe function.
 */
export function onError(listener: ErrorListener): () => void {
  const current = state();
  current.listeners.add(listener);
  return () => {
    current.listeners.delete(listener);
  };
}

/**
 * Drains coalesced records into delivery. Called on the periodic flush, the
 * public flush, session reset and page exit, so a lone record waits at most
 * one flush interval, during which an identical repeat only bumps its count.
 */
export function flushErrorCapture(): void {
  const current = state();
  for (const [key, entry] of current.dedupe) {
    current.dedupe.delete(key);
    try {
      entry.options.enqueue(entry.record);
    } catch {
      // A failing consumer cannot stop the remaining records draining.
    }
  }
}

/**
 * Installs capture for the already resolved effective feature flags.
 *
 * The patch is shared by ESM and IIFE copies through the global state:
 * later initializations replace the policy instead of layering wrappers or
 * listeners. A `null` option (or both flags off) installs nothing new; a
 * wrapper installed before stays inert because it reads the live policy.
 * Console methods always call through with the original arguments, and every
 * capture failure is swallowed, so capture cannot break the application.
 */
export function initErrorCapture(options: ErrorCaptureOptions | null): void {
  const current = state();
  current.options = options;
  flushErrorCapture();
  current.records = 0;
  current.capturing = false;
  if (options === null) {
    return;
  }
  if (options.console) {
    patchConsole(current, options.consoleTarget ?? globalThis.console);
  }
  if (options.errors) {
    patchTarget(current, options.target ?? globalThis);
  }
}

function patchConsole(current: State, target: ConsoleLike | undefined): void {
  if (target === undefined || typeof target !== "object" || current.consoles.has(target)) {
    return;
  }
  current.consoles.add(target);
  for (const level of CONSOLE_LEVELS) {
    const original = target[level];
    if (typeof original !== "function") {
      continue;
    }
    const patched = function (this: ConsoleLike, ...args: unknown[]) {
      const result = Reflect.apply(original as (...args: never[]) => unknown, this, args);
      captureConsole(current, level as ConsoleLevel, args);
      return result;
    } as ConsoleMethod;
    try {
      target[level] = patched;
    } catch {
      // A frozen console keeps its original methods and capture stays off.
    }
  }
}

function patchTarget(current: State, target: EventTarget): void {
  if (!hasEventTarget(target) || current.targets.has(target)) {
    return;
  }
  current.targets.add(target);
  try {
    target.addEventListener("securitypolicyviolation",event=>{
      const v=event as SecurityPolicyViolationEvent;
      if(current.options?.errors&&!(v.effectiveDirective==="worker-src"&&(!v.blockedURI||v.blockedURI==="blob"||v.blockedURI.startsWith("blob:")||v.blockedURI.includes("/_turmeric/"))))captureException(current,current.options,null,{message:"CSP "+v.effectiveDirective+(v.blockedURI?" ("+redactUrl(v.blockedURI).split(/[?#]/)[0]!.slice(0,80)+")":"")},"exception");
    });
    target.addEventListener("error", (event: Event) => handleError(current, target, event),true);
    target.addEventListener("unhandledrejection", (event: Event) => handleRejection(current, event));
  } catch {
    // A target without listener support keeps capture off.
  }
}

function hasEventTarget(value: unknown): value is EventTarget {
  return typeof value === "object" && value !== null && "addEventListener" in value
    && typeof (value as EventTarget).addEventListener === "function";
}

function handleError(current: State, target: EventTarget, event: Event): void {
  const options = current.options;
  if (options === null || !options.errors || current.capturing) {
    return;
  }
  // Capture-phase resource errors carry the failing element as their target.
  if (event.target !== target) {
    const tag=(event.target as Element)?.localName;
    if(["script","link","img"].includes(tag))captureException(current,options,null,{message:"Failed resource "+tag},"exception");
    return;
  }
  const source = event as ErrorEvent;
  captureException(
    current,
    options,
    source.error,
    {
      message: source.message,
      filename: source.filename,
      line: source.lineno,
      column: source.colno,
    },
    "exception",
  );
}

function handleRejection(current: State, event: Event): void {
  const options = current.options;
  if (options === null || !options.errors || current.capturing) {
    return;
  }
  captureException(current, options, (event as PromiseRejectionEvent).reason, {}, "unhandledrejection");
}

interface ErrorSource {
  message?: string;
  filename?: string;
  line?: number;
  column?: number;
}

function captureException(
  current: State,
  options: ErrorCaptureOptions,
  value: unknown,
  source: ErrorSource,
  kind: "exception" | "unhandledrejection",
): void {
  if (current.capturing) {
    return;
  }
  current.capturing = true;
  try {
    const identity = options.identity();
    const now = options.clock();
    const { type, message, stack } = describeError(value, source);
    emit(current, options, redactErrorRecord({
      ...interaction(),uuid: options.uuid(),
      ts: new Date(now).toISOString(),
      session_id: identity.session_id,
      distinct_id: identity.distinct_id,
      kind,
      level: null,
      message: capString(redactText(message), MAX_MESSAGE_LENGTH),
      type,
      stack,
      args: [],
      url: pageUrl(options),
      release: options.release,
    }), now);
  } catch {
    // Capture cannot break the app, not even through a hostile error value.
  } finally {
    current.capturing = false;
  }
}

interface DescribedError {
  type: string;
  message: string;
  stack: StackFrame[];
}

/**
 * Extracts message, constructor name and parsed frames from an arbitrary
 * thrown value. A non-Error value is stringified safely. When nothing parses
 * out of a stack, the event's `filename`/`lineno`/`colno` is the fallback.
 */
function describeError(value: unknown, source: ErrorSource): DescribedError {
  if (isErrorLike(value)) {
    const stack = parseStack(typeof value.stack === "string" ? value.stack : "");
    if (stack.length === 0 && source.filename) {
      stack.push(fallbackFrame(source));
    }
    return {
      type: typeof value.name === "string" && value.name !== "" ? value.name : "Error",
      message: typeof value.message === "string" ? value.message : stringifyArg(value),
      stack,
    };
  }
  const thrown = value === undefined || value === null ? null : stringifyArg(value);
  const message = thrown ?? source.message ?? "";
  const stack: StackFrame[] = [];
  if (source.filename) {
    stack.push(fallbackFrame(source));
  }
  return { type: "", message, stack };
}

function fallbackFrame(source: ErrorSource): StackFrame {
  return {
    url: source.filename ?? "",
    function: "",
    line: source.line !== undefined && source.line > 0 ? source.line : null,
    column: source.column !== undefined && source.column > 0 ? source.column : null,
  };
}

function captureConsole(current: State, level: ConsoleLevel, args: unknown[]): void {
  if (current.capturing) {
    return;
  }
  const options = current.options;
  if (options === null || !options.console) {
    return;
  }
  current.capturing = true;
  try {
    const identity = options.identity();
    const now = options.clock();
    const serialized = capArgs(args);
    const message = capString(redactText(serialized.join(" ")), MAX_MESSAGE_LENGTH);
    emit(
      current,
      options,
      redactErrorRecord({
        ...interaction(),uuid: options.uuid(),
        ts: new Date(now).toISOString(),
        session_id: identity.session_id,
        distinct_id: identity.distinct_id,
        kind: "console",
        level,
        message,
        type: "",
        stack: [],
        args: serialized.map((arg) => capString(redactText(arg), MAX_ARG_LENGTH)),
        url: pageUrl(options),
        release: options.release,
      }),
      now,
    );
  } catch {
    // Capture cannot break the app, not even through a hostile argument.
  } finally {
    current.capturing = false;
  }
}

/** Parses one engine's stack text into frames with url/function/line/column. */
export function parseStack(stack: string | null | undefined, limit: number = MAX_FRAMES): StackFrame[] {
  if (stack === null || stack === undefined || limit <= 0) {
    return [];
  }
  const frames: StackFrame[] = [];
  for (const rawLine of stack.split("\n")) {
    const line = rawLine.trim();
    let name = "";
    let location = "";
    if (line.startsWith("at ")) {
      // V8: `at name (url:line:column)` or `at url:line:column`.
      const rest = line.slice(3).trim();
      const open = rest.lastIndexOf(" (");
      if (open !== -1 && rest.endsWith(")")) {
        name = rest.slice(0, open);
        location = rest.slice(open + 2, -1);
      } else {
        location = rest;
      }
    } else {
      // SpiderMonkey and JSC: `name@url:line:column`.
      const at = line.lastIndexOf("@");
      if (at === -1) {
        continue;
      }
      name = line.slice(0, at);
      location = line.slice(at + 1);
    }
    const frame = parseLocation(name, location);
    if (frame !== null) {
      frames.push(frame);
      if (frames.length >= limit) {
        break;
      }
    }
  }
  return frames;
}

function parseLocation(name: string, location: string): StackFrame | null {
  if (location === "" || location === "native" || location === "<anonymous>" || location === "[native code]") {
    return null;
  }
  let url = location;
  let line: number | null = null;
  let column: number | null = null;
  const positioned = /^(.*):(\d+):(\d+)$/.exec(location);
  if (positioned !== null) {
    url = positioned[1]!;
    line = Number(positioned[2]);
    column = Number(positioned[3]);
  } else if (!/^(?:[a-z][a-z0-9+.-]*:|\/)/i.test(location)) {
    return null;
  }
  if (url === "" || url === "<anonymous>") {
    return null;
  }
  return { url, function: normalizeName(name), line, column };
}

function normalizeName(name: string): string {
  const trimmed = name.trim().replace(/^async\s+/, "");
  return trimmed === "<anonymous>" ? "" : trimmed;
}

/** Safely serializes one console argument with a bounded depth and size. */
export function stringifyArg(value: unknown): string {
  return capString(redactText(serialize(value, 0, new WeakSet())), MAX_ARG_LENGTH);
}

/** Caps count and per-arg length, plus depth through {@link stringifyArg}. */
export function capArgs(values: unknown[]): string[] {
  const kept = values.length > MAX_ARGS ? MAX_ARGS - 1 : values.length;
  const out: string[] = [];
  for (let i = 0; i < kept; i++) {
    out.push(capString(stringifyArg(values[i]), MAX_ARG_LENGTH));
  }
  if (values.length > MAX_ARGS) {
    out.push(`[${values.length - kept} more arguments]`);
  }
  return out;
}

function serialize(value: unknown, depth: number, seen: WeakSet<object>): string {
  if (value === null) {
    return "null";
  }
  switch (typeof value) {
    case "undefined":
      return "undefined";
    case "string":
      return depth === 0 ? value : JSON.stringify(value);
    case "number":
      return Object.is(value, -0) ? "-0" : String(value);
    case "boolean":
      return String(value);
    case "bigint":
      return `${value}n`;
    case "symbol":
      return String(value);
    case "function":
      return `[Function${value.name ? `: ${value.name}` : ""}]`;
  }
  const object = value as object;
  if (seen.has(object)) {
    return "[Circular]";
  }
  if (isDomNode(object)) {
    const name = object.nodeName.toLowerCase();
    return object.nodeType === 1 ? `<${name}>` : name;
  }
  if (object instanceof Date) {
    return Number.isNaN(object.getTime()) ? "Invalid Date" : object.toISOString();
  }
  if (object instanceof RegExp) {
    return String(object);
  }
  if (isErrorLike(object)) {
    const name = typeof object.name === "string" && object.name !== "" ? object.name : "Error";
    const message = typeof object.message === "string" ? object.message : "";
    return `${name}: ${message}`;
  }
  if (depth >= MAX_ARG_DEPTH) {
    return Array.isArray(object) ? "[Array]" : "[Object]";
  }
  seen.add(object);
  try {
    if (Array.isArray(object)) {
      const items = object
        .slice(0, MAX_COLLECTION_SIZE)
        .map((item) => serialize(item, depth + 1, seen));
      if (object.length > MAX_COLLECTION_SIZE) {
        items.push(`… ${object.length - MAX_COLLECTION_SIZE} more`);
      }
      return `[${items.join(", ")}]`;
    }
    if (object instanceof Set) {
      const items = [...object]
        .slice(0, MAX_COLLECTION_SIZE)
        .map((item) => serialize(item, depth + 1, seen));
      if (object.size > MAX_COLLECTION_SIZE) {
        items.push(`… ${object.size - MAX_COLLECTION_SIZE} more`);
      }
      return `Set{${items.join(", ")}}`;
    }
    if (object instanceof Map) {
      const entries = [...object.entries()];
      const pairs = entries
        .slice(0, MAX_COLLECTION_SIZE)
        .map(([key, item]) => `${serialize(key, depth + 1, seen)}: ${serialize(item, depth + 1, seen)}`);
      if (entries.length > MAX_COLLECTION_SIZE) {
        pairs.push(`… ${entries.length - MAX_COLLECTION_SIZE} more`);
      }
      return `Map{${pairs.join(", ")}}`;
    }
    const keys = Object.keys(object);
    const pairs: string[] = [];
    for (const key of keys.slice(0, MAX_COLLECTION_SIZE)) {
      let item: unknown;
      try {
        item = (object as Record<string, unknown>)[key];
      } catch {
        item = "[Unserializable]";
      }
      pairs.push(`${JSON.stringify(key)}: ${serialize(item, depth + 1, seen)}`);
    }
    if (keys.length > MAX_COLLECTION_SIZE) {
      pairs.push(`"…": "${keys.length - MAX_COLLECTION_SIZE} more"`);
    }
    return `{${pairs.join(", ")}}`;
  } catch {
    try {
      return String(object);
    } catch {
      return "[Unserializable]";
    }
  } finally {
    seen.delete(object);
  }
}

function isDomNode(value: object): value is { nodeType: number; nodeName: string } {
  const candidate = value as { nodeType?: unknown; nodeName?: unknown };
  return typeof candidate.nodeType === "number" && typeof candidate.nodeName === "string";
}

function isErrorLike(value: unknown): value is { name?: unknown; message?: unknown; stack?: unknown } {
  if (value instanceof Error) {
    return true;
  }
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const candidate = value as { name?: unknown; message?: unknown; stack?: unknown };
  return typeof candidate.name === "string" && typeof candidate.message === "string"
    && "stack" in value && typeof candidate.stack === "string";
}

/**
 * Coalesces identical records inside the window, enforces the per-page cap and
 * keeps the winner pending until the flush drains it. Coalescing happens
 * before the diagnostics gate, which copies records, so the count reaches the
 * wire; a hook listener sees each occurrence with the winner's UUID and its own
 * capture time.
 */
function emit(current: State, options: ErrorCaptureOptions, record: ErrorRecord, now: number): void {
  const key = signature(record);
  const existing = current.dedupe.get(key);
  if (existing !== undefined) {
    if (now - existing.at <= DEDUPE_WINDOW_MS) {
      existing.record.count = (existing.record.count ?? 1) + 1;
      existing.at = now;
      notify(current, { ...record, uuid: existing.record.uuid, count: existing.record.count });
      return;
    }
    current.dedupe.delete(key);
    existing.options.enqueue(existing.record);
  }
  notify(current, record);
  if (current.records >= MAX_RECORDS_PER_PAGE) {options.capped?.();return;}
  if (current.dedupe.size >= MAX_DEDUPE_ENTRIES) flushErrorCapture();
  current.records += 1;
  current.dedupe.set(key, { record, at: now, options });
}

function signature(record: ErrorRecord): string {
  return JSON.stringify([
    record.session_id,
    record.kind,
    record.level,
    record.type,
    record.message,
    record.args,
    record.stack,
    record.url,
  ]);
}

function notify(current: State, record: ErrorRecord): void {
  for (const listener of [...current.listeners]) {
    try {
      listener(record);
    } catch {
      // A consumer cannot break capture.
    }
  }
}

function pageUrl(options: ErrorCaptureOptions): string {
  if (options.pageUrl !== undefined) {
    return options.pageUrl();
  }
  return typeof location === "undefined" ? "" : location.href;
}

function capString(text: string, limit: number): string {
  if (text.length <= limit) {
    return text;
  }
  return `${text.slice(0, limit - 1)}…`;
}
