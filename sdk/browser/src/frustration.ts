import {interaction} from "./interaction.ts";
import { buildElementChain, isIgnored, isSensitive, resolveElementName } from "./elements.ts";
import { onError } from "./errors.ts";
import { createDetector, THRESHOLDS, type Fact, type Signal } from "./frustration-logic.ts";
import { onNavigate } from "./navigation.ts";
import { onNetwork } from "./network.ts";
import { redactUrl } from "./redact.ts";
import { installResponsiveErgonomics } from "./responsive.ts";

export const STOP_KEY = Symbol.for("turmeric.frustration.stop");

// The detector hardcodes the same regex inside its worker body; this copy only
// supplies the route template it is given in each page fact.
const ID_SEGMENT = /\/(?:\d+|[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{16,})(?=\/|$)/gi;


export interface FrustrationEnqueueOptions {
  pageUrl?: string;
  touchSession?: boolean;
}

export interface FrustrationOptions {
  enqueue: (name: string, properties: Record<string, unknown>, options?: FrustrationEnqueueOptions) => void;
  maskAllText: boolean;
  /** Test seams; production uses the page's own clock and timers. */
  now?: () => number;
  setTimeout?: (run: () => void, ms: number) => unknown;
  clearTimeout?: (handle: unknown) => void;
}

/**
 * Lazy main-thread adapter: DOM and diagnostic facts go to the pure detector
 * in a blob worker, or to the same detector on this thread when CSP blocks
 * workers. Timers only exist while a click is still awaiting its rage/dead
 * deadline; this module schedules no interval.
 */
export function installFrustration(options: FrustrationOptions): () => void {
  (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
  if (typeof document === "undefined") return () => {};

  let stopped = false;
  let sequence = 0;
  const targets = new WeakMap<Element, number>();
  const seen = new Set<string>();
  const timers = new Set<unknown>();
  const deadlines: number[] = [];
  const journal: Fact[] = [];
  const now = options.now ?? (() => performance.now());
  const later = options.setTimeout ?? ((run, ms) => setTimeout(run, ms));
  const cancel = options.clearTimeout ?? ((handle) => clearTimeout(handle as number));
  let worker: Worker | undefined;
  let blobUrl: string | undefined;
  let factSequence = 0;

  // Pageview totals are keyed by absolute URL so a worker signal delivered
  // after a route change still lands on the page it originated from.
  const pageTotals = new Map<string, { score: number; counts: Record<string, number> }>();
  let pagePath = location.pathname;
  let pageHref = location.href;
  // The group is a route template, but a path segment can hold an address or a
  // token the ID template does not collapse; redact after grouping so those
  // segments become the same stable tokens the events gate writes.
  let pageGroup = redactUrl(pagePath.replace(ID_SEGMENT, "/:id"));
  let pageClicks = 0;
  let visible = document.visibilityState !== "hidden";
  let visibleStart = now();
  let visibleMs = 0;
  let lastInput = visibleStart;
  let idleEmitted = false;
  let left = false;
  let adapterSerial = 0;
  let anchor: Fact | undefined;

  function absoluteUrl(value: unknown): string | undefined {
    if (typeof value !== "string" || value === "") return undefined;
    try {
      return new URL(value, pageHref || location.href).href;
    } catch {
      return undefined;
    }
  }

  function totalsFor(key: string): { score: number; counts: Record<string, number> } {
    let totals = pageTotals.get(key);
    if (totals === undefined) {
      totals = { score: 0, counts: {} };
      pageTotals.set(key, totals);
      if (pageTotals.size > 50) pageTotals.delete(pageTotals.keys().next().value!);
    }
    return totals;
  }

  const deliver = (signal: Signal) => {
    if (stopped || seen.has(signal.id)) return;
    seen.add(signal.id);
    if (seen.size > 1000) seen.delete(seen.values().next().value!);
    const key = absoluteUrl(signal.properties.$current_url) ?? pageHref;
    if (signal.name === "$inactivity") {
      // Detector facts carry pathnames, without query strings or fragments.
      // Compare the same key so one stretch is counted only once on leave.
      const currentKey = absoluteUrl(pagePath);
      if (key === currentKey && idleEmitted) return;
      if (key === currentKey) idleEmitted = true;
    }
    // After a worker failure the journal may have lost clicks older than 30 s.
    // The adapter's exact counter still knows the page was clicked.
    if (signal.name === "$zero_click_page" && pageClicks > 0) return;
    if (signal.name === "$frustration_score") {
      const totals = pageTotals.get(key) ?? { score: 0, counts: {} };
      signal.properties.$frustration_score = totals.score;
      signal.properties.$frustration_counts = { ...totals.counts };
      pageTotals.delete(key);
    } else {
      const type = String(signal.properties.$frustration_type);
      const totals = totalsFor(key);
      totals.counts[type] = (totals.counts[type] ?? 0) + 1;
      totals.score = Math.min(100, totals.score + Number(signal.properties.$frustration_weight ?? 0));
    }
    // Facts carry the raw pathname for route comparison. The queue's
    // `$current_url` and page URL are event data, so redact them here or a
    // tokenized path segment bypasses the capture gate.
    if (typeof signal.properties.$current_url === "string") {
      signal.properties.$current_url = redactUrl(signal.properties.$current_url);
    }
    options.enqueue(signal.name, signal.properties, {
      pageUrl: absoluteUrl(signal.properties.$current_url),
      // Idle, pageleave and score are derived, not new user activity.
      touchSession: signal.name === "$inactivity" || signal.name === "$zero_click_page"
        || signal.name === "$frustration_score" ? false : undefined,
    });
  };
  let detect = createDetector(deliver, THRESHOLDS);
  const fallback = () => {
    worker?.terminate();
    worker = undefined;
    if (blobUrl) {
      URL.revokeObjectURL(blobUrl);
      blobUrl = undefined;
    }
    detect = createDetector(deliver, THRESHOLDS);
    if (anchor) {
      // Restore only the current pageview. Replaying an older page's facts
      // would attribute its clicks and responses to the new page.
      detect(anchor);
      const from = anchor.sequence ?? 0;
      for (const fact of journal) if (fact.kind !== "page" && (fact.sequence ?? 0) > from) detect(fact);
    } else {
      for (const fact of journal) if (fact.kind !== "page") detect(fact);
    }
  };
  try {
    blobUrl = URL.createObjectURL(new Blob([
      `const limits = ${JSON.stringify(THRESHOLDS)}; const detect = (${createDetector.toString()})(s => postMessage(s), limits); onmessage = e => detect(e.data);`,
    ], { type: "text/javascript" }));
    worker = new Worker(blobUrl);
    worker.onmessage = e => deliver(e.data as Signal);
    worker.onerror = e => {
      e.preventDefault();
      fallback();
    };
    worker.onmessageerror = fallback;
  } catch {
    fallback();
  }

  function send(fact: Fact): void {
    if (stopped) return;
    fact.sequence = ++factSequence;
    journal.push(fact);
    while (journal.length > 2000 || (journal[0] && fact.at - journal[0].at > 30000)) journal.shift();
    if (worker) {
      try {
        worker.postMessage(fact);
        return;
      } catch {
        fallback();
        return;
      }
    }
    detect(fact);
  }

  function scheduleTick(at: number): void {
    const handle = later(() => {
      timers.delete(handle);
      if (now() < at) scheduleTick(at);
      else send({ kind: "tick", at: now() });
    }, Math.max(0, at - now()));
    timers.add(handle);
  }

  const listeners: (() => void)[] = [];
  function listen(target: EventTarget, type: string, fn: EventListener) {
    target.addEventListener(type, fn, { capture: true, passive: true });
    listeners.push(() => target.removeEventListener(type, fn, true));
  }

  function targetId(el: Element): number {
    let id = targets.get(el);
    if (id === undefined) { id = ++sequence; targets.set(el, id); }
    return id;
  }

  function touch(at: number): void {
    lastInput = at;
    idleEmitted = false;
  }

  let idleTimer: unknown;
  function armIdle(): void {
    if (idleTimer !== undefined) { cancel(idleTimer); timers.delete(idleTimer); }
    if (document.visibilityState === "hidden") return;
    idleTimer = later(() => {
      timers.delete(idleTimer);
      send({ kind: "tick", at: now() });
    }, THRESHOLDS.idleMs + 1);
    timers.add(idleTimer);
  }
  function input(): void {
    const at = now();
    touch(at);
    send({ kind: "input", at });
    armIdle();
  }
  listen(document, "pointermove", event => {
    const e = event as PointerEvent;
    const at = now();
    touch(at);
    send({ kind: "pointer", at, x: e.clientX, y: e.clientY });
    armIdle();
  });
  for (const type of ["pointerover", "pointerout"]) listen(document, type, event => {
    const el = event.target;
    if (!(el instanceof Element) || isIgnored(el)) return;
    if (el.contains((event as MouseEvent).relatedTarget as Node | null)) return;
    const at = now();
    touch(at);
    send({ kind: "hover", at, target: targetId(el), entered: type === "pointerover" });
    armIdle();
  });
  listen(document, "input", event => {
    input();
    const el = event.target;
    if (!(el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) || isIgnored(el) || isSensitive(el)) return;
    send({ kind: "field", at: now(), target: targetId(el), empty: el.value.length === 0 });
  });
  listen(document, "keydown", input);
  listen(document, "visibilitychange", () => {
    const at = now();
    const next = document.visibilityState !== "hidden";
    if (next !== visible) {
      if (visible) visibleMs += at - visibleStart;
      visible = next;
      visibleStart = at;
      touch(at);
    }
    send({ kind: "visibility", at, visible: next });
    armIdle();
  });
  function page(): void {
    const at = now();
    pagePath = location.pathname;
    pageHref = location.href;
    pageGroup = redactUrl(pagePath.replace(ID_SEGMENT, "/:id"));
    const fact: Fact = { kind: "page", at, path: pagePath, group: pageGroup };
    anchor = fact;
    touch(at);
    send(fact);
    // Reset only after send: a synchronous fallback leave still needs the
    // departing page's click count for zero-click suppression.
    pageClicks = 0;
    visibleMs = 0;
    visibleStart = at;
    left = false;
    idleEmitted = false;
    armIdle();
  }
  function leavePage(): void {
    if (stopped || left) return;
    left = true;
    const at = now();
    for (const handle of timers) cancel(handle);
    timers.clear();
    // Unload cannot wait for the scheduled deadline. Judge every click at
    // its own deadline: a response already in the journal still suppresses
    // it, and a click younger than 2500 ms is not invented as dead.
    const due = deadlines.reduce((latest, value) => Math.max(latest, value), at);
    deadlines.length = 0;
    if (worker) fallback();
    send({ kind: "tick", at: due });
    if (visible && !idleEmitted && at - lastInput > THRESHOLDS.idleMs) {
      // deliver marks the stretch after accepting the signal.
      deliver({
        id: `adapter:${++adapterSerial}:inactivity`, name: "$inactivity",
        properties: {
          $duration_ms: at - lastInput, $frustration_type: "inactivity", $frustration_weight: 5,
          $page_group: pageGroup, $current_url: pagePath,
        },
      });
    }
    const totalVisible = visibleMs + (visible ? at - visibleStart : 0);
    if (pageClicks === 0 && totalVisible >= THRESHOLDS.zeroClickMs) {
      deliver({
        id: `adapter:${++adapterSerial}:zero_click_page`, name: "$zero_click_page",
        properties: {
          $frustration_type: "zero_click_page", $frustration_weight: 5,
          $page_group: pageGroup, $current_url: pagePath,
        },
      });
    }
    deliver({
      id: `adapter:${++adapterSerial}:score`, name: "$frustration_score",
      properties: {
        $frustration_score: 0, $frustration_counts: {}, $page_group: pageGroup, $current_url: pagePath,
      },
    });
    // Reset the detector without emitting a second leave. The adapter has
    // already reported this pageview; pageshow after bfcache starts fresh.
    send({ kind: "page", at, path: pagePath, group: pageGroup, silent: true });
  }
  listen(window, "pagehide", leavePage);
  listen(window, "pageshow", event => {
    if ((event as PageTransitionEvent).persisted && !stopped) page();
  });
  page();
  send({ kind: "visibility", at: now(), visible: document.visibilityState !== "hidden" });
  listen(document, "click", event => {
    try {
      input();
      const e = event as MouseEvent;
      const el = e.target instanceof Element ? e.target : (e.target as Node | null)?.parentElement;
      if (!el || isIgnored(el)) return;
      let target = targets.get(el);
      if (target === undefined) {
        target = ++sequence;
        targets.set(el, target);
      }
      const at = now();
      const sensitive = isSensitive(el);
      pageClicks++;
      send({
        kind: "click", at, id: ++sequence, target, x: e.clientX, y: e.clientY,
        rageExcluded: !!el.closest('input[type="number"], [role="spinbutton"], [data-turmeric-increment], [data-turmeric-stepper]'),
        deadExcluded: !!el.closest("input, select, textarea, label, [contenteditable], a[target=\"_blank\"]"),
        properties: {
          ...interaction(),$elements: buildElementChain(el, sensitive, options.maskAllText),
          $el_name: resolveElementName(el, sensitive, options.maskAllText),
        },
      });
      // The worker has no clock: its deadlines are ticks from this thread.
      deadlines.push(at + THRESHOLDS.deadMs);
      scheduleTick(at + THRESHOLDS.rageWindowMs);
      scheduleTick(at + THRESHOLDS.deadMs);
    } catch {
      // DOM capture fails closed.
    }
  });
  listen(document, "selectionchange", () => {
    if (!document.getSelection()?.isCollapsed) send({ kind: "selection", at: now() });
  });
  listen(document, "focusin", () => { input(); send({ kind: "activity", at: now() }); });
  listen(document, "scroll", () => {
    const at = now();
    touch(at);
    send({ kind: "scroll", at, y: window.scrollY });
    armIdle();
  });
  const offNetwork = onNetwork(send);

  const observer = new MutationObserver(records => {
    if (records.length) send({ kind: "mutation", at: now() });
  });
  observer.observe(document, { subtree: true, childList: true, attributes: true, characterData: true });

  const offError = onError(record => {
    if (record.kind === "exception" || record.kind === "unhandledrejection") {
      send({ kind: "error", at: Date.parse(record.ts) - performance.timeOrigin, uuid: record.uuid });
    }
  });
  const offNavigate = onNavigate(() => { send({ kind: "navigation", at: now() }); page(); });
  const offResponsive = installResponsiveErgonomics({
    enqueue: options.enqueue,
    maskAllText: options.maskAllText,
    setTimeout: options.setTimeout,
    clearTimeout: options.clearTimeout,
  });

  const stop = () => {
    stopped = true;
    for (const handle of timers) cancel(handle);
    timers.clear();
    observer.disconnect();
    offNetwork();
    offError();
    offNavigate();
    offResponsive();
    for (const remove of listeners) remove();
    worker?.terminate();
    if (blobUrl) URL.revokeObjectURL(blobUrl);
  };
  Reflect.set(globalThis, STOP_KEY, stop);
  return stop;
}

Reflect.set(globalThis, Symbol.for("turmeric.asset.frustration"), { installFrustration });
