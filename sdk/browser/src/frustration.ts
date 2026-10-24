import { buildElementChain, isIgnored, isSensitive, resolveElementName } from "./elements.ts";
import { onError } from "./errors.ts";
import { createDetector, THRESHOLDS, type Fact, type Signal } from "./frustration-logic.ts";
import { onNavigate } from "./navigation.ts";
import { onNetwork } from "./network.ts";

export const STOP_KEY = Symbol.for("turmeric.frustration.stop");

export interface FrustrationOptions {
  enqueue: (name: string, properties: Record<string, unknown>) => void;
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
  const journal: Fact[] = [];
  const now = options.now ?? (() => performance.now());
  const later = options.setTimeout ?? ((run, ms) => setTimeout(run, ms));
  const cancel = options.clearTimeout ?? ((handle) => clearTimeout(handle as number));
  let worker: Worker | undefined;
  let blobUrl: string | undefined;
  let factSequence = 0;
  let pageScore = 0;
  let pageCounts: Record<string, number> = {};

  const emit = (signal: Signal) => {
    if (stopped || seen.has(signal.id)) return;
    seen.add(signal.id);
    if (seen.size > 1000) seen.delete(seen.values().next().value!);
    if (signal.name === "$frustration_score") {
      signal.properties.$frustration_score = pageScore;
      signal.properties.$frustration_counts = { ...pageCounts };
      pageScore = 0; pageCounts = {};
    } else {
      const type = String(signal.properties.$frustration_type);
      pageCounts[type] = (pageCounts[type] ?? 0) + 1;
      pageScore = Math.min(100, pageScore + Number(signal.properties.$frustration_weight ?? 0));
    }
    options.enqueue(signal.name, signal.properties);
  };
  let detect = createDetector(emit, THRESHOLDS);
  const fallback = () => {
    worker?.terminate();
    worker = undefined;
    if (blobUrl) {
      URL.revokeObjectURL(blobUrl);
      blobUrl = undefined;
    }
    detect = createDetector(emit, THRESHOLDS);
    for (const fact of journal) detect(fact);
  };
  try {
    blobUrl = URL.createObjectURL(new Blob([
      `const limits = ${JSON.stringify(THRESHOLDS)}; const detect = (${createDetector.toString()})(s => postMessage(s), limits); onmessage = e => detect(e.data);`,
    ], { type: "text/javascript" }));
    worker = new Worker(blobUrl);
    worker.onmessage = e => emit(e.data as Signal);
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
  function input(): void { send({ kind: "input", at: now() }); armIdle(); }
  listen(document, "pointermove", event => {
    const e = event as PointerEvent;
    send({ kind: "pointer", at: now(), x: e.clientX, y: e.clientY }); armIdle();
  });
  for (const type of ["pointerover", "pointerout"]) listen(document, type, event => {
    const el = event.target;
    if (!(el instanceof Element) || isIgnored(el)) return;
    if (el.contains((event as MouseEvent).relatedTarget as Node | null)) return;
    send({ kind: "hover", at: now(), target: targetId(el), entered: type === "pointerover" }); armIdle();
  });
  listen(document, "input", event => {
    input();
    const el = event.target;
    if (!(el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) || isIgnored(el) || isSensitive(el)) return;
    send({ kind: "field", at: now(), target: targetId(el), empty: el.value.length === 0 });
  });
  listen(document, "keydown", input);
  listen(document, "visibilitychange", () => {
    send({ kind: "visibility", at: now(), visible: document.visibilityState !== "hidden" }); armIdle();
  });
  function page(): void {
    send({ kind: "page", at: now(), path: location.pathname }); armIdle();
  }
  listen(window, "pagehide", () => {
    // Unload cannot wait for a worker message. Replay before transport flush.
    if (worker) fallback();
    send({ kind: "leave", at: now() });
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
      send({
        kind: "click", at, id: ++sequence, target, x: e.clientX, y: e.clientY,
        rageExcluded: !!el.closest('input[type="number"], [role="spinbutton"], [data-turmeric-increment], [data-turmeric-stepper]'),
        deadExcluded: !!el.closest("input, select, textarea, label, [contenteditable]"),
        properties: {
          $elements: buildElementChain(el, sensitive, options.maskAllText),
          $el_name: resolveElementName(el, sensitive, options.maskAllText),
        },
      });
      // The worker has no clock: its deadlines are ticks from this thread.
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
  listen(document, "scroll", () => { send({ kind: "scroll", at: now(), y: window.scrollY }); armIdle(); });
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

  const stop = () => {
    stopped = true;
    for (const handle of timers) cancel(handle);
    timers.clear();
    observer.disconnect();
    offNetwork();
    offError();
    offNavigate();
    for (const remove of listeners) remove();
    worker?.terminate();
    if (blobUrl) URL.revokeObjectURL(blobUrl);
  };
  Reflect.set(globalThis, STOP_KEY, stop);
  return stop;
}
