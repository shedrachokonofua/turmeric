import { buildElementChain, isIgnored, isSensitive, resolveElementName } from "./elements.ts";
import { onError } from "./errors.ts";
import { createDetector, type Fact, type Signal } from "./frustration-logic.ts";
import { onNetwork } from "./network.ts";

export const STOP_KEY = Symbol.for("turmeric.frustration.stop");
export function installFrustration(options: {
  enqueue: (name: string, properties: Record<string, unknown>) => void;
  maskAllText: boolean;
}): () => void {
  (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
  if (typeof document === "undefined") return () => {};
  let stopped = false, sequence = 0;
  const targets = new WeakMap<Element, number>();
  const seen = new Set<string>();
  const journal: Fact[] = [];
  let worker: Worker | undefined;
  let blobUrl: string | undefined;
  const emit = (signal: Signal) => {
    if (stopped || seen.has(signal.id)) return;
    seen.add(signal.id);
    if (seen.size > 1000) seen.delete(seen.values().next().value!);
    options.enqueue(signal.name, signal.properties);
  };
  let detect = createDetector(emit);
  const fallback = () => {
    worker?.terminate(); worker = undefined;
    if (blobUrl) { URL.revokeObjectURL(blobUrl); blobUrl = undefined; }
    detect = createDetector(emit);
    for (const fact of journal) detect(fact);
  };
  try {
    blobUrl = URL.createObjectURL(new Blob([
      `const detect = (${createDetector.toString()})(s => postMessage(s)); onmessage = e => detect(e.data);`,
    ], { type: "text/javascript" }));
    worker = new Worker(blobUrl);
    worker.onmessage = e => emit(e.data as Signal);
    worker.onerror = e => { e.preventDefault(); fallback(); };
    worker.onmessageerror = fallback;
  } catch { fallback(); }
  const send = (fact: Fact) => {
    if (stopped) return;
    journal.push(fact);
    while (journal.length > 2000 || (journal[0] && fact.at - journal[0].at > 30000)) journal.shift();
    if (worker) {
      try { worker.postMessage(fact); } catch { fallback(); }
    } else detect(fact);
  };
  const now = () => performance.now();
  const listeners: (() => void)[] = [];
  function listen(target: EventTarget, type: string, fn: EventListener) {
    target.addEventListener(type, fn, { capture: true, passive: true });
    listeners.push(() => target.removeEventListener(type, fn, true));
  }
  listen(document, "click", event => {
    try {
      const e = event as MouseEvent;
      const el = e.target instanceof Element ? e.target : (e.target as Node | null)?.parentElement;
      if (!el || isIgnored(el)) return;
      let target = targets.get(el);
      if (target === undefined) { target = ++sequence; targets.set(el, target); }
      const sensitive = isSensitive(el);
      send({ kind: "click", at: now(), id: ++sequence, target, x: e.clientX, y: e.clientY,
        rageExcluded: !!el.closest('input[type="number"], [role="spinbutton"], [data-turmeric-increment], [data-turmeric-stepper]'),
        deadExcluded: !!el.closest("input, select, textarea, label, [contenteditable]"),
        properties: { $elements: buildElementChain(el, sensitive, options.maskAllText),
          $el_name: resolveElementName(el, sensitive, options.maskAllText) } });
    } catch { /* DOM capture fails closed. */ }
  });
  listen(document, "selectionchange", () => {
    if (!document.getSelection()?.isCollapsed) send({ kind: "selection", at: now() });
  });
  for (const type of ["focusin", "scroll"]) listen(document, type, () => send({ kind: "activity", at: now() }));
  for (const type of ["popstate", "hashchange", "pagehide", "turmeric:navigation"]) {
    listen(window, type, () => send({ kind: "navigation", at: now() }));
  }
  const observer = new MutationObserver(records => {
    if (records.length) send({ kind: "mutation", at: now() });
  });
  observer.observe(document, { subtree: true, childList: true, attributes: true, characterData: true });
  const offNetwork = onNetwork(send);
  const offError = onError(record => {
    if (record.kind === "exception" || record.kind === "unhandledrejection") {
      send({ kind: "error", at: Date.parse(record.ts) - performance.timeOrigin, uuid: record.uuid });
    }
  });
  let href = location.href;
  const timer = setInterval(() => {
    if (location.href !== href) {
      href = location.href;
      send({ kind: "navigation", at: now() });
    }
    send({ kind: "tick", at: now() });
  }, 100);
  const stop = () => {
    stopped = true;
    clearInterval(timer); observer.disconnect(); offNetwork(); offError();
    for (const remove of listeners) remove();
    worker?.terminate();
    if (blobUrl) URL.revokeObjectURL(blobUrl);
  };
  Reflect.set(globalThis, STOP_KEY, stop);
  return stop;
}
