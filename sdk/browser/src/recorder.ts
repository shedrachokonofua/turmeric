import { record } from "rrweb";
import { createReplayDelivery } from "./replay-delivery.ts";
import { openReplayOutbox, type ReplayEvent, type ReplayChunkLoss } from "./replay-outbox.ts";
import type { Tokens } from "./token.ts";
import type { FetchLike, ScheduleRetry } from "./transport.ts";

export interface CanvasRegion { x: number; y: number; width: number; height: number }
export interface RecorderOptions {
  chunkIntervalMs?: number;
  onChunkLost?: (loss: ReplayChunkLoss) => void;
  onChunkUnsettled?: (unsettled: ReplayChunkLoss) => void;
  onBlocked?: (blocked: { reason: "queue_full" }) => void;
  partition: string;
  tokens: Tokens;
  ingestUrl: string;
  origin?: string;
  fetch?: FetchLike;
  sendBeacon?: (url: string, body: Blob) => boolean;
  schedule?: ScheduleRetry;
  session: () => string;
  sampled: () => boolean;
  active: () => boolean;
  shouldRecord?: () => boolean;
  maskAllText: boolean;
  canvas: boolean;
  maskRegions?: (canvas: HTMLCanvasElement) => CanvasRegion[] | null;
}
export interface Recorder {
  session(id: string): void;
  flush(): Promise<void>;
  finalHandoff(): void;
  stop(): void;
}

// Composed ancestry makes explicit masks a floor even inside shadow trees.
function composedParent(element: Element): Element | null {
  if (element.parentElement) return element.parentElement;
  const root = element.getRootNode();
  return root instanceof ShadowRoot ? root.host : null;
}

function ancestors(element: Element | null): Element[] {
  const result: Element[] = [];
  while (element) {
    result.push(element);
    element = composedParent(element);
  }
  return result;
}

const INPUT_SELECTOR = "input,textarea,select,[contenteditable]";
const MASK_OBSERVER_INIT: MutationObserverInit = {
  attributes: true,
  attributeFilter: ["data-turmeric-mask", "data-turmeric-unmask", "contenteditable"],
  childList: true,
  subtree: true,
};

function isHardMasked(element: Element): boolean {
  return element.hasAttribute("data-turmeric-mask") || element.matches(INPUT_SELECTOR);
}

function computeShouldMask(element: Element | null, all: boolean): boolean {
  const chain = ancestors(element);
  const masked = chain.some(node => node.hasAttribute("data-turmeric-mask"));
  const unmasked = chain.some(node => node.hasAttribute("data-turmeric-unmask"));
  const input = chain.some(node => node.matches(INPUT_SELECTOR));
  return masked || input || (all && !unmasked);
}

export interface MaskCache {
  mask(text: string, element: Element | null): string;
  disconnect(): void;
}

// Caches mask decisions per Element in a WeakMap, invalidated whenever mask
// attributes, contenteditable, or DOM parentage change (including observed shadow roots).
export function createMaskCache(all: boolean, root: Node | null = typeof document !== "undefined" ? document : null): MaskCache {
  let cache = new WeakMap<Element, boolean>();
  const observedRoots = new WeakSet<Node>();
  const observer = typeof MutationObserver === "function" && root
    ? new MutationObserver(() => { cache = new WeakMap(); })
    : null;
  const observeRoot = (node: Node | null) => {
    if (!observer || !node || observedRoots.has(node)) return;
    observedRoots.add(node);
    observer.observe(node, MASK_OBSERVER_INIT);
  };
  observeRoot(root);

  function shouldMask(element: Element | null): boolean {
    if (!element) return all;
    if (!observer) return computeShouldMask(element, all);
    if (observer.takeRecords().length > 0) cache = new WeakMap();
    const cached = cache.get(element);
    if (cached !== undefined) return cached;
    observeRoot(element.getRootNode());
    let result: boolean;
    if (isHardMasked(element)) {
      result = true;
    } else if (all && element.hasAttribute("data-turmeric-unmask")) {
      const parent = composedParent(element);
      if (parent && cache.get(parent) === false) {
        result = false;
      } else {
        let hard = false;
        for (let curr = parent; curr; curr = composedParent(curr)) {
          observeRoot(curr.getRootNode());
          if (isHardMasked(curr)) { hard = true; break; }
        }
        result = hard;
      }
    } else {
      result = shouldMask(composedParent(element));
    }
    cache.set(element, result);
    return result;
  }

  return {
    mask: (text, element) => shouldMask(element) ? text.replace(/\S/g, "*") : text,
    disconnect: () => { observer?.disconnect(); },
  };
}

export function maskText(text: string, element: Element | null, all: boolean): string {
  return computeShouldMask(element, all) ? text.replace(/\S/g, "*") : text;
}

export async function installRecorder(opts: RecorderOptions): Promise<Recorder | undefined> {
  const outbox = await openReplayOutbox(opts.partition, undefined, undefined, {
    onChunkLost: opts.onChunkLost,
    onChunkUnsettled: opts.onChunkUnsettled,
  });
  if (!opts.active() || !opts.sampled()) return;
  let stopped = false;
  let pausedForQueue = false;
  let stopRecord: (() => void) | undefined;
  let canvasTimer: number | NodeJS.Timeout | undefined;
  const maskCache = createMaskCache(opts.maskAllText);
  let epoch = 0;
  let id = opts.session();
  const delivery = createReplayDelivery({
    ...opts,
    outbox,
    onBlocked: (blocked) => {
      pausedForQueue = true;
      epoch++;
      stopRecord?.();
      stopRecord = undefined;
      opts.onBlocked?.(blocked);
    },
    onResume: () => {
      if (!pausedForQueue || stopped || !opts.active() || !opts.sampled()) return;
      pausedForQueue = false;
      epoch++;
      stopRecord?.();
      stopRecord = undefined;
      start();
    },
  });
  await delivery.beginSession(id);
  if (!opts.active()) { await delivery.stop(); return; }
  function emit(event: ReplayEvent, sourceEpoch = epoch) {
    if (stopped || pausedForQueue || !opts.active() || sourceEpoch !== epoch) return;
    const next = opts.session();
    if (next !== id) { controller.session(next); return; }
    if (event.type === 3 && opts.shouldRecord && !opts.shouldRecord()) return;
    if (sourceEpoch === epoch && opts.sampled()) void delivery.append(event);
  }
  function start() {
    const sourceEpoch = epoch;
    stopRecord = record({
      emit: event => emit(event, sourceEpoch),
      checkoutEveryNms: 60_000,
      checkoutEveryNth: 1000,
      inlineStylesheet: true,
      collectFonts: false,
      recordCrossOriginIframes: true,
      recordCanvas: false,
      maskAllInputs: true,
      blockSelector: "[data-turmeric-block]",
      maskTextSelector: "*",
      maskTextFn: (text, element) => maskCache.mask(text, element),
      maskInputFn: text => "*".repeat(text.length),
    });
  }
  const controller: Recorder = {
    session(next) {
      if (stopped || next === id) return;
      id = next;
      const pendingEpoch = ++epoch;
      stopRecord?.();
      stopRecord = undefined;
      void delivery.beginSession(id).then(() => {
        if (!stopped && !pausedForQueue && opts.active() && pendingEpoch === epoch && opts.sampled()) start();
      });
    },
    flush: () => delivery.flush(),
    finalHandoff: () => delivery.finalHandoff(),
    stop() { stopped = true; epoch++; stopRecord?.(); maskCache.disconnect(); clearInterval(canvasTimer); void delivery.stop(); },
  };
  start();
  // Never enable rrweb's raw canvas hooks: only sanitized bitmap frames enter
  // the standard rrweb canvas stream. Null/throw means no frame, not raw pixels.
  if (opts.canvas) canvasTimer = setInterval(() => {
    if (!opts.active() || !opts.sampled()) return;
    for (const canvas of document.querySelectorAll("canvas")) {
      if (ancestors(canvas).some(node => node.matches("[data-turmeric-block],[data-turmeric-mask]"))) continue;
      try {
        const regions = opts.maskRegions?.(canvas) ?? null;
        if (regions === null) continue;
        const mirrorId = record.mirror.getId(canvas);
        if (mirrorId < 0) continue;
        const copy = document.createElement("canvas");
        copy.width = canvas.width; copy.height = canvas.height;
        const context = copy.getContext("2d");
        if (!context) continue;
        context.drawImage(canvas, 0, 0);
        const rect = canvas.getBoundingClientRect();
        if (!rect.width || !rect.height) continue;
        context.fillStyle = "black";
        for (const region of regions) {
          if (![region.x, region.y, region.width, region.height].every(Number.isFinite) || region.width < 0 || region.height < 0) throw new Error("invalid canvas mask");
          context.fillRect(region.x * copy.width / rect.width, region.y * copy.height / rect.height,
            region.width * copy.width / rect.width, region.height * copy.height / rect.height);
        }
        emit({ type: 3, timestamp: Date.now(), data: { source: 9, id: mirrorId, type: 0, commands: [
          { property: "clearRect", args: [0, 0, copy.width, copy.height] },
          { property: "drawImage", args: [{ rr_type: "HTMLImageElement", src: copy.toDataURL() }, 0, 0] },
        ] } });
      } catch { /* Tainted canvas or unsafe masks: skip this frame. */ }
    }
  }, 250);
  return controller;
}

Reflect.set(globalThis, Symbol.for("turmeric.asset.recorder"), { installRecorder });
