import { record } from "rrweb";
import { createReplayDelivery } from "./replay-delivery.ts";
import { openReplayOutbox, type ReplayEvent } from "./replay-outbox.ts";
import type { Tokens } from "./token.ts";
import type { FetchLike, ScheduleRetry } from "./transport.ts";

export interface CanvasRegion { x: number; y: number; width: number; height: number }
export interface RecorderOptions {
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
function ancestors(element: Element | null): Element[] {
  const result: Element[] = [];
  while (element) {
    result.push(element);
    element = element.parentElement ?? (element.getRootNode() instanceof ShadowRoot
      ? (element.getRootNode() as ShadowRoot).host : null);
  }
  return result;
}
export function maskText(text: string, element: Element | null, all: boolean): string {
  const chain = ancestors(element);
  const masked = chain.some(node => node.hasAttribute("data-turmeric-mask"));
  const unmasked = chain.some(node => node.hasAttribute("data-turmeric-unmask"));
  const input = chain.some(node => node.matches("input,textarea,select,[contenteditable]"));
  return masked || input || (all && !unmasked) ? text.replace(/\S/g, "*") : text;
}

export async function installRecorder(opts: RecorderOptions): Promise<Recorder | undefined> {
  const outbox = await openReplayOutbox(opts.partition);
  if (!opts.active() || !opts.sampled()) return;
  const delivery = createReplayDelivery({ ...opts, outbox });
  let id = opts.session();
  await delivery.beginSession(id);
  if (!opts.active()) return;
  let stopped = false;
  let stopRecord: (() => void) | undefined;
  let canvasTimer: number | NodeJS.Timeout | undefined;
  let epoch = 0;
  function emit(event: ReplayEvent, sourceEpoch = epoch) {
    if (stopped || !opts.active() || sourceEpoch !== epoch) return;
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
      maskTextFn: (text, element) => maskText(text, element, opts.maskAllText),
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
        if (!stopped && opts.active() && pendingEpoch === epoch && opts.sampled()) start();
      });
    },
    flush: () => delivery.flush(),
    finalHandoff: () => delivery.finalHandoff(),
    stop() { stopped = true; epoch++; stopRecord?.(); clearInterval(canvasTimer); void delivery.flush(); },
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
