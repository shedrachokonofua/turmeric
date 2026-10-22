import { enqueue } from "./capture.ts";
import {
  buildElementChain,
  extractDirectText,
  isIgnored,
  isSensitive,
  resolveElementName,
} from "./elements.ts";
import { redactText } from "./redact.ts";
import { touchSession } from "./session.ts";
import type { EventType } from "./wire.gen.ts";

const AUTOCAPTURE_EVENTS: EventType[] = [
  "click",
  "change",
  "submit",
  "copy",
  "cut",
  "paste",
];

export interface AutocaptureOptions {
  enqueue?: (eventName: string, properties: Record<string, unknown>) => void;
  touchSession?: () => void;
  doc?: Document;
  /** Remote-config `mask_all_text`: drop direct text, keep names and structure. */
  maskAllText?: boolean;
}

export function initAutocapture(options: AutocaptureOptions = {}): () => void {
  const doc = options.doc ?? (typeof document !== "undefined" ? document : null);
  if (!doc) {
    return () => {};
  }

  const emit = options.enqueue ?? enqueue;
  const touch = options.touchSession ?? touchSession;
  const maskAllText = options.maskAllText === true;

  function listener(event: Event): void {
    try {
      let target: Element | null = null;
      if (event.target instanceof Element) {
        target = event.target;
      } else if (event.target && "parentElement" in (event.target as Node)) {
        target = (event.target as Node).parentElement;
      }
      if (!target) {
        return;
      }

      if (isIgnored(target)) {
        return;
      }

      touch();

      const sensitive = isSensitive(target);
      const elements = buildElementChain(target, sensitive, maskAllText);

      let el_text: string | null = null;
      if (!sensitive && !maskAllText) {
        const direct = extractDirectText(target);
        if (direct.length > 0) {
          el_text = redactText(direct).slice(0, 255);
        }
      }

      const el_name = resolveElementName(target, sensitive, maskAllText);

      emit("$autocapture", {
        $event_type: event.type as EventType,
        $elements: elements,
        $el_name: el_name,
        $el_text: el_text,
      });
    } catch {
      // Fail-closed on unexpected DOM traversal errors
    }
  }

  const listenerOptions: AddEventListenerOptions = { capture: true, passive: true };

  for (const type of AUTOCAPTURE_EVENTS) {
    doc.addEventListener(type, listener, listenerOptions);
  }

  return () => {
    for (const type of AUTOCAPTURE_EVENTS) {
      doc.removeEventListener(type, listener, { capture: true } as EventListenerOptions);
    }
  };
}
