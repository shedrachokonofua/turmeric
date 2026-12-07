import { buildElementChain, isIgnored, isSensitive, resolveElementName } from "./elements.ts";
import { onNavigate } from "./navigation.ts";
import { redactUrl } from "./redact.ts";
import type { FrustrationEnqueueOptions } from "./frustration.ts";

const ID_SEGMENT = /\/(?:\d+|[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{16,})(?=\/|$)/gi;

const INTERACTIVE_SELECTOR =
  "button, a[href], input:not([type=\"hidden\"]), select, textarea, summary, " +
  "[role=\"button\"], [role=\"link\"], [role=\"tab\"], [role=\"checkbox\"], [role=\"switch\"]";

const CHROME_SELECTOR =
  "header, nav, aside, footer, [role=\"banner\"], [role=\"navigation\"], [role=\"complementary\"]";

const NON_TEXT_INPUT_TYPES = new Set([
  "button", "checkbox", "color", "file", "hidden", "image", "radio", "range", "reset", "submit",
]);

const SKIP_OVERFLOW_TAGS = new Set(["SCRIPT", "STYLE", "TEMPLATE", "NOSCRIPT", "HEAD", "META", "LINK"]);

export const RESPONSIVE_THRESHOLDS = {
  narrowViewportPx: 820,
  overflowNarrowPx: 4,
  overflowWidePx: 8,
  minTapTargetPx: 36,
  crowdedGapPx: 6,
  crowdedTargetCeilingPx: 40,
  minInputFontSizePx: 16,
  pinchZoomScale: 1.25,
  chromeWidthRatio: 0.35,
  chromeHeightRatio: 0.30,
  keyboardMinDropPx: 120,
  layoutSettleMs: 600,
  resizeDebounceMs: 500,
  pinchDebounceMs: 400,
  keyboardSettleMs: 350,
  maxWalkElements: 400,
  maxChromeElements: 40,
  maxSiblingCheck: 12,
} as const;

export type ResponsiveIssueKind =
  | "horizontal_overflow"
  | "chrome_crowding"
  | "small_tap_target"
  | "crowded_tap_targets"
  | "pinch_zoom"
  | "input_auto_zoom"
  | "keyboard_occlusion";

export interface ResponsiveErgonomicsOptions {
  enqueue: (name: string, properties: Record<string, unknown>, options?: FrustrationEnqueueOptions) => void;
  maskAllText: boolean;
  setTimeout?: (run: () => void, ms: number) => unknown;
  clearTimeout?: (handle: unknown) => void;
}

function isNarrowOrTouch(): boolean {
  if (typeof window === "undefined") return false;
  if (window.innerWidth > 0 && window.innerWidth <= RESPONSIVE_THRESHOLDS.narrowViewportPx) return true;
  try {
    return typeof window.matchMedia === "function" && window.matchMedia("(pointer: coarse)").matches;
  } catch {
    return false;
  }
}

function elementKey(el: Element | null): string {
  if (!el) return "document";
  const tag = el.tagName.toLowerCase();
  const id = el.id ? `#${el.id}` : "";
  const cls = typeof el.className === "string"
    ? el.className.trim().split(/\s+/).filter(Boolean).slice(0, 3).map(c => `.${c}`).join("")
    : "";
  return `${tag}${id}${cls}`;
}

function isHiddenStyle(style: CSSStyleDeclaration): boolean {
  return style.display === "none" || style.visibility === "hidden" || style.opacity === "0";
}

function clipsHorizontal(style: CSSStyleDeclaration): boolean {
  const ox = style.overflowX || style.overflow;
  return ox === "hidden" || ox === "clip" || ox === "auto" || ox === "scroll";
}

function findOverflowOffender(viewportWidth: number, threshold: number): { el: Element | null; overflowPx: number } {
  const root = document.body;
  if (!root) return { el: null, overflowPx: 0 };

  let worstEl: Element | null = null;
  let worstOverflow = 0;
  let visited = 0;
  const stack: Element[] = [root];

  while (stack.length > 0 && visited < RESPONSIVE_THRESHOLDS.maxWalkElements) {
    const el = stack.pop()!;
    if (SKIP_OVERFLOW_TAGS.has(el.tagName)) continue;
    visited++;

    let style: CSSStyleDeclaration | null = null;
    try {
      style = getComputedStyle(el);
    } catch {
      style = null;
    }
    if (style && isHiddenStyle(style)) continue;

    if (el !== root) {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        const overflow = rect.right - viewportWidth;
        if (overflow > threshold && overflow >= worstOverflow) {
          worstOverflow = overflow;
          worstEl = el;
        }
      }
    }

    // Do not descend into SVG internals or intentionally clipped/scrollable containers.
    if (el.tagName === "SVG" || el.tagName === "svg") continue;
    if (el !== root && style && clipsHorizontal(style)) continue;

    const children = el.children;
    for (let i = children.length - 1; i >= 0; i--) {
      const child = children[i];
      if (child) stack.push(child);
    }
  }

  return { el: worstEl, overflowPx: Math.round(worstOverflow) };
}

function rectGap(a: DOMRect, b: DOMRect): number | null {
  const horizOverlap = Math.min(a.right, b.right) - Math.max(a.left, b.left);
  const vertOverlap = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
  if (horizOverlap <= 0 && vertOverlap <= 0) return null;
  const dx = Math.max(0, b.left - a.right, a.left - b.right);
  const dy = Math.max(0, b.top - a.bottom, a.top - b.bottom);
  return Math.max(dx, dy);
}

/**
 * Passive + interaction-triggered Responsive Ergonomics detector.
 * Captures concrete layout and touch-ergonomic defects across phones, foldables,
 * tablets, and narrow windows as `$responsive_issue` events.
 */
export function installResponsiveErgonomics(options: ResponsiveErgonomicsOptions): () => void {
  if (typeof document === "undefined" || typeof window === "undefined") return () => {};

  let stopped = false;
  let lastPointerType = "";
  let pagePath = location.pathname;
  let pageGroup = redactUrl(pagePath.replace(ID_SEGMENT, "/:id"));
  const emitted = new Set<string>();
  const timers = new Set<unknown>();
  const listeners: Array<() => void> = [];

  const later = options.setTimeout ?? ((run, ms) => setTimeout(run, ms));
  const cancel = options.clearTimeout ?? ((handle) => clearTimeout(handle as number));

  function listen(target: EventTarget, type: string, fn: EventListener, capture = true): void {
    target.addEventListener(type, fn, { capture, passive: true });
    listeners.push(() => target.removeEventListener(type, fn, { capture }));
  }

  function schedule(run: () => void, ms: number): unknown {
    let handle: unknown;
    handle = later(() => {
      timers.delete(handle);
      if (!stopped) run();
    }, ms);
    timers.add(handle);
    return handle;
  }

  function clearTimer(handle: unknown): void {
    if (handle === undefined) return;
    timers.delete(handle);
    cancel(handle);
  }

  function emit(
    kind: ResponsiveIssueKind,
    el: Element | null,
    extra: Record<string, unknown>,
    touchSession: boolean,
  ): void {
    if (stopped) return;
    const key = `${pagePath}|${kind}|${elementKey(el)}`;
    if (emitted.has(key)) return;
    emitted.add(key);

    const props: Record<string, unknown> = {
      $issue_kind: kind,
      $pathname: pagePath,
      $page_group: pageGroup,
      $viewport_width: Math.round(window.innerWidth || 0),
      $viewport_height: Math.round(window.innerHeight || 0),
      $screen_width: Math.round(screen?.width || 0),
      ...extra,
    };

    if (el && !isIgnored(el)) {
      const sensitive = isSensitive(el);
      props.$elements = buildElementChain(el, sensitive, options.maskAllText);
      props.$el_name = resolveElementName(el, sensitive, options.maskAllText);
    }

    options.enqueue("$responsive_issue", props, { touchSession });
  }

  function checkLayout(): void {
    if (stopped || document.visibilityState === "hidden") return;
    try {
      const vw = window.innerWidth || 0;
      const vh = window.innerHeight || 0;
      if (vw <= 0 || vh <= 0) return;

      const narrow = isNarrowOrTouch();
      const docEl = document.documentElement;
      const scrollWidth = Math.max(docEl?.scrollWidth || 0, document.body?.scrollWidth || 0);
      const threshold = narrow
        ? RESPONSIVE_THRESHOLDS.overflowNarrowPx
        : RESPONSIVE_THRESHOLDS.overflowWidePx;

      // 1. Horizontal overflow (including mobile auto-zoomed layout viewport > screen.width).
      const docOverflow = scrollWidth - vw;
      const screenW = screen?.width || 0;
      const zoomedOverflow = narrow && screenW > 0 && screenW <= 900 ? vw - screenW : 0;

      if (docOverflow > threshold) {
        const offender = findOverflowOffender(vw, threshold);
        emit(
          "horizontal_overflow",
          offender.el,
          {
            $overflow_px: Math.max(Math.round(docOverflow), offender.overflowPx),
            $scroll_width: Math.round(scrollWidth),
          },
          false,
        );
      } else if (zoomedOverflow > RESPONSIVE_THRESHOLDS.overflowNarrowPx) {
        emit(
          "horizontal_overflow",
          null,
          {
            $overflow_px: Math.round(zoomedOverflow),
            $scroll_width: Math.round(scrollWidth),
            $viewport_zoomed: true,
          },
          false,
        );
      }

      // 2. Sticky/fixed chrome crowding on narrow viewports.
      if (narrow && vw <= RESPONSIVE_THRESHOLDS.narrowViewportPx) {
        const nodes = document.querySelectorAll(CHROME_SELECTOR);
        let sidePx = 0;
        let topBottomPx = 0;
        let worstSideEl: Element | null = null;
        let worstSidePx = 0;
        let worstBarEl: Element | null = null;
        let worstBarPx = 0;

        const limit = Math.min(nodes.length, RESPONSIVE_THRESHOLDS.maxChromeElements);
        for (let i = 0; i < limit; i++) {
          const el = nodes[i]!;
          if (isIgnored(el)) continue;
          let style: CSSStyleDeclaration;
          try {
            style = getComputedStyle(el);
          } catch {
            continue;
          }
          if (isHiddenStyle(style)) continue;
          if (style.position !== "fixed" && style.position !== "sticky") continue;

          const rect = el.getBoundingClientRect();
          if (rect.width <= 0 || rect.height <= 0) continue;
          // Ignore off-screen drawers and full-screen backdrops/modals.
          if (rect.right <= 0 || rect.left >= vw || rect.bottom <= 0 || rect.top >= vh) continue;
          if (rect.width >= vw * 0.9 && rect.height >= vh * 0.9) continue;

          if (rect.height >= vh * 0.5 && rect.width < vw * 0.9) {
            sidePx += rect.width;
            if (rect.width > worstSidePx) {
              worstSidePx = rect.width;
              worstSideEl = el;
            }
          } else if (rect.width >= vw * 0.6 && rect.height < vh * 0.7) {
            topBottomPx += rect.height;
            if (rect.height > worstBarPx) {
              worstBarPx = rect.height;
              worstBarEl = el;
            }
          }
        }

        const sideRatio = sidePx / vw;
        if (sideRatio > RESPONSIVE_THRESHOLDS.chromeWidthRatio && worstSideEl) {
          emit(
            "chrome_crowding",
            worstSideEl,
            {
              $chrome_axis: "width",
              $chrome_px: Math.round(sidePx),
              $chrome_ratio: Math.round(sideRatio * 100) / 100,
            },
            false,
          );
        }

        const barRatio = topBottomPx / vh;
        if (barRatio > RESPONSIVE_THRESHOLDS.chromeHeightRatio && worstBarEl) {
          emit(
            "chrome_crowding",
            worstBarEl,
            {
              $chrome_axis: "height",
              $chrome_px: Math.round(topBottomPx),
              $chrome_ratio: Math.round(barRatio * 100) / 100,
            },
            false,
          );
        }
      }
    } catch {
      // Fail closed.
    }
  }

  let layoutTimer: unknown;
  function scheduleLayoutCheck(ms: number): void {
    clearTimer(layoutTimer);
    layoutTimer = schedule(checkLayout, ms);
  }

  function onRouteChange(): void {
    pagePath = location.pathname;
    pageGroup = redactUrl(pagePath.replace(ID_SEGMENT, "/:id"));
    emitted.clear();
    scheduleLayoutCheck(RESPONSIVE_THRESHOLDS.layoutSettleMs);
  }

  // Track pointer type so touch taps are always audited even on wide tablets.
  listen(document, "pointerdown", event => {
    const pt = (event as PointerEvent).pointerType;
    if (typeof pt === "string") lastPointerType = pt;
  });

  // 3 & 4. Small tap targets and crowded sibling tap targets.
  listen(document, "click", event => {
    try {
      if (lastPointerType !== "touch" && !isNarrowOrTouch()) return;
      const raw = event.target instanceof Element ? event.target : (event.target as Node | null)?.parentElement;
      if (!raw || isIgnored(raw)) return;
      const target = raw.closest(INTERACTIVE_SELECTOR);
      if (!target || isIgnored(target)) return;

      const rect = target.getBoundingClientRect();
      if (rect.width <= 0 || rect.height <= 0) return;

      const w = Math.round(rect.width);
      const h = Math.round(rect.height);
      if (rect.width < RESPONSIVE_THRESHOLDS.minTapTargetPx || rect.height < RESPONSIVE_THRESHOLDS.minTapTargetPx) {
        emit(
          "small_tap_target",
          target,
          { $target_width: w, $target_height: h },
          true,
        );
      }

      const parent = target.parentElement;
      if (parent) {
        const siblings = parent.children;
        const limit = Math.min(siblings.length, RESPONSIVE_THRESHOLDS.maxSiblingCheck);
        let minGap = Infinity;
        for (let i = 0; i < limit; i++) {
          const sib = siblings[i]!;
          if (sib === target || isIgnored(sib)) continue;
          const sibTarget: Element | null = sib.matches(INTERACTIVE_SELECTOR) ? sib : sib.querySelector(INTERACTIVE_SELECTOR);
          if (!sibTarget || sibTarget === target || target.contains(sibTarget) || sibTarget.contains(target)) continue;
          const srect = sibTarget.getBoundingClientRect();
          if (srect.width <= 0 || srect.height <= 0) continue;
          const gap = rectGap(rect, srect);
          if (gap === null) continue;
          const eitherSmall =
            rect.width < RESPONSIVE_THRESHOLDS.crowdedTargetCeilingPx ||
            rect.height < RESPONSIVE_THRESHOLDS.crowdedTargetCeilingPx ||
            srect.width < RESPONSIVE_THRESHOLDS.crowdedTargetCeilingPx ||
            srect.height < RESPONSIVE_THRESHOLDS.crowdedTargetCeilingPx;
          if (eitherSmall && gap < RESPONSIVE_THRESHOLDS.crowdedGapPx && gap < minGap) {
            minGap = gap;
          }
        }
        if (minGap < RESPONSIVE_THRESHOLDS.crowdedGapPx) {
          emit(
            "crowded_tap_targets",
            target,
            { $gap_px: Math.round(minGap), $target_width: w, $target_height: h },
            true,
          );
        }
      }
    } catch {
      // Fail closed.
    }
  });

  // 5. Input auto-zoom trap (font-size < 16px on mobile/narrow focus).
  listen(document, "focusin", event => {
    try {
      if (!isNarrowOrTouch()) return;
      const el = event.target instanceof Element ? event.target : null;
      if (!el || isIgnored(el)) return;
      const tag = el.tagName;
      if (tag !== "INPUT" && tag !== "TEXTAREA" && tag !== "SELECT") return;
      if (tag === "INPUT") {
        const t = (el.getAttribute("type") || "text").toLowerCase();
        if (NON_TEXT_INPUT_TYPES.has(t)) return;
      }
      const fontSize = parseFloat(getComputedStyle(el).fontSize);
      if (Number.isFinite(fontSize) && fontSize > 0 && fontSize < RESPONSIVE_THRESHOLDS.minInputFontSizePx) {
        emit(
          "input_auto_zoom",
          el,
          { $font_size_px: Math.round(fontSize * 10) / 10 },
          true,
        );
      }
    } catch {
      // Fail closed.
    }
  });

  // 6 & 7. Pinch-zoom frustration and virtual keyboard input occlusion.
  let pinchTimer: unknown;
  let keyboardTimer: unknown;
  const vv = window.visualViewport;
  if (vv) {
    listen(vv, "resize", () => {
      try {
        const scale = vv.scale || 1;
        if (scale >= RESPONSIVE_THRESHOLDS.pinchZoomScale && (isNarrowOrTouch() || window.innerWidth <= 900)) {
          clearTimer(pinchTimer);
          pinchTimer = schedule(() => {
            const currentScale = vv.scale || 1;
            if (currentScale >= RESPONSIVE_THRESHOLDS.pinchZoomScale) {
              emit(
                "pinch_zoom",
                null,
                { $zoom_scale: Math.round(currentScale * 100) / 100 },
                true,
              );
            }
          }, RESPONSIVE_THRESHOLDS.pinchDebounceMs);
        }

        const heightDrop = (window.innerHeight || 0) - vv.height;
        if (isNarrowOrTouch() && heightDrop >= RESPONSIVE_THRESHOLDS.keyboardMinDropPx) {
          clearTimer(keyboardTimer);
          keyboardTimer = schedule(() => {
            const active = document.activeElement;
            if (!(active instanceof Element) || isIgnored(active)) return;
            const tag = active.tagName;
            if (tag !== "INPUT" && tag !== "TEXTAREA" && tag !== "SELECT") return;
            const rect = active.getBoundingClientRect();
            const visibleBottom = (vv.offsetTop || 0) + vv.height;
            const occluded = rect.bottom - visibleBottom;
            if (occluded > 4) {
              emit(
                "keyboard_occlusion",
                active,
                { $occluded_px: Math.round(occluded) },
                true,
              );
            }
          }, RESPONSIVE_THRESHOLDS.keyboardSettleMs);
        }
      } catch {
        // Fail closed.
      }
    }, false);
  }

  listen(window, "resize", () => scheduleLayoutCheck(RESPONSIVE_THRESHOLDS.resizeDebounceMs), false);
  const offNavigate = onNavigate(onRouteChange);
  scheduleLayoutCheck(RESPONSIVE_THRESHOLDS.layoutSettleMs);

  return () => {
    stopped = true;
    for (const handle of timers) cancel(handle);
    timers.clear();
    offNavigate();
    for (const remove of listeners) remove();
  };
}
