import { afterEach, describe, expect, test } from "bun:test";
import { installResponsiveErgonomics, RESPONSIVE_THRESHOLDS } from "../src/responsive.ts";

interface Recorded {
  name: string;
  props: Record<string, unknown>;
  touchSession?: boolean;
}

function makeScheduler() {
  let nextId = 1;
  const pending = new Map<number, { fn: () => void; ms: number }>();
  return {
    setTimeout(fn: () => void, ms: number) {
      const id = nextId++;
      pending.set(id, { fn, ms });
      return id;
    },
    clearTimeout(id: unknown) {
      pending.delete(id as number);
    },
    flushAll() {
      const items = [...pending.entries()];
      pending.clear();
      for (const [, item] of items) item.fn();
    },
  };
}

function setViewport(width: number, height: number, screenWidth = width): void {
  Object.defineProperty(window, "innerWidth", { value: width, configurable: true });
  Object.defineProperty(window, "innerHeight", { value: height, configurable: true });
  Object.defineProperty(screen, "width", { value: screenWidth, configurable: true });
}

function mockRect(el: Element, rect: Partial<DOMRect>): void {
  const full = {
    x: rect.left ?? 0,
    y: rect.top ?? 0,
    left: rect.left ?? 0,
    top: rect.top ?? 0,
    right: rect.right ?? (rect.left ?? 0) + (rect.width ?? 0),
    bottom: rect.bottom ?? (rect.top ?? 0) + (rect.height ?? 0),
    width: rect.width ?? ((rect.right ?? 0) - (rect.left ?? 0)),
    height: rect.height ?? ((rect.bottom ?? 0) - (rect.top ?? 0)),
    toJSON: () => ({}),
  } as DOMRect;
  el.getBoundingClientRect = () => full;
}

const cleanups: Array<() => void> = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
  document.body.innerHTML = "";
  Object.defineProperty(document.documentElement, "scrollWidth", { value: 0, configurable: true });
  Object.defineProperty(document.body, "scrollWidth", { value: 0, configurable: true });
  Object.defineProperty(window, "visualViewport", { value: undefined, configurable: true });
  setViewport(1280, 720, 1280);
});

describe("responsive ergonomics", () => {
  test("detects horizontal_overflow and identifies the offending element", () => {
    setViewport(390, 844, 390);
    document.body.innerHTML = `<main><div id="wide-chart" class="chart">Wide</div></main>`;
    Object.defineProperty(document.documentElement, "scrollWidth", { value: 680, configurable: true });
    mockRect(document.getElementById("wide-chart")!, { left: 0, top: 40, width: 680, height: 200 });

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    sched.flushAll();
    const issue = events.find(e => e.props.$issue_kind === "horizontal_overflow");
    expect(issue).toBeDefined();
    expect(issue?.name).toBe("$responsive_issue");
    expect(issue?.touchSession).toBe(false);
    expect(issue?.props.$overflow_px).toBe(290);
    expect((issue?.props.$elements as Array<{ id?: string }>)[0]?.id).toBe("wide-chart");
  });

  test("detects mobile auto-zoomed viewport overflow when innerWidth exceeds screen.width", () => {
    setViewport(773, 739, 708);
    Object.defineProperty(document.documentElement, "scrollWidth", { value: 773, configurable: true });

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    sched.flushAll();
    const issue = events.find(e => e.props.$issue_kind === "horizontal_overflow");
    expect(issue).toBeDefined();
    expect(issue?.props.$overflow_px).toBe(65);
    expect(issue?.props.$viewport_zoomed).toBe(true);
  });

  test("detects chrome_crowding when sticky sidebar eats >35% of narrow viewport", () => {
    setViewport(390, 844, 390);
    document.body.innerHTML = `<aside id="nav-sidebar" style="position: sticky; top: 0;">Nav</aside>`;
    mockRect(document.getElementById("nav-sidebar")!, { left: 0, top: 0, width: 224, height: 844 });

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    sched.flushAll();
    const issue = events.find(e => e.props.$issue_kind === "chrome_crowding");
    expect(issue).toBeDefined();
    expect(issue?.props.$chrome_axis).toBe("width");
    expect(issue?.props.$chrome_px).toBe(224);
    expect(issue?.props.$chrome_ratio).toBe(0.57);
    expect((issue?.props.$elements as Array<{ id?: string }>)[0]?.id).toBe("nav-sidebar");
  });

  test("detects small_tap_target and crowded_tap_targets on narrow viewport, but stays silent on desktop", () => {
    document.body.innerHTML = `
      <div class="bar">
        <button id="btn-a"><span>A</span></button>
        <button id="btn-b">B</button>
      </div>
    `;
    const btnA = document.getElementById("btn-a")!;
    const btnB = document.getElementById("btn-b")!;
    mockRect(btnA, { left: 10, top: 10, width: 28, height: 24 });
    mockRect(btnB, { left: 40, top: 10, width: 28, height: 24 }); // gap = 2px

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    // Desktop click should NOT trigger mobile tap-target warnings.
    setViewport(1440, 900, 1440);
    btnA.querySelector("span")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    expect(events.length).toBe(0);

    // Narrow viewport tap should walk up from <span> to <button#btn-a> and flag both issues.
    setViewport(390, 844, 390);
    btnA.querySelector("span")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    expect(events.map(e => e.props.$issue_kind)).toEqual(["small_tap_target", "crowded_tap_targets"]);
    expect(events[0]?.props.$target_width).toBe(28);
    expect(events[0]?.props.$target_height).toBe(24);
    expect(events[1]?.props.$gap_px).toBe(2);

    // Second tap on same element on same route is deduped.
    btnA.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    expect(events.length).toBe(2);
  });

  test("detects input_auto_zoom when focused text input has font-size < 16px on mobile", () => {
    setViewport(390, 844, 390);
    document.body.innerHTML = `<input id="search" type="text" style="font-size: 12px;" />`;
    const input = document.getElementById("search")!;

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    input.dispatchEvent(new FocusEvent("focusin", { bubbles: true }));
    const issue = events.find(e => e.props.$issue_kind === "input_auto_zoom");
    expect(issue).toBeDefined();
    expect(issue?.props.$font_size_px).toBe(12);
    expect((issue?.props.$elements as Array<{ id?: string }>)[0]?.id).toBe("search");
  });

  test("detects pinch_zoom and keyboard_occlusion via visualViewport resize", () => {
    setViewport(390, 844, 390);
    document.body.innerHTML = `<input id="msg" type="text" style="font-size: 16px;" />`;
    const input = document.getElementById("msg")! as HTMLInputElement;
    mockRect(input, { left: 10, top: 620, width: 370, height: 44 });
    input.focus();

    const vv = new EventTarget() as EventTarget & { scale: number; height: number; offsetTop: number };
    vv.scale = 1.6;
    vv.height = 500; // dropped by 344px (keyboard open), input bottom=664 > 500
    vv.offsetTop = 0;
    Object.defineProperty(window, "visualViewport", { value: vv, configurable: true });

    const events: Recorded[] = [];
    const sched = makeScheduler();
    cleanups.push(installResponsiveErgonomics({
      enqueue: (name, props, opts) => events.push({ name, props, touchSession: opts?.touchSession }),
      maskAllText: false,
      setTimeout: sched.setTimeout,
      clearTimeout: sched.clearTimeout,
    }));

    vv.dispatchEvent(new Event("resize"));
    sched.flushAll();

    const pinch = events.find(e => e.props.$issue_kind === "pinch_zoom");
    const kbd = events.find(e => e.props.$issue_kind === "keyboard_occlusion");
    expect(pinch?.props.$zoom_scale).toBe(1.6);
    expect(kbd?.props.$occluded_px).toBe(164);
    expect(RESPONSIVE_THRESHOLDS.minTapTargetPx).toBe(36);
  });
});
