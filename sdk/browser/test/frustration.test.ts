import { describe, expect, spyOn, test } from "bun:test";
import { installFrustration, STOP_KEY } from "../src/frustration.ts";
import type { FrustrationEnqueueOptions } from "../src/frustration.ts";
import type { Event } from "../src/wire.gen.ts";
import { createDetector, THRESHOLDS } from "../src/frustration-logic.ts";
import type { ClickFact, Fact, Signal } from "../src/frustration-logic.ts";
import { init } from "../src/index.ts";
import { Window } from "happy-dom";
import { initNavigationFacts } from "../src/navigation.ts";
import { createMemoryOutbox } from "../src/outbox.ts";

function harness() {
  const signals: Signal[] = [];
  const send = createDetector(signal => signals.push(signal), THRESHOLDS);
  let id = 0;
  return {
    signals,
    send,
    click(at: number, overrides: Partial<ClickFact> = {}) {
      send({ kind: "click", at, id: ++id, target: 1, x: 0, y: 0,
        properties: { $el_name: "Pay" }, rageExcluded: false, deadExcluded: false, ...overrides });
    },
    tick(at: number) {
      send({ kind: "tick", at });
    },
  };
}

describe("frustration fake monotonic clock", () => {
  test("rage includes 1000 ms and 30 px, carries clicked properties", () => {
    const h = harness();
    h.click(0); h.click(500); h.click(1000, { x: 30 }); h.tick(1000);
    expect(h.signals.map(s => s.name)).toEqual(["$rageclick"]);
    expect(h.signals[0]!.properties).toMatchObject({ $el_name: "Pay", $frustration_type: "rageclick", $click_id: 1 });
    h.tick(2000);
    expect(h.signals.filter(s => s.name === "$rageclick")).toHaveLength(1);
  });
  for (const variant of ["time", "radius", "target", "stepper", "navigation", "selection"] as const) {
    test(`rage suppression: ${variant}`, () => {
      const h = harness();
      const excluded = variant === "stepper";
      h.click(0, { rageExcluded: excluded }); h.click(500, { rageExcluded: excluded });
      h.click(variant === "time" ? 1001 : 999, {
        rageExcluded: excluded, x: variant === "radius" ? 31 : 0, target: variant === "target" ? 2 : 1,
      });
      if (variant === "navigation" || variant === "selection") h.send({ kind: variant, at: 999 });
      h.tick(1100);
      expect(h.signals).toEqual([]);
    });
  }
  test("dead at 2500; late first response becomes slow only beyond 3000", () => {
    for (const response of [2499, 2500, 3000, 3001]) {
      const h = harness(); h.click(0); h.tick(2499);
      expect(h.signals).toEqual([]);
      if (response <= 2500) h.send({ kind: "mutation", at: response });
      h.tick(2500);
      if (response > 2500) h.send({ kind: "mutation", at: response });
      expect(h.signals.map(s => s.name)).toEqual(response <= 2500 ? [] : response === 3000 ? ["$dead_click"] : ["$dead_click", "$slow_click"]);
      h.send({ kind: "mutation", at: 4000 });
      expect(h.signals.filter(s => s.name === "$slow_click")).toHaveLength(response > 3000 ? 1 : 0);
    }
  });
  for (const kind of ["mutation", "navigation", "selection", "activity", "start", "input"] as const) {
    test(`dead suppression: ${kind}`, () => {
      const h = harness(); h.click(0, { deadExcluded: kind === "input" });
      if (kind === "start") h.send({ kind, at: 2400, uuid: "request" });
      else if (kind !== "input") h.send({ kind, at: 500 });
      h.tick(2500);
      expect(h.signals).toEqual([]);
    });
  }
  test("error occurrences use inclusive click window and retain UUID", () => {
    const h = harness(); h.click(100);
    for (const at of [99, 1100, 1101]) h.send({ kind: "error", at, uuid: "error" });
    expect(h.signals.map(s => s.properties.$error_uuid)).toEqual(["error"]);
  });
  test("API window is request start, not completion; success excluded", () => {
    const h = harness(); h.click(100);
    const facts: Fact[] = [
      { kind: "start", at: 2100, uuid: "bad" },
      { kind: "start", at: 2101, uuid: "late" },
      { kind: "start", at: 2100, uuid: "ok" },
      { kind: "end", at: 6000, uuid: "ok", failed: false },
      { kind: "end", at: 6000, uuid: "late", failed: true },
      { kind: "end", at: 6000, uuid: "bad", failed: true, trace_id: "trace" },
    ];
    for (const fact of facts) h.send(fact);
    expect(h.signals[0]!.properties).toMatchObject({
      $el_name: "Pay", $frustration_type: "api_error_click", $click_id: 1, $click_ts: 100,
      $network_uuid: "bad", $trace_id: "trace", $frustration_weight: 25,
    });
  });
});

test("blocked-worker fallback emits and feature-off reinit stops capture", async () => {
  const emitted: Signal[] = [];
  const original = globalThis.Worker;
  globalThis.Worker = class { constructor() { throw new Error("CSP"); } } as unknown as typeof Worker;
  let at = 0;
  let nextHandle = 0;
  const timers = new Map<number, { due: number; run: () => void }>();
  const advance = (ms: number) => {
    at += ms;
    for (const [handle, timer] of [...timers].sort((a, b) => a[1].due - b[1].due)) {
      if (timer.due <= at) {
        timers.delete(handle);
        timer.run();
      }
    }
  };
  let stop: (() => void) | undefined;
  try {
    document.body.innerHTML = '<button data-turmeric-name="Pay">Pay</button>';
    stop = installFrustration({
      maskAllText: false,
      now: () => at,
      setTimeout: (run, ms) => {
        const handle = ++nextHandle;
        timers.set(handle, { due: at + ms, run });
        return handle;
      },
      clearTimeout: handle => { timers.delete(handle as number); },
      enqueue: (name, properties) => emitted.push({ id: "", name, properties }),
    });
    for (let i = 0; i < 3; i++) document.querySelector("button")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    advance(1000);
    expect(emitted.map(s => s.name)).toEqual(["$rageclick"]);
    expect(emitted[0]!.properties.$el_name).toBe("Pay");
    await init({ token: "tmt1.payload.signature", ingestUrl: "https://ingest.example.test",
      features: { frustration: false, vitals: false, network: false, errors: false, console: false,
        autocapture: false, navigation: false },
      outbox: createMemoryOutbox(), setInterval: () => 0,
      fetch: async () => new Response(null, { status: 200 }) });
    expect(timers.size).toBe(0);
    emitted.length = 0;
    for (let i = 0; i < 3; i++) document.querySelector("button")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    advance(3000);
    expect(emitted).toEqual([]);
  } finally {
    stop?.();
    (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
    globalThis.Worker = original;
    document.body.innerHTML = "";
  }
});

test("navigation facts suppress dead and rage clicks when navigation events are off", async () => {
  const original = globalThis.Worker;
  globalThis.Worker = class { constructor() { throw new Error("CSP"); } } as unknown as typeof Worker;
  const emitted: Signal[] = [];
  let at = 0;
  let nextHandle = 0;
  const timers = new Map<number, { due: number; run: () => void }>();
  const advance = (ms: number) => {
    at += ms;
    for (const [handle, timer] of [...timers].sort((a, b) => a[1].due - b[1].due)) {
      if (timer.due <= at) {
        timers.delete(handle);
        timer.run();
      }
    }
  };
  const win = new Window({ url: "https://example.test/" });
  const stopFacts = initNavigationFacts({ win: win as unknown as globalThis.Window });
  let stop: (() => void) | undefined;
  try {
    document.body.innerHTML = '<button>Pay</button>';
    // An isolated history producer avoids observers installed by other init tests.
    stop = installFrustration({
      maskAllText: false,
      now: () => at,
      setTimeout: (run, ms) => {
        const handle = ++nextHandle;
        timers.set(handle, { due: at + ms, run });
        return handle;
      },
      clearTimeout: handle => { timers.delete(handle as number); },
      enqueue: (name, properties) => emitted.push({ id: "", name, properties }),
    });
    for (let i = 0; i < 3; i++) {
      document.querySelector("button")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
      advance(100);
    }
    win.history.pushState({}, "", "/next");
    advance(700);
    expect(emitted.map(s => s.name)).toEqual(["$frustration_score"]);
    advance(1500);
    expect(emitted.map(s => s.name)).toEqual(["$frustration_score"]);
  } finally {
    stop?.();
    stopFacts();
    await win.happyDOM.close();
    globalThis.Worker = original;
    document.body.innerHTML = "";
  }
});

type Captured = { signal: Signal; options?: FrustrationEnqueueOptions };

function synchronousWorker(): typeof Worker {
  return class {
    onmessage: ((event: MessageEvent) => void) | null = null;
    onerror: ((event: ErrorEvent) => void) | null = null;
    onmessageerror: (() => void) | null = null;
    private detect: (fact: Fact) => void;
    constructor() {
      this.detect = createDetector(signal => this.onmessage?.({ data: signal } as MessageEvent), THRESHOLDS);
    }
    postMessage(fact: Fact): void { this.detect(fact); }
    terminate(): void {}
  } as unknown as typeof Worker;
}

function clockHarness() {
  let at = 0;
  let nextHandle = 0;
  const timers = new Map<number, { due: number; run: () => void }>();
  return {
    now: () => at,
    setTimeout: (run: () => void, ms: number) => {
      const handle = ++nextHandle;
      timers.set(handle, { due: at + ms, run });
      return handle;
    },
    clearTimeout: (handle: unknown) => { timers.delete(handle as number); },
    advance(ms: number) {
      at += ms;
      for (const [handle, timer] of [...timers].sort((a, b) => a[1].due - b[1].due)) {
        if (timer.due <= at) {
          timers.delete(handle);
          timer.run();
        }
      }
    },
  };
}

test("pagehide keeps page attribution and clicked evidence after journal expiry", () => {
  const originalWorker = globalThis.Worker;
  const captured: Captured[] = [];
  const clock = clockHarness();
  const listeners = spyOn(window, "addEventListener");
  let stop: (() => void) | undefined;
  try {
    history.pushState({}, "", "/orders/123");
    globalThis.Worker = synchronousWorker();
    document.body.innerHTML = '<button data-turmeric-name="Pay">Pay</button>';
    stop = installFrustration({
      maskAllText: false,
      now: clock.now,
      setTimeout: clock.setTimeout,
      clearTimeout: clock.clearTimeout,
      enqueue: (name, properties, options) => captured.push({ signal: { id: "", name, properties }, options }),
    });
    document.querySelector("button")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    for (let elapsed = 1000; elapsed <= 31000; elapsed += 1000) {
      clock.advance(1000);
      document.dispatchEvent(new MouseEvent("pointermove", { bubbles: true, clientX: elapsed }));
    }
    const leave = listeners.mock.calls.find(([type]) => type === "pagehide")![1] as EventListener;
    leave(new Event("pagehide"));
    expect(captured.map(entry => entry.signal.name)).toEqual(["$dead_click", "$frustration_score"]);
    expect(captured[1]!.signal.properties).toMatchObject({
      $page_group: "/orders/:id",
      $current_url: "/orders/123",
      $frustration_counts: { dead_click: 1 },
      $frustration_score: 10,
    });
    expect(captured[1]!.options?.pageUrl).toBe(`${location.origin}/orders/123`);
  } finally {
    stop?.();
    listeners.mockRestore();
    (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
    globalThis.Worker = originalWorker;
    document.body.innerHTML = "";
    history.replaceState({}, "", "/");
  }
});

test("route-change score is built for the departing URL", async () => {
  const originalWorker = globalThis.Worker;
  const events: Event[] = [];
  try {
    history.pushState({}, "", "/orders/123");
    globalThis.Worker = synchronousWorker();
    await init({
      token: "tmt1.payload.signature", ingestUrl: "https://ingest.example.test",
      features: { frustration: true, navigation: false, vitals: false, network: false, errors: false,
        console: false, autocapture: false },
      outbox: createMemoryOutbox(), setInterval: () => 0,
      before_send: event => { events.push(event); return event; },
      fetch: async () => new Response(null, { status: 200 }),
    });
    history.pushState({}, "", "/next");
    const score = events.find(event => event.event === "$frustration_score");
    expect(score?.properties.$current_url).toBe(`${location.origin}/orders/123`);
    expect(score?.properties.$pathname).toBe("/orders/123");
  } finally {
    await init({
      token: "tmt1.payload.signature", ingestUrl: "https://ingest.example.test",
      features: { frustration: false, navigation: false, vitals: false, network: false, errors: false,
        console: false, autocapture: false },
      outbox: createMemoryOutbox(), setInterval: () => 0,
      fetch: async () => new Response(null, { status: 200 }),
    });
    globalThis.Worker = originalWorker;
    history.replaceState({}, "", "/");
  }
});

test("idle signals ask capture not to refresh session activity", () => {
  const originalWorker = globalThis.Worker;
  const captured: Captured[] = [];
  const clock = clockHarness();
  let stop: (() => void) | undefined;
  try {
    globalThis.Worker = synchronousWorker();
    stop = installFrustration({
      maskAllText: false,
      now: clock.now,
      setTimeout: clock.setTimeout,
      clearTimeout: clock.clearTimeout,
      enqueue: (name, properties, options) => captured.push({ signal: { id: "", name, properties }, options }),
    });
    clock.advance(THRESHOLDS.idleMs + 1);
    const idle = captured.find(entry => entry.signal.name === "$inactivity");
    expect(idle?.signal.properties.$duration_ms).toBe(THRESHOLDS.idleMs + 1);
    expect(idle?.options?.touchSession).toBe(false);
  } finally {
    stop?.();
    (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
    globalThis.Worker = originalWorker;
  }
});

test("pagehide judges a click whose deadline has not fired", () => {
  const originalWorker = globalThis.Worker;
  const captured: Captured[] = [];
  const clock = clockHarness();
  const listeners = spyOn(window, "addEventListener");
  let stop: (() => void) | undefined;
  try {
    globalThis.Worker = synchronousWorker();
    document.body.innerHTML = '<button data-turmeric-name="Pay">Pay</button>';
    stop = installFrustration({
      maskAllText: false,
      now: clock.now,
      setTimeout: clock.setTimeout,
      clearTimeout: clock.clearTimeout,
      enqueue: (name, properties, options) => captured.push({ signal: { id: "", name, properties }, options }),
    });
    clock.advance(2400);
    document.querySelector("button")!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    clock.advance(200);
    const leave = listeners.mock.calls.find(([type]) => type === "pagehide")![1] as EventListener;
    leave(new Event("pagehide"));
    expect(captured.map(entry => entry.signal.name)).toEqual(["$dead_click", "$frustration_score"]);
    expect(captured[1]!.signal.properties).toMatchObject({
      $frustration_score: 10, $frustration_counts: { dead_click: 1 },
    });
  } finally {
    stop?.();
    listeners.mockRestore();
    (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
    globalThis.Worker = originalWorker;
    document.body.innerHTML = "";
  }
});

for (const suffix of ["", "?utm=x", "#details", "?utm=x#details"]) {
  for (const worker of [false, true]) {
    test(`idle stretch counts once on leave: ${suffix || "pathname"}, worker=${worker}`, () => {
      const originalWorker = globalThis.Worker;
      const originalHref = location.href;
      const captured: Captured[] = [];
      const clock = clockHarness();
      const listeners = spyOn(window, "addEventListener");
      let stop: (() => void) | undefined;
      try {
        history.replaceState({}, "", `/orders/123${suffix}`);
        globalThis.Worker = worker ? synchronousWorker()
          : class { constructor() { throw new Error("CSP"); } } as unknown as typeof Worker;
        stop = installFrustration({
          maskAllText: false,
          now: clock.now,
          setTimeout: clock.setTimeout,
          clearTimeout: clock.clearTimeout,
          enqueue: (name, properties, options) => captured.push({ signal: { id: "", name, properties }, options }),
        });
        clock.advance(10001);
        const leave = listeners.mock.calls.find(([type]) => type === "pagehide")![1] as EventListener;
        leave(new Event("pagehide"));
        expect(captured.map(entry => entry.signal.name)).toEqual([
          "$inactivity", "$zero_click_page", "$frustration_score",
        ]);
        expect(captured[0]!.signal.properties.$duration_ms).toBe(10001);
        expect(captured[2]!.signal.properties).toMatchObject({
          $frustration_score: 10, $frustration_counts: { inactivity: 1, zero_click_page: 1 },
        });
      } finally {
        stop?.();
        listeners.mockRestore();
        globalThis.Worker = originalWorker;
        history.replaceState({}, "", originalHref);
      }
    });
  }
}

test("page group redacts URL-derived addresses and tokens", () => {
  const originalWorker = globalThis.Worker;
  const originalHref = location.href;
  const captured: Captured[] = [];
  const clock = clockHarness();
  const listeners = spyOn(window, "addEventListener");
  let stop: (() => void) | undefined;
  try {
    history.replaceState(
      {},
      "",
      "/customers/ada@example.com/reset/eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln",
    );
    globalThis.Worker = synchronousWorker();
    stop = installFrustration({
      maskAllText: false,
      now: clock.now,
      setTimeout: clock.setTimeout,
      clearTimeout: clock.clearTimeout,
      enqueue: (name, properties, options) => captured.push({ signal: { id: "", name, properties }, options }),
    });
    const leave = listeners.mock.calls.find(([type]) => type === "pagehide")![1] as EventListener;
    leave(new Event("pagehide"));
    const score = captured.find(entry => entry.signal.name === "$frustration_score")!;
    expect(score.signal.properties.$page_group).toBe(
      "/customers/[REDACTED:email]/reset/[REDACTED:jwt]",
    );
    expect(JSON.stringify(captured)).not.toContain("ada@example.com");
    expect(JSON.stringify(captured)).not.toContain("eyJhbGciOiJIUzI1NiJ9");
  } finally {
    stop?.();
    listeners.mockRestore();
    (Reflect.get(globalThis, STOP_KEY) as (() => void) | undefined)?.();
    globalThis.Worker = originalWorker;
    history.replaceState({}, "", originalHref);
  }
});
