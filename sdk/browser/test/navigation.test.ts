import { afterEach, expect, test } from "bun:test";
import { Window } from "happy-dom";
import { initNavigation, initNavigationFacts, onNavigate } from "../src/navigation.ts";

let cleanup = () => {};
afterEach(() => cleanup());

function harness() {
  const win = new Window({ url: "https://example.test/old" });
  Object.defineProperty(win.document.documentElement, "scrollHeight", { value: 2000 });
  Object.defineProperty(win, "innerHeight", { value: 500 });
  const events: { name: string; properties: Record<string, unknown> }[] = [];
  let touches = 0;
  cleanup = initNavigation({
    win: win as unknown as globalThis.Window,
    enqueue: (name, properties) => events.push({ name, properties }),
    touchSession: () => { touches++; },
  });
  return { win, events, touches: () => touches };
}

test("initial view and unchanged history URLs emit no extra events", () => {
  const { win, events, touches } = harness();
  expect(events.map(e => e.name)).toEqual(["$pageview"]);
  for (const url of [undefined, null, "", "/old"]) {
    (win.history as unknown as History).pushState({}, "", url);
    (win.history as unknown as History).replaceState({}, "", url);
  }
  expect(events).toHaveLength(1);
  expect(touches()).toBeGreaterThan(1);
});

test("internal navigation subscription fires per URL change and unsubscribes", () => {
  const { win } = harness();
  let navigations = 0;
  const off = onNavigate(() => { navigations++; });
  win.history.pushState({}, "", "/old");
  expect(navigations).toBe(0);
  win.history.pushState({}, "", "/route");
  expect(navigations).toBe(1);
  off();
  win.history.pushState({}, "", "/later");
  expect(navigations).toBe(1);
  cleanup();
});

test("navigation facts install without pageview emission and restore history", () => {
  const win = new Window({ url: "https://example.test/old" });
  const origPush = win.history.pushState;
  const origReplace = win.history.replaceState;
  let navigations = 0;
  const off = onNavigate(() => { navigations++; });
  cleanup = initNavigationFacts({ win: win as unknown as globalThis.Window });
  expect(win.history.pushState).not.toBe(origPush);
  (win.history as unknown as History).pushState({}, "", "/old");
  expect(navigations).toBe(0);
  (win.history as unknown as History).pushState({}, "", "/route");
  expect(navigations).toBe(1);
  win.dispatchEvent(new win.PopStateEvent("popstate"));
  expect(navigations).toBe(1);
  cleanup();
  expect(win.history.pushState).toBe(origPush);
  expect(win.history.replaceState).toBe(origReplace);
  (win.history as unknown as History).pushState({}, "", "/later");
  expect(navigations).toBe(1);
  off();
});

test("successful history changes leave the old URL then view the new URL", () => {
  const { win, events } = harness();
  win.history.pushState({}, "", "/new");
  win.history.replaceState({}, "", "/replacement");
  expect(events.map(e => [e.name, e.properties.$current_url])).toEqual([
    ["$pageview", "https://example.test/old"],
    ["$pageleave", "https://example.test/old"],
    ["$pageview", "https://example.test/new"],
    ["$pageleave", "https://example.test/new"],
    ["$pageview", "https://example.test/replacement"],
  ]);
});

for (const hook of ["initial pageview", "$pageleave", "$pageview"]) {
  test(`navigation inside ${hook} reconciles the final URL without recursive emissions`, () => {
    const win = new Window({ url: "https://example.test/old" });
    const events: [string, unknown][] = [];
    let redirected = false;
    let insideHook = false;
    let recursiveEmission = false;
    cleanup = initNavigation({
      win: win as unknown as globalThis.Window,
      touchSession: () => {},
      enqueue: (name, properties) => {
        if (insideHook) recursiveEmission = true;
        events.push([name, properties.$current_url]);
        if (!redirected && (hook === "initial pageview" ||
          (name === hook && properties.$current_url === `https://example.test/${hook === "$pageleave" ? "old" : "new"}`))) {
          redirected = true;
          insideHook = true;
          win.history.replaceState({}, "", "/third");
          insideHook = false;
        }
      },
    });
    if (hook !== "initial pageview") win.history.pushState({}, "", "/new");
    win.dispatchEvent(new win.Event("pagehide"));
    expect(win.location.href).toBe("https://example.test/third");
    const expected: [string, unknown][] = [
      ["$pageview", "https://example.test/old"],
      ["$pageleave", "https://example.test/old"],
      ...(hook === "$pageview" ? [
        ["$pageview", "https://example.test/new"] as [string, unknown],
        ["$pageleave", "https://example.test/new"] as [string, unknown],
      ] : []),
      ["$pageview", "https://example.test/third"],
      ["$pageleave", "https://example.test/third"],
    ];
    expect(events).toEqual(expected);
    expect(recursiveEmission).toBe(false);
    win.history.pushState({}, "", "/after");
    expect(events.slice(-2)).toEqual([
      ["$pageleave", "https://example.test/third"],
      ["$pageview", "https://example.test/after"],
    ]);
  });
}

test("failed history changes emit nothing", () => {
  const { win, events } = harness();
  expect(() => win.history.pushState({}, "", "https://other.test/")).toThrow();
  expect(() => win.history.replaceState({}, "", "https://other.test/")).toThrow();
  expect(events).toHaveLength(1);
});

test("touchSession throwing does not propagate to router code and updates currentHref", () => {
  const win = new Window({ url: "https://example.test/initial" });
  const events: { name: string; properties: Record<string, unknown> }[] = [];
  let shouldThrow = true;
  cleanup = initNavigation({
    win: win as unknown as globalThis.Window,
    enqueue: (name, properties) => events.push({ name, properties }),
    touchSession: () => {
      if (shouldThrow) {
        throw new Error("storage quota exceeded or denied");
      }
    },
  });

  // Initial pageview succeeded despite touch throwing
  expect(events.map(e => [e.name, e.properties.$current_url])).toEqual([
    ["$pageview", "https://example.test/initial"],
  ]);

  // pushState with throwing touch should not throw to application code
  expect(() => {
    win.history.pushState({}, "", "/pushed");
  }).not.toThrow();

  expect(win.location.href).toBe("https://example.test/pushed");
  expect(events.map(e => [e.name, e.properties.$current_url])).toEqual([
    ["$pageview", "https://example.test/initial"],
    ["$pageleave", "https://example.test/initial"],
    ["$pageview", "https://example.test/pushed"],
  ]);

  // replaceState with throwing touch should not throw to application code
  expect(() => {
    win.history.replaceState({}, "", "/replaced");
  }).not.toThrow();

  expect(win.location.href).toBe("https://example.test/replaced");
  expect(events.map(e => [e.name, e.properties.$current_url])).toEqual([
    ["$pageview", "https://example.test/initial"],
    ["$pageleave", "https://example.test/initial"],
    ["$pageview", "https://example.test/pushed"],
    ["$pageleave", "https://example.test/pushed"],
    ["$pageview", "https://example.test/replaced"],
  ]);

  // Subsequent navigation with normal touch
  shouldThrow = false;
  win.history.pushState({}, "", "/normal");
  expect(events.map(e => [e.name, e.properties.$current_url])).toEqual([
    ["$pageview", "https://example.test/initial"],
    ["$pageleave", "https://example.test/initial"],
    ["$pageview", "https://example.test/pushed"],
    ["$pageleave", "https://example.test/pushed"],
    ["$pageview", "https://example.test/replaced"],
    ["$pageleave", "https://example.test/replaced"],
    ["$pageview", "https://example.test/normal"],
  ]);
});

test("overlapping navigation helpers cleanup in out-of-order safely", () => {
  const win = new Window({ url: "https://example.test/start" });
  const origPush = win.history.pushState;
  const origReplace = win.history.replaceState;

  const eventsA: string[] = [];
  const eventsB: string[] = [];

  const cleanupA = initNavigation({
    win: win as unknown as globalThis.Window,
    enqueue: (name) => eventsA.push(name),
    touchSession: () => {},
  });

  const cleanupB = initNavigation({
    win: win as unknown as globalThis.Window,
    enqueue: (name) => eventsB.push(name),
    touchSession: () => {},
  });

  expect(eventsA).toEqual(["$pageview"]);
  expect(eventsB).toEqual(["$pageview"]);

  // Clean up A first
  cleanupA();

  // B should still be active and receive events
  win.history.pushState({}, "", "/b-route");
  expect(eventsA).toEqual(["$pageview"]); // No new events for A
  expect(eventsB).toEqual(["$pageview", "$pageleave", "$pageview"]);

  // Clean up B
  cleanupB();

  // History methods should be restored to original
  expect(win.history.pushState).toBe(origPush);
  expect(win.history.replaceState).toBe(origReplace);

  // Further navigation should not emit to A or B
  win.history.pushState({}, "", "/after-cleanup");
  expect(eventsA).toEqual(["$pageview"]);
  expect(eventsB).toEqual(["$pageview", "$pageleave", "$pageview"]);
});

test("popstate and hashchange deduplicate and attribute the old URL", () => {
  const { win, events, touches } = harness();
  win.location.hash = "next";
  win.dispatchEvent(new win.PopStateEvent("popstate"));
  win.dispatchEvent(new win.HashChangeEvent("hashchange"));
  expect(events.map(e => e.name)).toEqual(["$pageview", "$pageleave", "$pageview"]);
  expect(events[1]!.properties.$current_url).toBe("https://example.test/old");
  expect(events[2]!.properties.$current_url).toBe("https://example.test/old#next");
  expect(touches()).toBeGreaterThan(1);
});

test("scroll maxima survive scrolling up and pagehide measures the final position", () => {
  const { win, events, touches } = harness();
  Object.defineProperty(win, "scrollY", { configurable: true, value: 1000 });
  win.dispatchEvent(new win.Event("scroll"));
  Object.defineProperty(win, "scrollY", { configurable: true, value: 0 });
  win.dispatchEvent(new win.Event("scroll"));
  win.dispatchEvent(new win.Event("pagehide"));
  expect(events.at(-1)!.properties).toMatchObject({ $scroll_depth: 75, $scroll_depth_px: 1500 });
  Object.defineProperty(win, "scrollY", { configurable: true, value: 1800 });
  win.dispatchEvent(new win.Event("pagehide"));
  expect(events.at(-1)!.properties).toMatchObject({ $scroll_depth: 100, $scroll_depth_px: 2000 });
  expect(touches()).toBeGreaterThan(2);
});
