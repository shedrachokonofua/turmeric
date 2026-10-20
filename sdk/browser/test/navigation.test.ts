import { afterEach, expect, test } from "bun:test";
import { Window } from "happy-dom";
import { initNavigation } from "../src/navigation.ts";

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

test("failed history changes emit nothing", () => {
  const { win, events } = harness();
  expect(() => win.history.pushState({}, "", "https://other.test/")).toThrow();
  expect(() => win.history.replaceState({}, "", "https://other.test/")).toThrow();
  expect(events).toHaveLength(1);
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
