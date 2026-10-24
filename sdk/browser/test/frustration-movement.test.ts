import { expect, test } from "bun:test";
import { createDetector, THRESHOLDS, type Signal } from "../src/frustration-logic.ts";

function clock() {
  const signals: Signal[] = [];
  const send = createDetector(s => signals.push(s), THRESHOLDS);
  send({ kind: "page", at: 0, path: "/orders/123" });
  return { signals, send, names: () => signals.map(s => s.name) };
}

for (const kind of ["pointer", "scroll"] as const) {
  for (const end of [2200, 2201]) test(`${kind} reversal window ${end}`, () => {
    const h = clock();
    const positions = [0, 20, 0, 20, 0, 20];
    positions.forEach((y, i) => {
      const at = i < 2 ? 0 : i === 5 ? end : i * 100;
      h.send(kind === "pointer" ? { kind, at, x: y, y: 0 } : { kind, at, y });
    });
    // The reversal window starts at the first reversal (200 ms).
    expect(h.names()).toEqual(end === 2200 ? [kind === "pointer" ? "$mouse_thrash" : "$excessive_scroll"] : []);
  });
}

test("hover is target-local and requires six transitions", () => {
  const h = clock();
  for (let i = 0; i < 5; i++) h.send({ kind: "hover", at: i * 100, target: 1, entered: i % 2 === 0 });
  h.send({ kind: "hover", at: 500, target: 2, entered: false });
  expect(h.names()).toEqual([]);
  h.send({ kind: "hover", at: 2000, target: 1, entered: false });
  expect(h.names()).toEqual(["$hover_thrash"]);
});

test("field clear/retype cycles exclude initial typing and other targets", () => {
  const h = clock();
  h.send({ kind: "field", at: 0, target: 1, empty: false });
  for (let i = 0; i < 2; i++) {
    h.send({ kind: "field", at: i * 100, target: 1, empty: true });
    h.send({ kind: "field", at: i * 100 + 1, target: 1, empty: false });
  }
  expect(h.names()).toEqual([]);
  h.send({ kind: "field", at: 1999, target: 1, empty: true });
  h.send({ kind: "field", at: 2000, target: 1, empty: false });
  expect(h.names()).toEqual(["$field_thrash"]);
});

test("zero click counts visible time only and includes five seconds", () => {
  for (const at of [4999, 5000]) {
    const h = clock();
    h.send({ kind: "visibility", at: 2000, visible: false });
    h.send({ kind: "visibility", at: 9000, visible: true });
    h.send({ kind: "leave", at: at + 7000 });
    expect(h.names()).toEqual(at === 5000 ? ["$zero_click_page", "$frustration_score"] : ["$frustration_score"]);
  }
});

test("idle is strict, once per stretch, suspended while hidden", () => {
  const h = clock();
  h.send({ kind: "tick", at: 10000 });
  expect(h.names()).toEqual([]);
  h.send({ kind: "tick", at: 10001 });
  h.send({ kind: "tick", at: 12000 });
  expect(h.names()).toEqual(["$inactivity"]);
  expect(h.signals[0]!.properties.$duration_ms).toBe(10001);
  h.send({ kind: "input", at: 13000 });
  h.send({ kind: "visibility", at: 14000, visible: false });
  h.send({ kind: "tick", at: 40000 });
  expect(h.names()).toEqual(["$inactivity"]);
  h.send({ kind: "visibility", at: 40000, visible: true });
  h.send({ kind: "tick", at: 50001 });
  expect(h.names()).toEqual(["$inactivity", "$inactivity"]);
});

for (const end of [10000, 10001]) test(`route loop boundary ${end}`, () => {
  const h = clock();
  h.send({ kind: "page", at: 100, path: "/other" });
  h.send({ kind: "page", at: end, path: "/orders/123" });
  expect(h.names().includes("$back_and_forth")).toBe(end === 10000);
});

test("scores cap without losing counts and reset at page boundaries", () => {
  const h = clock();
  for (let i = 0; i < 24; i++) {
    for (let j = 0; j < 6; j++) h.send({ kind: "hover", at: i * 10 + j, target: 1, entered: j % 2 === 0 });
  }
  h.send({ kind: "leave", at: 1000 });
  expect(h.signals.at(-1)!.properties).toMatchObject({ $frustration_score: 100, $frustration_counts: { hover_thrash: 24 }, $page_group: "/orders/:id" });
  h.send({ kind: "page", at: 1001, path: "/next", group: "/:route" });
  h.send({ kind: "leave", at: 1002 });
  expect(h.signals.at(-1)!.properties).toMatchObject({ $frustration_score: 0, $frustration_counts: {}, $page_group: "/:route" });
});
