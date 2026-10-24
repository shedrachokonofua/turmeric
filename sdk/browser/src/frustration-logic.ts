export interface ClickFact {
  kind: "click"; at: number; id: number; target: number; x: number; y: number;
  properties: Record<string, unknown>; rageExcluded: boolean; deadExcluded: boolean;
}
export type Fact = (ClickFact
  | { kind: "pointer"; at: number; x: number; y: number }
  | { kind: "scroll"; at: number; y: number }
  | { kind: "hover"; at: number; target: number; entered: boolean }
  | { kind: "field"; at: number; target: number; empty: boolean }
  | { kind: "input"; at: number }
  | { kind: "visibility"; at: number; visible: boolean }
  | { kind: "page"; at: number; path: string; group?: string; silent?: boolean }
  | { kind: "leave"; at: number }
  | { kind: "mutation" | "navigation" | "selection" | "activity" | "tick"; at: number }
  | { kind: "error"; at: number; uuid: string }
  | { kind: "start"; at: number; uuid: string }
  | { kind: "end"; at: number; uuid: string; failed: boolean; trace_id?: string }) & { sequence?: number };
export interface Signal { id: string; name: string; properties: Record<string, unknown> }

/**
 * Frustration thresholds in milliseconds and CSS pixels, documented in
 * `spec/frustration.md`. Windows are inclusive unless stated otherwise; slow
 * click is the only strict boundary. A copy is passed to the worker, so the
 * detector source never references module scope.
 */
export interface Thresholds {
  rageCount: number;
  rageWindowMs: number;
  rageRadiusPx: number;
  deadMs: number;
  slowMs: number;
  errorMs: number;
  apiMs: number;
  movementWindowMs: number;
  mouseReversals: number;
  mouseMinPx: number;
  scrollReversals: number;
  scrollMinPx: number;
  hoverTransitions: number;
  fieldCycles: number;
  zeroClickMs: number;
  idleMs: number;
  routeWindowMs: number;
}

export const THRESHOLDS: Thresholds = {
  rageCount: 3,
  rageWindowMs: 1000,
  rageRadiusPx: 30,
  deadMs: 2500,
  slowMs: 3000,
  errorMs: 1000,
  apiMs: 2000,
  movementWindowMs: 2000,
  mouseReversals: 4,
  mouseMinPx: 10,
  scrollReversals: 4,
  scrollMinPx: 20,
  hoverTransitions: 6,
  fieldCycles: 3,
  zeroClickMs: 5000,
  idleMs: 10000,
  routeWindowMs: 10000,
};

interface Pending {
  click: ClickFact;
  responded: boolean;
  activity: boolean;
  selected: boolean;
  rageSelected: boolean;
  navigated: boolean;
  dead: boolean;
  rage: boolean;
}

/**
 * Pure, bounded frustration detector. It runs unchanged inside the worker
 * blob, so the body must stay self-contained: only parameters, locals and
 * the passed thresholds. The adapter drives it with monotonic
 * `performance.now()` timestamps.
 */
export function createDetector(
  emit: (signal: Signal) => void,
  limits: Thresholds,
): (fact: Fact) => void {
  const { rageCount, rageWindowMs, rageRadiusPx, deadMs, slowMs, errorMs, apiMs } = limits;
  const retainMs = 30000;
  const maxClicks = 100;
  const maxRequests = 200;
  let clicks: Pending[] = [];
  const requests = new Map<string, Pending>();
  const weights: Record<string, number> = { rageclick: 20, dead_click: 10, slow_click: 10,
    error_click: 25, api_error_click: 25, mouse_thrash: 10, excessive_scroll: 10,
    hover_thrash: 5, field_thrash: 15, zero_click_page: 5, inactivity: 5, back_and_forth: 10 };
  let counts: Record<string, number> = {};
  let score = 0;
  let serial = 0;
  let page = "";
  let left = false;
  let group = "";
  let pageClicks = 0;
  let visible = true;
  let visibleStart = 0;
  let visibleMs = 0;
  let lastInput = 0;
  let idleEmitted = false;
  let routes: { path: string; at: number }[] = [];
  let pointer: { x: number; y: number; dx: number; dy: number } | undefined;
  let scroll: { y: number; direction: number } | undefined;
  const windows = new Map<string, number[]>();
  const fields = new Map<number, boolean>();
  const hovers = new Map<number, boolean>();

  function publish(type: string, properties: Record<string, unknown> = {}, id = `signal:${++serial}`): void {
    counts[type] = (counts[type] ?? 0) + 1;
    const weight = weights[type] ?? 0;
    score = Math.min(100, score + weight);
    emit({ id, name: `$${type}`, properties: { ...properties, $frustration_type: type,
      $frustration_weight: weight, $page_group: group, $current_url: page } });
  }

  function repeat(key: string, type: string, at: number, count: number): void {
    const times = (windows.get(key) ?? []).filter(t => at - t <= limits.movementWindowMs);
    times.push(at);
    if (times.length >= count) { publish(type); windows.delete(key); }
    else windows.set(key, times);
    if (windows.size > 100) windows.delete(windows.keys().next().value!);
  }

  function idle(at: number): void {
    if (visible && !idleEmitted && at - lastInput > limits.idleMs) {
      idleEmitted = true;
      publish("inactivity", { $duration_ms: at - lastInput });
    }
  }

  function leave(at: number): void {
    if (left) return;
    left = true;
    idle(at);
    if (!pageClicks && visibleMs + (visible ? at - visibleStart : 0) >= limits.zeroClickMs) publish("zero_click_page");
    emit({ id: `score:${++serial}`, name: "$frustration_score", properties: {
      $frustration_score: score, $frustration_counts: { ...counts }, $page_group: group, $current_url: page,
    } });
  }

  function latest(at: number, window: number): Pending | undefined {
    for (let i = clicks.length - 1; i >= 0; i--) {
      const p = clicks[i]!;
      if (at >= p.click.at && at - p.click.at <= window) return p;
    }
    return undefined;
  }

  function signal(p: Pending, type: string, refs: Record<string, unknown> = {}): void {
    const reference = String(refs.$error_uuid ?? refs.$network_uuid ?? "");
    publish(type, {
      ...p.click.properties,
      $click_id: p.click.id,
      $click_ts: p.click.at,
      ...refs,
    }, `${p.click.id}:${type}:${reference}`);
  }

  return (fact: Fact) => {
    if (fact.sequence !== undefined) serial = fact.sequence * 1000;
    if (fact.kind === "page") {
      if (page && !fact.silent) leave(fact.at);
      left = false;
      page = fact.path;
      group = fact.group ?? fact.path.replace(/\/(?:\d+|[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{16,})(?=\/|$)/gi, "/:id");
      counts = {}; score = 0; pageClicks = 0; visibleMs = 0; visibleStart = fact.at;
      lastInput = fact.at; idleEmitted = false;
      clicks = []; requests.clear(); windows.clear(); fields.clear(); hovers.clear(); pointer = undefined; scroll = undefined;
      routes = routes.filter(r => fact.at - r.at <= limits.routeWindowMs).slice(-2);
      if (routes.length === 2 && routes[0]!.path === page && routes[1]!.path !== page) publish("back_and_forth");
      routes.push({ path: page, at: fact.at });
      return;
    }
    if (fact.kind === "leave") { leave(fact.at); return; }
    if (fact.kind === "visibility") {
      if (visible === fact.visible) return;
      idle(fact.at);
      if (visible) visibleMs += fact.at - visibleStart;
      visible = fact.visible; visibleStart = fact.at; lastInput = fact.at; idleEmitted = false;
      return;
    }
    if (fact.kind === "tick") idle(fact.at);
    if (["click", "input", "pointer", "scroll", "hover", "field"].includes(fact.kind)) {
      idle(fact.at); lastInput = fact.at; idleEmitted = false;
    }
    if (fact.kind === "pointer") {
      const p = pointer;
      if (!p) pointer = { x: fact.x, y: fact.y, dx: 0, dy: 0 };
      else {
        const dx = fact.x - p.x, dy = fact.y - p.y;
        if (Math.hypot(dx, dy) >= limits.mouseMinPx) {
          if (dx * p.dx + dy * p.dy < 0) repeat("mouse", "mouse_thrash", fact.at, limits.mouseReversals);
          pointer = { x: fact.x, y: fact.y, dx, dy };
        }
      }
      return;
    }
    if (fact.kind === "scroll") {
      if (!scroll) scroll = { y: fact.y, direction: 0 };
      else if (Math.abs(fact.y - scroll.y) >= limits.scrollMinPx) {
        const direction = Math.sign(fact.y - scroll.y);
        if (scroll.direction && direction !== scroll.direction) repeat("scroll", "excessive_scroll", fact.at, limits.scrollReversals);
        scroll = { y: fact.y, direction };
      }
    }
    if (fact.kind === "hover") {
      if (hovers.get(fact.target) === fact.entered) return;
      hovers.set(fact.target, fact.entered);
      if (hovers.size > 100) hovers.delete(hovers.keys().next().value!);
      repeat(`hover:${fact.target}`, "hover_thrash", fact.at, limits.hoverTransitions);
      return;
    }
    if (fact.kind === "field") {
      if (fields.get(fact.target) === true && !fact.empty) repeat(`field:${fact.target}`, "field_thrash", fact.at, limits.fieldCycles);
      fields.set(fact.target, fact.empty);
      if (fields.size > 100) fields.delete(fields.keys().next().value!);
      return;
    }
    clicks = clicks.filter(p => fact.at - p.click.at <= retainMs);
    for (const [id, p] of requests) if (fact.at - p.click.at > retainMs) requests.delete(id);

    if (fact.kind === "click") {
      pageClicks++;
      clicks.push({ click: fact, responded: false, activity: false, selected: false,
        rageSelected: false, navigated: false, dead: false, rage: false });
      if (clicks.length > maxClicks) clicks.shift();
    } else if (fact.kind === "start") {
      // A request start is visible activity for a click within the dead
      // window, and its failure links to the latest click in the API window.
      for (const p of clicks) {
        if (fact.at >= p.click.at && fact.at - p.click.at <= deadMs) p.activity = true;
      }
      const p = latest(fact.at, apiMs);
      if (p) requests.set(fact.uuid, p);
      if (requests.size > maxRequests) requests.delete(requests.keys().next().value!);
    } else if (fact.kind === "end") {
      const p = requests.get(fact.uuid);
      if (p && fact.failed) {
        signal(p, "api_error_click", { $network_uuid: fact.uuid, $trace_id: fact.trace_id ?? null });
      }
      requests.delete(fact.uuid);
    } else if (fact.kind === "error") {
      const p = latest(fact.at, errorMs);
      if (p) signal(p, "error_click", { $error_uuid: fact.uuid });
    } else {
      for (const p of clicks) {
        const age = fact.at - p.click.at;
        if (age < 0) continue;
        if (fact.kind === "selection") {
          if (age <= rageWindowMs) p.rageSelected = true;
          if (age <= deadMs) p.selected = true;
        }
        if (fact.kind === "navigation") p.navigated = true;
        if ((fact.kind === "activity" || fact.kind === "scroll") && age <= deadMs) p.activity = true;
        if (fact.kind === "mutation" || fact.kind === "navigation") {
          if (!p.responded && age > slowMs) signal(p, "slow_click");
          p.responded = true;
        }
      }
    }

    if (fact.kind !== "tick") return;
    for (const p of clicks) {
      const age = fact.at - p.click.at;
      if (age >= rageWindowMs && !p.rage) {
        p.rage = true;
        const group = clicks.filter(q => q.click.at >= p.click.at && q.click.at - p.click.at <= rageWindowMs
          && q.click.target === p.click.target && !q.rageSelected && !q.click.rageExcluded
          && Math.hypot(q.click.x - p.click.x, q.click.y - p.click.y) <= rageRadiusPx);
        if (group.length >= rageCount && !p.rageSelected && !p.navigated && !p.click.rageExcluded) {
          signal(p, "rageclick");
          for (const q of group) q.rage = true;
        }
      }
      if (age >= deadMs && !p.dead) {
        p.dead = true;
        if (!p.responded && !p.activity && !p.selected && !p.navigated && !p.click.deadExcluded) {
          signal(p, "dead_click");
        }
      }
    }
  };
}
