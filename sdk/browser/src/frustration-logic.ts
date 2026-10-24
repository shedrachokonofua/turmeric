export interface ClickFact {
  kind: "click"; at: number; id: number; target: number; x: number; y: number;
  properties: Record<string, unknown>; rageExcluded: boolean; deadExcluded: boolean;
}
export type Fact = ClickFact
  | { kind: "mutation" | "navigation" | "selection" | "activity" | "tick"; at: number }
  | { kind: "error"; at: number; uuid: string }
  | { kind: "start"; at: number; uuid: string }
  | { kind: "end"; at: number; uuid: string; failed: boolean; trace_id?: string };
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
}

export const THRESHOLDS: Thresholds = {
  rageCount: 3,
  rageWindowMs: 1000,
  rageRadiusPx: 30,
  deadMs: 2500,
  slowMs: 3000,
  errorMs: 1000,
  apiMs: 2000,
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

  function latest(at: number, window: number): Pending | undefined {
    for (let i = clicks.length - 1; i >= 0; i--) {
      const p = clicks[i]!;
      if (at >= p.click.at && at - p.click.at <= window) return p;
    }
    return undefined;
  }

  function signal(p: Pending, type: string, refs: Record<string, unknown> = {}): void {
    const reference = String(refs.$error_uuid ?? refs.$network_uuid ?? "");
    emit({
      id: `${p.click.id}:${type}:${reference}`,
      name: `$${type}`,
      properties: {
        ...p.click.properties,
        $frustration_type: type,
        $click_id: p.click.id,
        $click_ts: p.click.at,
        ...refs,
      },
    });
  }

  return (fact: Fact) => {
    clicks = clicks.filter(p => fact.at - p.click.at <= retainMs);
    for (const [id, p] of requests) if (fact.at - p.click.at > retainMs) requests.delete(id);

    if (fact.kind === "click") {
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
        if (fact.kind === "activity" && age <= deadMs) p.activity = true;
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
