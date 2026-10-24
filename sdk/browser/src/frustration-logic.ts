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

/** Self-contained so its exact implementation can also run in a CSP-permitted blob worker. */
export function createDetector(emit: (signal: Signal) => void) {
  // Milliseconds and CSS pixels. Keep these named thresholds in sync with spec/frustration.md.
  const RAGE_COUNT = 3, RAGE_WINDOW_MS = 1000, RAGE_RADIUS_PX = 30;
  const DEAD_MS = 2500, SLOW_MS = 3000, ERROR_MS = 1000, API_MS = 2000;
  const RETAIN_MS = 30000, MAX_CLICKS = 100, MAX_REQUESTS = 200;
  type Pending = { click: ClickFact; response: boolean; activity: boolean; suppressed: boolean; dead: boolean; rage: boolean };
  let clicks: Pending[] = [];
  function latest(at: number, window: number): Pending | undefined {
    for (let i = clicks.length - 1; i >= 0; i--) {
      const p = clicks[i]!;
      if (at >= p.click.at && at - p.click.at <= window) return p;
    }
    return undefined;
  }
  const requests = new Map<string, Pending>();
  function signal(p: Pending, type: string, refs: Record<string, unknown> = {}) {
    emit({ id: `${p.click.id}:${type}:${String(refs.$error_uuid ?? refs.$network_uuid ?? "")}`,
      name: `$${type}`, properties: { ...p.click.properties, $frustration_type: type,
        $click_id: p.click.id, $click_ts: p.click.at, ...refs } });
  }
  return (fact: Fact) => {
    clicks = clicks.filter(p => fact.at - p.click.at <= RETAIN_MS);
    for (const [id, p] of requests) if (fact.at - p.click.at > RETAIN_MS) requests.delete(id);
    if (fact.kind === "click") {
      clicks.push({ click: fact, response: false, activity: false, suppressed: false, dead: false, rage: false });
      if (clicks.length > MAX_CLICKS) clicks.shift();
    } else if (fact.kind === "start") {
      const p = latest(fact.at, API_MS);
      for (const q of clicks) if (fact.at >= q.click.at && fact.at - q.click.at <= DEAD_MS) q.activity = true;
      if (p) requests.set(fact.uuid, p);
      if (requests.size > MAX_REQUESTS) requests.delete(requests.keys().next().value!);
    } else if (fact.kind === "end") {
      const p = requests.get(fact.uuid);
      if (p && fact.failed) signal(p, "api_error_click", { $network_uuid: fact.uuid, $trace_id: fact.trace_id ?? null });
      requests.delete(fact.uuid);
    } else if (fact.kind === "error") {
      const p = latest(fact.at, ERROR_MS);
      if (p) signal(p, "error_click", { $error_uuid: fact.uuid });
    } else {
      for (const p of clicks) {
        const age = fact.at - p.click.at;
        if (age < 0) continue;
        if (fact.kind === "selection" && age <= RAGE_WINDOW_MS) p.suppressed = true;
        if (fact.kind === "navigation") p.suppressed = true;
        if (fact.kind === "activity" && age <= DEAD_MS) p.activity = true;
        if (fact.kind === "mutation" || fact.kind === "navigation") {
          if (!p.response && age > SLOW_MS) signal(p, "slow_click");
          p.response = true;
        }
      }
    }
    if (fact.kind !== "tick") return;
    for (const p of clicks) {
      const age = fact.at - p.click.at;
      if (age >= RAGE_WINDOW_MS && !p.rage) {
        p.rage = true;
        const group = clicks.filter(q => q.click.at >= p.click.at && q.click.at - p.click.at <= RAGE_WINDOW_MS
          && q.click.target === p.click.target && !q.suppressed && !q.click.rageExcluded
          && Math.hypot(q.click.x - p.click.x, q.click.y - p.click.y) <= RAGE_RADIUS_PX);
        if (group.length >= RAGE_COUNT && !p.suppressed && !p.click.rageExcluded) {
          signal(p, "rageclick");
          for (const q of group) q.rage = true;
        }
      }
      if (age >= DEAD_MS && !p.dead) {
        p.dead = true;
        if (!p.response && !p.activity && !p.suppressed && !p.click.deadExcluded) signal(p, "dead_click");
      }
    }
  };
}
