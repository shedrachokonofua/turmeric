// Independent scheduler-stall probe for the runtime budget. The request path
// cannot see why a send was slow; this process sleeps for one millisecond and
// reports every wake-up that overshoots by at least 50 ms as epoch-millisecond
// timestamps. `runtime-budget.ts` overlaps those windows with slow requests.
// The output is numbers only: no request payload or environment value is read.
import { setTimeout as delay } from "node:timers/promises";

const INTERVAL_MS = 1;
const STALL_MS = 50;
for (;;) {
  const startedAtMs = Date.now(), startedAt = performance.now();
  await delay(INTERVAL_MS);
  const stallMs = performance.now() - startedAt - INTERVAL_MS;
  if (stallMs >= STALL_MS) process.stdout.write(`${JSON.stringify({ startedAtMs, endedAtMs: Date.now(), stallMs })}\n`);
}
