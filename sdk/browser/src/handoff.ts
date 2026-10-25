export const KEEPALIVE_BUDGET_BYTES = 52_428;
export interface HandoffBudget { reserve(bytes: number): (() => void) | null }
// Beacons expose no completion signal: retain their reservation for this document.
export function createHandoffBudget(): HandoffBudget {
  let reserved = 0;
  return { reserve(bytes) {
    if (bytes > KEEPALIVE_BUDGET_BYTES - reserved) return null;
    reserved += bytes;
    return () => { reserved -= bytes; };
  } };
}
export const sharedHandoffBudget = createHandoffBudget();
