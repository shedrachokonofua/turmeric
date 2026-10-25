// Shared across SDK channels. Beacons expose no completion signal, so their
// reservations live for this document; fetch reservations end with the response.
export const KEEPALIVE_BUDGET_BYTES = 52_428;
let reserved = 0;
export function reserveHandoff(bytes: number): (() => void) | null {
  if (bytes > KEEPALIVE_BUDGET_BYTES - reserved) return null;
  reserved += bytes;
  return () => { reserved -= bytes; };
}
