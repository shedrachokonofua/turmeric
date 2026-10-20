export const DISTINCT_ID_KEY = "turmeric_distinct_id";

// RFC 9562 UUIDv7: 48-bit millisecond timestamp, version 7, then 74 random bits
// with the RFC 4122 variant. Time-ordered so ids sort by creation.
export function uuidv7(now: number = Date.now()): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  let ms = now;
  for (let i = 5; i >= 0; i--) {
    bytes[i] = ms % 256;
    ms = Math.floor(ms / 256);
  }
  bytes[6] = (bytes[6]! & 0x0f) | 0x70;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

// Returns the stored anonymous id, minting one on first use. Storage is read on
// every call so a value cleared by another tab is not resurrected from memory.
export function anonymousDistinctId(now: number = Date.now()): string {
  const stored = localStorage.getItem(DISTINCT_ID_KEY);
  if (stored !== null && stored !== "") {
    return stored;
  }
  const id = uuidv7(now);
  localStorage.setItem(DISTINCT_ID_KEY, id);
  return id;
}

// Placeholder ids are rejected rather than sent: they would merge unrelated
// visitors into one person. Returns null for an id that must not be used.
const PLACEHOLDER_IDS: ReadonlySet<unknown> = new Set([null, undefined, "", 0, "guest"]);

export function normalizeIdentifyId(id: unknown): string | null {
  if (PLACEHOLDER_IDS.has(id)) {
    return null;
  }
  if (typeof id === "string") {
    return id;
  }
  if (typeof id === "number") {
    return String(id);
  }
  return null;
}
