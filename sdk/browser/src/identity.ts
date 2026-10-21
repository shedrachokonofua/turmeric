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

// Holds an anonymous id only while storage refuses writes. A persisted id is never
// mirrored here, so a value another tab clears from storage is not resurrected.
let memoryDistinctId: string | null = null;

const UUID_V7_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

// The creation time a UUIDv7 encodes, or null for any other id.
export function uuidv7Timestamp(id: string): number | null {
  if (!UUID_V7_REGEX.test(id)) return null;
  return parseInt(id.slice(0, 8) + id.slice(9, 13), 16);
}

function readStored(): string | null {
  try {
    const stored = localStorage.getItem(DISTINCT_ID_KEY);
    return stored !== null && stored !== "" ? stored : memoryDistinctId;
  } catch {
    return memoryDistinctId;
  }
}

function persist(id: string): void {
  try {
    localStorage.setItem(DISTINCT_ID_KEY, id);
    memoryDistinctId = null;
  } catch {
    // Identity still resolves in memory when the store is unavailable.
    memoryDistinctId = id;
  }
}

// Returns the stored anonymous id, minting one on first use. Storage is read on
// every call so a value cleared by another tab is not resurrected from memory.
export function anonymousDistinctId(now: number = Date.now()): string {
  const stored = readStored();
  if (stored !== null) {
    return stored;
  }
  const id = uuidv7(now);
  persist(id);
  return id;
}

// Adopts an externally supplied id only when nothing is persisted yet, so an
// existing visitor keeps the identity they already have.
export function adoptInjectedDistinctId(id: string): void {
  if (readStored() === null) {
    persist(id);
  }
}

export function clearStoredDistinctId(): void {
  memoryDistinctId = null;
  try {
    localStorage.removeItem(DISTINCT_ID_KEY);
  } catch {
    // Nothing to clear when the store is unavailable.
  }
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
