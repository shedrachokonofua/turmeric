// Deterministic FNV-1a 32-bit sampling over UTF-8 session ID bytes.
// Spec: initial value 2166136261, multiplier 16777619, unsigned arithmetic modulo 2^32.
// Include iff hash / 4294967296 < sample_rate (0 excludes all, 1 includes all).
export function fnv1a32(text: string): number {
  const bytes = new TextEncoder().encode(text);
  let hash = 2166136261;
  for (let i = 0; i < bytes.length; i++) {
    hash ^= bytes[i]!;
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  return hash >>> 0;
}

export function isSessionSampled(sessionId: string, sampleRate: number): boolean {
  if (sampleRate <= 0) return false;
  if (sampleRate >= 1) return true;
  return fnv1a32(sessionId) / 4294967296 < sampleRate;
}
