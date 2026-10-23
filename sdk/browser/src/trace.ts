export interface TraceContext {
  trace_id: string;
  span_id: string;
}

export function parseTraceparent(value: string | null): TraceContext | null {
  const match = value?.match(/^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/);
  if (!match || match[1] === "ff" || /^0+$/.test(match[2]!) || /^0+$/.test(match[3]!)) return null;
  return { trace_id: match[2]!, span_id: match[3]! };
}

export function createTrace(): TraceContext {
  return { trace_id: randomHex(16), span_id: randomHex(8) };
}

export function traceparent(trace: TraceContext): string {
  return `00-${trace.trace_id}-${trace.span_id}-01`;
}

function randomHex(size: number): string {
  const bytes = new Uint8Array(size);
  do { crypto.getRandomValues(bytes); } while (bytes.every(b => b === 0));
  return Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
}
