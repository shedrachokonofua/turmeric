import { expect, test } from "bun:test";
import { createTrace, parseTraceparent, traceparent } from "../src/trace.ts";

test("created trace contexts are valid W3C traceparent values with nonzero ids", () => {
  for (let i = 0; i < 32; i++) {
    const trace = createTrace();
    expect(trace.trace_id).toMatch(/^[0-9a-f]{32}$/);
    expect(trace.span_id).toMatch(/^[0-9a-f]{16}$/);
    expect(trace.trace_id).not.toBe("0".repeat(32));
    expect(trace.span_id).not.toBe("0".repeat(16));
    expect(parseTraceparent(traceparent(trace))).toEqual(trace);
  }
});

for (const [name, value] of [
  ["valid lowercase header", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"],
  ["ignored flags are accepted", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-ff"],
] as const) {
  test(`${name} is parsed`, () => {
    expect(parseTraceparent(value)).toEqual({ trace_id: "0123456789abcdef0123456789abcdef", span_id: "0123456789abcdef" });
  });
}

for (const [name, value] of [
  ["missing", null],
  ["empty", ""],
  ["uppercase", "00-0123456789ABCDEF0123456789ABCDEF-0123456789ABCDEF-01"],
  ["wrong lengths", "00-0123456789abcdef-0123456789abcdef0123-01"],
  ["nonzero flags version ff", "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-01"],
  ["zero trace id", "00-00000000000000000000000000000000-0123456789abcdef-01"],
  ["zero span id", "00-0123456789abcdef0123456789abcdef-0000000000000000-01"],
] as const) {
  test(`${name} is rejected`, () => {
    expect(parseTraceparent(value)).toBeNull();
  });
}
