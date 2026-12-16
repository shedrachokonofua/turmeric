import { describe, expect, test } from "bun:test";
import { redactHeaders, redactText, redactUrl } from "../src/redact.ts";

type Vector = { input: string; output: string };
type HeadersVector = { input: Record<string, string>; output: Record<string, string> };
type Vectors = { text: Vector[]; url: Vector[]; headers: HeadersVector[]; body: Array<{ input: string | null; output: string | null }> };

const vectors = (await Bun.file(
  new URL("../../../spec/redaction-vectors.json", import.meta.url),
).json()) as Vectors;

describe("redactText", () => {
  for (const { input, output } of vectors.text) {
    test(`${JSON.stringify(input)} -> ${JSON.stringify(output)}`, () => {
      expect(redactText(input)).toBe(output);
    });
    test(`is idempotent on ${JSON.stringify(output)}`, () => {
      expect(redactText(output)).toBe(output);
    });
  }
});

describe("header floor", () => {
  for (const { input, output } of vectors.headers) {
    test(`${JSON.stringify(input)} -> ${JSON.stringify(output)}`, () => {
      expect(redactHeaders(input)).toEqual(output);
    });
    test(`is idempotent on ${JSON.stringify(output)}`, () => {
      expect(redactHeaders(output)).toEqual(output);
    });
  }
});

describe("body floor", () => {
  for (const { input, output } of vectors.body) {
    if (input === null || output === null) continue;
    test(JSON.stringify(input), () => {
      expect(redactText(input)).toBe(output);
      expect(redactText(output)).toBe(output);
    });
  }
});

describe("redactUrl", () => {
  for (const { input, output } of vectors.url) {
    test(`${JSON.stringify(input)} -> ${JSON.stringify(output)}`, () => {
      expect(redactUrl(input)).toBe(output);
    });
    test(`is idempotent on ${JSON.stringify(output)}`, () => {
      expect(redactUrl(output)).toBe(output);
    });
  }
});

describe("redactText linear performance", () => {
  test("stays linear on large double-escaped JSON bodies with many escaped quotes", () => {
    const inner = JSON.stringify({
      items: Array.from({ length: 3000 }, (_, i) => ({ k: `key${i}`, v: `val_${i}_hello_world` })),
    });
    const doubled = JSON.stringify([inner]);
    const started = performance.now();
    const out = redactText(doubled);
    const elapsed = performance.now() - started;
    expect(out).toBe(doubled);
    expect(elapsed).toBeLessThan(100);
  });
});

