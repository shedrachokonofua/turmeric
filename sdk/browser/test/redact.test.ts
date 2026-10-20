import { describe, expect, test } from "bun:test";
import { redactText, redactUrl } from "../src/redact.ts";

type Vector = { input: string; output: string };
type Vectors = { text: Vector[]; url: Vector[] };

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
