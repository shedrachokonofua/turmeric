import { describe, expect, test } from "bun:test";
import { redactHeaders, redactText, redactUrl } from "../src/redact.ts";

type Vector = { input: string; output: string };
type HeaderVector = { input: Record<string, string>; output: Record<string, string> };
type Vectors = {
  text: Vector[];
  url: Vector[];
  headers: HeaderVector[];
  body: Array<{ input: string | null; output: string | null }>;
};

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
    test(JSON.stringify(input), () => {
      expect(redactHeaders(input)).toEqual(output);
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

describe("redactUrl percent-encoded emails", () => {
  const cases: Array<[string, string]> = [
    ["https://app.example.test/users/ada%40example.com/profile", "https://app.example.test/users/[REDACTED:email]/profile"],
    ["https://app.example.test/search?user=ada%40example.com&page=2", "https://app.example.test/search?user=[REDACTED:email]&page=2"],
    ["https://app.example.test/files/a%2Fada%40example.com", "https://app.example.test/files/a%2F[REDACTED:email]"],
    ["https://app.example.test/a%2Fb?next=%2Fusers%2Fada%40example.com", "https://app.example.test/a%2Fb?next=%2Fusers%2F[REDACTED:email]"],
  ];
  for (const [input, output] of cases) {
    test(`${input} -> ${output}`, () => {
      expect(redactUrl(input)).toBe(output);
    });
    test(`is idempotent on ${output}`, () => {
      expect(redactUrl(output)).toBe(output);
    });
  }
});
