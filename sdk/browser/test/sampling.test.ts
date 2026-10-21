import { describe, expect, test } from "bun:test";
import { fnv1a32, isSessionSampled } from "../src/sampling.ts";

describe("fnv1a32", () => {
  test("hashes the empty input to the FNV-1a offset basis", () => {
    expect(fnv1a32("")).toBe(0x811c9dc5);
  });

  test("matches the FNV-1a reference value for a short ASCII input", () => {
    expect(fnv1a32("hello")).toBe(0x4f9f2cab);
  });
});

describe("isSessionSampled at an intermediate rate", () => {
  test("includes a session whose hash fraction is below the rate", () => {
    expect(isSessionSampled("hello", 0.5)).toBe(true);
  });

  test("excludes a session whose hash fraction is at or above the rate", () => {
    expect(isSessionSampled("", 0.5)).toBe(false);
    expect(isSessionSampled("hello", 0.3)).toBe(false);
  });
});
