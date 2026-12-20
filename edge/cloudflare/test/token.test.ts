import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { decodeKey, mintToken, verifyToken, type TokenClaims } from "../src/token";

interface Corpus {
  now: number;
  keys: Record<string, string>;
  cases: Array<{
    name: string;
    token: string;
    origin: string;
    expect: string;
    claims?: TokenClaims;
  }>;
}

const corpusPath = join(import.meta.dir, "..", "..", "..", "spec", "token-vectors.json");
const corpus = JSON.parse(readFileSync(corpusPath, "utf8")) as Corpus;
const decodedKeys = new Map<string, Uint8Array>();
for (const [kid, raw] of Object.entries(corpus.keys)) {
  const bytes = decodeKey(raw);
  if (!bytes) throw new Error(`invalid corpus key ${kid}`);
  decodedKeys.set(kid, bytes);
}

describe("tmt1 shared corpus (spec/token-vectors.json)", () => {
  for (const tc of corpus.cases) {
    test(tc.name, async () => {
      const result = await verifyToken(
        tc.token,
        (kid) => decodedKeys.get(kid),
        corpus.now,
        tc.origin,
      );
      if (tc.expect === "ok") {
        expect(result.ok).toBe(true);
        if (result.ok) {
          expect(result.claims).toEqual(tc.claims!);
        }
      } else {
        expect(result.ok).toBe(false);
        if (!result.ok) {
          expect(result.error as string).toBe(tc.expect);
        }
      }
    });
  }

  test("round-trips mintToken matching exact ok_basic vector", async () => {
    const okBasic = corpus.cases.find((c) => c.name === "ok_basic")!;
    const minted = await mintToken(okBasic.claims!, decodedKeys.get("k1")!);
    expect(minted).toBe(okBasic.token);
  });

  test("decodeKey rejects short keys", () => {
    expect(decodeKey("AAAA")).toBeNull();
  });
});
