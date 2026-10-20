import { describe, expect, test } from "bun:test";

// Reference verifier for spec/token.md. It lives in the test, not the bundle:
// the browser SDK only carries tokens, and ingest is the one that verifies them.
type Verdict = "malformed" | "unknown_kid" | "bad_signature" | "expired" | "not_yet_valid" | "origin_mismatch";
type Claims = {
  kid: string;
  project: string;
  origin: string;
  session_id: string;
  user?: string;
  iat: number;
  exp: number;
};
type Outcome = { ok: true; claims: Claims } | { ok: false; error: Verdict };
type Vector = { name: string; token: string; origin: string; expect: string; claims?: Claims };

const LEEWAY_SECONDS = 60;
const MIN_KEY_BYTES = 32;
const BASE64URL = /^[A-Za-z0-9_-]+$/;

const vectors = (await Bun.file(
  new URL("../../../spec/token-vectors.json", import.meta.url),
).json()) as { now: number; keys: Record<string, string>; cases: Vector[] };

function decodeBase64url(segment: string): Uint8Array<ArrayBuffer> | null {
  if (!BASE64URL.test(segment) || segment.length % 4 === 1) {
    return null;
  }
  const padded = segment.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (segment.length % 4)) % 4);
  return Uint8Array.from(atob(padded), (c) => c.charCodeAt(0)) as Uint8Array<ArrayBuffer>;
}

function isClaims(value: unknown): value is Claims {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const c = value as Record<string, unknown>;
  return (
    typeof c.kid === "string" &&
    typeof c.project === "string" &&
    typeof c.origin === "string" &&
    typeof c.session_id === "string" &&
    (c.user === undefined || typeof c.user === "string") &&
    Number.isSafeInteger(c.iat) &&
    Number.isSafeInteger(c.exp)
  );
}

async function verify(
  token: string,
  opts: { keys: Record<string, string>; now: number; expectedOrigin: string },
): Promise<Outcome> {
  const fail = (error: Verdict): Outcome => ({ ok: false, error });

  const lastDot = token.lastIndexOf(".");
  if (lastDot === -1) {
    return fail("malformed");
  }
  const signed = token.slice(0, lastDot);
  const sigSegment = token.slice(lastDot + 1);
  const firstDot = signed.indexOf(".");
  if (firstDot === -1 || signed.slice(0, firstDot) !== "tmt1") {
    return fail("malformed");
  }
  const payloadSegment = signed.slice(firstDot + 1);
  if (payloadSegment === "" || sigSegment === "") {
    return fail("malformed");
  }

  const payloadBytes = decodeBase64url(payloadSegment);
  const sig = decodeBase64url(sigSegment);
  if (payloadBytes === null || sig === null) {
    return fail("malformed");
  }
  let claims: unknown;
  try {
    claims = JSON.parse(new TextDecoder().decode(payloadBytes));
  } catch {
    return fail("malformed");
  }
  if (!isClaims(claims)) {
    return fail("malformed");
  }

  if (!Object.hasOwn(opts.keys, claims.kid)) {
    return fail("unknown_kid");
  }
  const keyBytes = decodeBase64url(opts.keys[claims.kid] ?? "");
  if (keyBytes === null || keyBytes.length < MIN_KEY_BYTES) {
    return fail("malformed");
  }

  const key = await crypto.subtle.importKey("raw", keyBytes, { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  const macOk = await crypto.subtle.verify("HMAC", key, sig, new TextEncoder().encode(signed));
  if (!macOk) {
    return fail("bad_signature");
  }

  if (opts.now > claims.exp + LEEWAY_SECONDS) {
    return fail("expired");
  }
  if (opts.now < claims.iat - LEEWAY_SECONDS) {
    return fail("not_yet_valid");
  }
  if (claims.origin !== opts.expectedOrigin) {
    return fail("origin_mismatch");
  }
  return { ok: true, claims };
}

describe("ingest token verifier against spec/token-vectors.json", () => {
  for (const c of vectors.cases) {
    test(`${c.name} -> ${c.expect}`, async () => {
      const outcome = await verify(c.token, { keys: vectors.keys, now: vectors.now, expectedOrigin: c.origin });
      if (c.expect === "ok") {
        expect(outcome).toEqual({ ok: true, claims: c.claims as Claims });
      } else {
        expect(outcome).toEqual({ ok: false, error: c.expect as Verdict });
      }
    });
  }

  test("a signing key shorter than 32 bytes is malformed, not a valid key", async () => {
    const ok = vectors.cases.find((c) => c.name === "ok_basic");
    if (!ok) {
      throw new Error("ok_basic vector missing");
    }
    const shortKey = btoa("x".repeat(31)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    const outcome = await verify(ok.token, {
      keys: { ...vectors.keys, k1: shortKey },
      now: vectors.now,
      expectedOrigin: ok.origin,
    });
    expect(outcome).toEqual({ ok: false, error: "malformed" });
  });
});
