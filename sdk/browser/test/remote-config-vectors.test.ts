import { describe, expect, test } from "bun:test";
import { readFile } from "node:fs/promises";

// Reference verifier for spec/edge.md. It lives in the test, not the bundle:
// the browser SDK only consumes the flattened bootstrap, and the edge is the
// one that verifies tmc1.
type Verdict = "malformed" | "unknown_kid" | "bad_signature" | "project_mismatch";
type Claims = {
  kid: string;
  project: string;
  version: number;
  iat: number;
  config: Record<string, unknown>;
};
type Outcome = { ok: true; claims: Claims } | { ok: false; error: Verdict };
type Vector = { name: string; doc: string; expect: string; claims?: Claims };

const vectors = JSON.parse(
  await readFile(new URL("../../../spec/remote-config-vectors.json", import.meta.url), "utf8"),
) as { keys: Record<string, string>; project: string; cases: Vector[] };

const BASE64URL = /^[A-Za-z0-9_-]+$/;

function decode(segment: string): Uint8Array<ArrayBuffer> | null {
  if (!BASE64URL.test(segment) || segment.length % 4 === 1) return null;
  const padded = segment.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (segment.length % 4)) % 4);
  return Uint8Array.from(atob(padded), (char) => char.charCodeAt(0)) as Uint8Array<ArrayBuffer>;
}

function fail(error: Verdict): Outcome {
  return { ok: false, error };
}

async function verify(doc: string, keys: Record<string, string>, project: string): Promise<Outcome> {
  const split = doc.lastIndexOf(".");
  if (split < 0 || doc.includes("\n") || doc.includes("\r")) return fail("malformed");
  const input = doc.slice(0, split);
  const signature = doc.slice(split + 1);
  if (!input.startsWith("tmc1.") || input.length === "tmc1.".length || signature.length === 0) return fail("malformed");
  const payload = decode(input.slice("tmc1.".length));
  const sig = decode(signature);
  if (payload === null || sig === null) return fail("malformed");
  let raw: Record<string, unknown>;
  try {
    raw = JSON.parse(new TextDecoder().decode(payload));
  } catch {
    return fail("malformed");
  }
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return fail("malformed");
  if (typeof raw.kid !== "string" || raw.kid.length === 0 || typeof raw.project !== "string" || raw.project.length === 0) {
    return fail("malformed");
  }
  if (!Number.isSafeInteger(raw.version) || (raw.version as number) < 0 || (raw.version as number) > 4294967295) {
    return fail("malformed");
  }
  if (!Number.isSafeInteger(raw.iat)) return fail("malformed");
  if (raw.config === undefined || raw.config === null || typeof raw.config !== "object" || Array.isArray(raw.config)) {
    return fail("malformed");
  }
  const encoded = keys[raw.kid];
  if (encoded === undefined) return fail("unknown_kid");
  const key = decode(encoded);
  if (key === null || key.length < 32) return fail("malformed");
  const cryptoKey = await crypto.subtle.importKey("raw", key, { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  const valid = await crypto.subtle.verify("HMAC", cryptoKey, sig, new TextEncoder().encode(input));
  if (!valid) return fail("bad_signature");
  if (raw.project !== project) return fail("project_mismatch");
  return {
    ok: true,
    claims: {
      kid: raw.kid,
      project: raw.project,
      version: raw.version as number,
      iat: raw.iat as number,
      config: raw.config as Record<string, unknown>,
    },
  };
}

describe("remote config verifier against spec/remote-config-vectors.json", () => {
  for (const item of vectors.cases) {
    test(`${item.name} -> ${item.expect}`, async () => {
      const outcome = await verify(item.doc, vectors.keys, vectors.project);
      if (item.expect === "ok") {
        expect(outcome).toEqual({ ok: true, claims: item.claims as Claims });
      } else {
        expect(outcome).toEqual({ ok: false, error: item.expect as Verdict });
      }
    });
  }
});
