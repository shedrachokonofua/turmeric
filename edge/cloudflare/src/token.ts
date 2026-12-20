export interface TokenClaims {
  kid: string;
  project: string;
  origin: string;
  session_id: string;
  user?: string;
  iat: number;
  exp: number;
}

export type TokenError =
  | "malformed"
  | "unknown_kid"
  | "bad_signature"
  | "expired"
  | "not_yet_valid"
  | "origin_mismatch";

export type VerifyResult =
  | { ok: true; claims: TokenClaims }
  | { ok: false; error: TokenError };

export const TOKEN_PREFIX = "tmt1";
export const REMOTE_CONFIG_PREFIX = "tmc1";
export const LEEWAY_SECS = 60;

export interface InjectedRemoteConfig {
  autocapture: boolean;
  canvas: boolean;
  console: boolean;
  errors: boolean;
  flush_interval_ms: number;
  frustration: boolean;
  mask_all_text: boolean;
  navigation: boolean;
  network: boolean;
  network_bodies: boolean;
  profiling: boolean;
  replay: boolean;
  sample_rate: number;
  vitals: boolean;
  version: number;
}
const MIN_KEY_LEN = 32;
const B64URL_RE = /^[A-Za-z0-9_-]+$/;

function base64UrlEncode(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

function base64UrlDecode(input: string): Uint8Array | null {
  if (!input || !B64URL_RE.test(input)) return null;
  const padded = input.replaceAll("-", "+").replaceAll("_", "/").padEnd(
    input.length + ((4 - (input.length % 4)) % 4),
    "=",
  );
  try {
    const binary = atob(padded);
    const out = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      out[i] = binary.charCodeAt(i);
    }
    return out;
  } catch {
    return null;
  }
}

export function decodeKey(encoded: string): Uint8Array | null {
  const bytes = base64UrlDecode(encoded);
  if (!bytes || bytes.byteLength < MIN_KEY_LEN) return null;
  return bytes;
}

async function hmacSha256(keyBytes: Uint8Array, message: Uint8Array): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey(
    "raw",
    keyBytes.buffer.slice(keyBytes.byteOffset, keyBytes.byteOffset + keyBytes.byteLength) as ArrayBuffer,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = await crypto.subtle.sign(
    "HMAC",
    key,
    message.buffer.slice(message.byteOffset, message.byteOffset + message.byteLength) as ArrayBuffer,
  );
  return new Uint8Array(sig);
}

function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  let diff = 0;
  for (let i = 0; i < a.byteLength; i++) {
    diff |= a[i] ^ b[i];
  }
  return diff === 0;
}

function serializeClaims(claims: TokenClaims): string {
  // Match spec/token.md field order exactly, omitting `user` when absent.
  const ordered: Record<string, string | number> = {
    kid: claims.kid,
    project: claims.project,
    origin: claims.origin,
    session_id: claims.session_id,
  };
  if (claims.user !== undefined) {
    ordered.user = claims.user;
  }
  ordered.iat = claims.iat;
  ordered.exp = claims.exp;
  return JSON.stringify(ordered);
}

function parseClaims(raw: unknown): TokenClaims | null {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  if (
    typeof obj.kid !== "string" ||
    typeof obj.project !== "string" ||
    typeof obj.origin !== "string" ||
    typeof obj.session_id !== "string" ||
    typeof obj.iat !== "number" ||
    !Number.isInteger(obj.iat) ||
    typeof obj.exp !== "number" ||
    !Number.isInteger(obj.exp)
  ) {
    return null;
  }
  if (obj.user !== undefined && typeof obj.user !== "string") {
    return null;
  }
  const claims: TokenClaims = {
    kid: obj.kid,
    project: obj.project,
    origin: obj.origin,
    session_id: obj.session_id,
    iat: obj.iat,
    exp: obj.exp,
  };
  if (typeof obj.user === "string") {
    claims.user = obj.user;
  }
  return claims;
}

export async function mintToken(claims: TokenClaims, keyBytes: Uint8Array): Promise<string> {
  if (keyBytes.byteLength < MIN_KEY_LEN) {
    throw new Error("signing key must be at least 32 bytes");
  }
  const payload = base64UrlEncode(new TextEncoder().encode(serializeClaims(claims)));
  const signingInput = `${TOKEN_PREFIX}.${payload}`;
  const sig = await hmacSha256(keyBytes, new TextEncoder().encode(signingInput));
  return `${signingInput}.${base64UrlEncode(sig)}`;
}

/**
 * Verifies a `tmt1.<payload>.<sig>` token in the exact order defined by
 * spec/token.md: parse -> kid lookup -> constant-time MAC -> time -> origin.
 */
export async function verifyToken(
  token: string,
  lookupKey: (kid: string) => Uint8Array | null | undefined,
  nowUnix: number,
  expectedOrigin?: string,
): Promise<VerifyResult> {
  // 1. Parse
  const lastDot = token.lastIndexOf(".");
  if (lastDot <= 0 || lastDot === token.length - 1) {
    return { ok: false, error: "malformed" };
  }
  const signingInput = token.slice(0, lastDot);
  const sigSegment = token.slice(lastDot + 1);
  if (!signingInput.startsWith(`${TOKEN_PREFIX}.`)) {
    return { ok: false, error: "malformed" };
  }
  const payloadSegment = signingInput.slice(TOKEN_PREFIX.length + 1);
  if (!payloadSegment || !sigSegment) {
    return { ok: false, error: "malformed" };
  }
  const payloadBytes = base64UrlDecode(payloadSegment);
  const sigBytes = base64UrlDecode(sigSegment);
  if (!payloadBytes || !sigBytes) {
    return { ok: false, error: "malformed" };
  }
  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(new TextDecoder().decode(payloadBytes));
  } catch {
    return { ok: false, error: "malformed" };
  }
  const claims = parseClaims(parsedJson);
  if (!claims) {
    return { ok: false, error: "malformed" };
  }

  // 2. Key lookup
  const keyBytes = lookupKey(claims.kid);
  if (!keyBytes || keyBytes.byteLength < MIN_KEY_LEN) {
    return { ok: false, error: "unknown_kid" };
  }

  // 3. Constant-time MAC over exact received `tmt1.<payload>` bytes
  const expectedSig = await hmacSha256(keyBytes, new TextEncoder().encode(signingInput));
  if (!constantTimeEqual(sigBytes, expectedSig)) {
    return { ok: false, error: "bad_signature" };
  }

  // 4. Time window with 60s leeway
  if (nowUnix > claims.exp + LEEWAY_SECS) {
    return { ok: false, error: "expired" };
  }
  if (nowUnix < claims.iat - LEEWAY_SECS) {
    return { ok: false, error: "not_yet_valid" };
  }

  // 5. Exact origin match
  if (expectedOrigin !== undefined && claims.origin !== expectedOrigin) {
    return { ok: false, error: "origin_mismatch" };
  }

  return { ok: true, claims };
}

/**
 * Verifies a signed `tmc1.<payload>.<sig>` remote config envelope with HMAC-SHA256
 * and flattens it to the `sdk-config.schema.json` `remote_config` object.
 */
export async function verifyRemoteConfig(
  signed: string,
  keyBytes: Uint8Array,
): Promise<InjectedRemoteConfig | null> {
  const parts = signed.split(".");
  if (parts.length !== 3 || parts[0] !== REMOTE_CONFIG_PREFIX || !parts[1] || !parts[2]) {
    return null;
  }
  const payloadBytes = base64UrlDecode(parts[1]);
  const sigBytes = base64UrlDecode(parts[2]);
  if (!payloadBytes || !sigBytes) return null;

  const expectedSig = await hmacSha256(keyBytes, new TextEncoder().encode(`${parts[0]}.${parts[1]}`));
  if (!constantTimeEqual(sigBytes, expectedSig)) return null;

  let parsed: { version?: unknown; config?: Record<string, unknown> };
  try {
    parsed = JSON.parse(new TextDecoder().decode(payloadBytes)) as {
      version?: unknown;
      config?: Record<string, unknown>;
    };
  } catch {
    return null;
  }
  const c = parsed.config;
  if (
    !c ||
    typeof parsed.version !== "number" ||
    !Number.isSafeInteger(parsed.version) ||
    parsed.version < 0 ||
    parsed.version > 4294967295 ||
    typeof c.autocapture !== "boolean" ||
    typeof c.canvas !== "boolean" ||
    typeof c.console !== "boolean" ||
    typeof c.errors !== "boolean" ||
    typeof c.flush_interval_ms !== "number" ||
    !Number.isSafeInteger(c.flush_interval_ms) ||
    c.flush_interval_ms < 100 ||
    typeof c.frustration !== "boolean" ||
    typeof c.mask_all_text !== "boolean" ||
    typeof c.navigation !== "boolean" ||
    typeof c.network !== "boolean" ||
    typeof c.network_bodies !== "boolean" ||
    typeof c.profiling !== "boolean" ||
    typeof c.replay !== "boolean" ||
    typeof c.sample_rate !== "number" ||
    !Number.isFinite(c.sample_rate) ||
    c.sample_rate < 0 ||
    c.sample_rate > 1 ||
    typeof c.vitals !== "boolean"
  ) {
    return null;
  }

  return {
    autocapture: c.autocapture,
    canvas: c.canvas,
    console: c.console,
    errors: c.errors,
    flush_interval_ms: c.flush_interval_ms,
    frustration: c.frustration,
    mask_all_text: c.mask_all_text,
    navigation: c.navigation,
    network: c.network,
    network_bodies: c.network_bodies,
    profiling: c.profiling,
    replay: c.replay,
    sample_rate: c.sample_rate,
    vitals: c.vitals,
    version: parsed.version,
  };
}
