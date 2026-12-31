import type { FetchLike, ScheduleRetry } from "./transport.ts";

export interface TokenClaims {
  kid: string;
  project: string;
  origin: string;
  session_id: string;
  user?: string;
  iat: number;
  exp: number;
}

/** Decodes untrusted claims; signature verification belongs to ingest. */
export function decodeClaims(token: string): TokenClaims | null {
  try {
    const parts = token.split(".");
    if (parts.length !== 3 || parts[0] !== "tmt1" || !/^[A-Za-z0-9_-]+$/.test(parts[1]!)) return null;
    const segment = parts[1]!.replace(/-/g, "+").replace(/_/g, "/");
    const bytes = Uint8Array.from(atob(segment + "=".repeat((4 - segment.length % 4) % 4)), c => c.charCodeAt(0));
    const c = JSON.parse(new TextDecoder().decode(bytes));
    if (!c || typeof c.kid !== "string" || typeof c.project !== "string" ||
      typeof c.origin !== "string" || typeof c.session_id !== "string" ||
      (c.user !== undefined && typeof c.user !== "string") ||
      !Number.isSafeInteger(c.iat) || !Number.isSafeInteger(c.exp)) return null;
    return c;
  } catch {
    return null;
  }
}

export interface Tokens {
  /** Explicitly selected session, or the latest requested session in standalone use. */
  current(): string | null;
  setSession(sessionId: string): void;
  cachedFor(sessionId: string): string | null;
  forSession(sessionId: string): Promise<string | null>;
  invalidate(sessionId: string): void;
}

export interface TokenOptions {
  initial: string;
  renewUrl?: string;
  fetch?: FetchLike;
  clock?: () => number;
  schedule?: ScheduleRetry;
}

const MAX_TIMEOUT_MS = 2_147_483_647;

export type RenewalOutcome =
  | { kind: "ok"; token: string }
  | { kind: "blocked"; status: number }
  | { kind: "retry"; status?: number };

const outcomeRenewers = new WeakMap<Tokens, (sessionId: string) => Promise<RenewalOutcome>>();

/** Requests a token with renewal classification without changing the Tokens interface. */
export async function requestToken(tokens: Tokens, sessionId: string): Promise<RenewalOutcome> {
  const cached = tokens.cachedFor(sessionId);
  if (cached !== null) return { kind: "ok", token: cached };
  const renew = outcomeRenewers.get(tokens);
  if (renew) return renew(sessionId);
  const token = await tokens.forSession(sessionId).catch(() => null);
  return token === null ? { kind: "retry" } : { kind: "ok", token };
}

export function createTokens(opts: TokenOptions): Tokens {
  const clock = opts.clock ?? Date.now;
  const schedule = opts.schedule ?? ((run, ms) => { setTimeout(() => void run(), ms); });
  const fetchFn = opts.fetch ?? ((url, init) => fetch(url, init));
  const cache = new Map<string, { token: string; claims: TokenClaims }>();
  const pending = new Map<string, Promise<RenewalOutcome>>();
  const initial = decodeClaims(opts.initial);
  let current = initial?.session_id ?? null;
  let explicitSession = false;
  let generation = 0;
  let failures = 0;

  function cachedFor(id: string): string | null {
    if (!opts.renewUrl && !initial) return opts.initial;
    const entry = cache.get(id);
    if (!entry) return null;
    if (entry.claims.exp * 1000 <= clock()) {
      cache.delete(id);
      return null;
    }
    return entry.token;
  }

  function arm(id: string, delay: number): void {
    const ticket = ++generation;
    const clamped = Math.max(0, delay);
    // Clamp per-timer delays to signed 32-bit max so long-lived tokens do not
    // overflow setTimeout into a 1 ms renewal spin loop.
    if (clamped > MAX_TIMEOUT_MS) {
      schedule(async () => {
        if (ticket !== generation || current !== id) return;
        arm(id, clamped - MAX_TIMEOUT_MS);
      }, MAX_TIMEOUT_MS);
      return;
    }
    schedule(async () => {
      if (ticket !== generation || current !== id) return;
      const renewed = await renew(id);
      if (renewed.kind !== "ok" && ticket === generation && current === id) {
        arm(id, Math.min(60_000, 1000 * 2 ** Math.min(failures++, 6)));
      }
    }, clamped);
  }

  function activate(id: string): void {
    current = id;
    failures = 0;
    const entry = cache.get(id);
    if (opts.renewUrl && entry) {
      arm(id, (entry.claims.iat + 0.8 * (entry.claims.exp - entry.claims.iat)) * 1000 - clock());
    } else {
      generation++;
    }
  }

  async function request(id: string): Promise<RenewalOutcome> {
    try {
      const response = await fetchFn(opts.renewUrl!, {
        method: "POST",
        credentials: "same-origin",
        redirect: "manual",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ session_id: id }),
      });
      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        return { kind: "blocked", status: response.status };
      }
      if (response.status === 401 || response.status === 403) {
        return { kind: "blocked", status: response.status };
      }
      if (!response.ok) return { kind: "retry", status: response.status };
      const contentType = response.headers.get("content-type")?.toLowerCase() ?? "";
      if (contentType.includes("text/html") || contentType.includes("application/xhtml")) {
        return { kind: "blocked", status: response.status };
      }
      const body = await response.json().catch(() => null);
      const claims = body && typeof body.token === "string" ? decodeClaims(body.token) : null;
      if (!claims || claims.session_id !== id || body.session_id !== id || body.exp !== claims.exp || claims.exp * 1000 <= clock()) {
        return { kind: "blocked", status: response.status };
      }
      cache.delete(id);
      cache.set(id, { token: body.token, claims });
      for (const [session, entry] of cache) {
        if (entry.claims.exp * 1000 <= clock()) cache.delete(session);
      }
      while (cache.size > 4) cache.delete(cache.keys().next().value!);
      if (current === id) activate(id);
      return { kind: "ok", token: body.token };
    } catch {
      return { kind: "retry" };
    }
  }

  function renew(id: string): Promise<RenewalOutcome> {
    if (!opts.renewUrl) return Promise.resolve({ kind: "retry" });
    const existing = pending.get(id);
    if (existing) return existing;
    const promise = request(id).finally(() => { pending.delete(id); });
    pending.set(id, promise);
    return promise;
  }

  if (initial && initial.exp * 1000 > clock()) cache.set(initial.session_id, { token: opts.initial, claims: initial });
  if (current) activate(current);
  const tokens: Tokens = {
    current: () => current,
    setSession(id) {
      explicitSession = true;
      if (current !== id) activate(id);
    },
    cachedFor,
    forSession(id) {
      if (!explicitSession && current !== id) activate(id);
      const token = cachedFor(id);
      return token === null ? renew(id).then((outcome) => (outcome.kind === "ok" ? outcome.token : null)) : Promise.resolve(token);
    },
    invalidate(id) {
      cache.delete(id);
      if (current === id) generation++;
    },
  };
  outcomeRenewers.set(tokens, (id) => {
    if (!explicitSession && current !== id) activate(id);
    const token = cachedFor(id);
    return token === null ? renew(id) : Promise.resolve({ kind: "ok", token });
  });
  return tokens;
}
