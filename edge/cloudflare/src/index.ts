import { EdgeConfigCache, type FetcherLike, type LoadedEdgeConfig } from "./config";
import { mintToken, verifyToken, type InjectedRemoteConfig, type TokenClaims } from "./token";

export { EdgeConfigCache, type EdgeConfig, type FetcherLike, type LoadedEdgeConfig } from "./config";
export {
  decodeKey,
  mintToken,
  verifyRemoteConfig,
  verifyToken,
  type InjectedRemoteConfig,
  type TokenClaims,
  type TokenError,
} from "./token";

export interface TurmericEdgeOptions {
  /** Project UUID used for X-Turmeric-Project against edge/config. */
  projectId: string;
  /** Edge credential (Bearer secret) used to read edge/config. */
  credential: string;
  /** Cloudflare Service Binding to the private aether-edge-telemetry Worker. */
  telemetryEdge: FetcherLike;
  /** Optional release/git SHA stamped into bootstrap config and X-Release. */
  release?: string;
  /** Optional consent cookie name (defaults to `turmeric_consent`). */
  consentCookie?: string;
  /** Optional authenticated user extractor (e.g. from session cookie or auth middleware). */
  getUser?: (request: Request) => string | undefined | Promise<string | undefined>;
  /** Optional clock override for tests (returns Unix ms). */
  nowMs?: () => number;
  /** Optional session ID generator override for tests. */
  newSessionId?: () => string;
  /** Optional shared config cache instance. */
  cache?: EdgeConfigCache;
}

const SDK_PREFIX = "/_turmeric/s/";
const INGEST_PATH = "/_turmeric/e";
const REPLAY_PATH = "/_turmeric/r";
const RENEW_PATH = "/_turmeric/renew";
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export interface InjectedConsent {
  analytics: boolean;
  replay: boolean;
  network: boolean;
}

interface ConsentState {
  mode: "full" | "cookieless" | "declined";
  categories: InjectedConsent;
}

function getCookie(request: Request, name: string): { value: string; present: boolean } {
  const header = request.headers.get("cookie");
  if (!header) return { value: "", present: false };
  for (const part of header.split(";")) {
    const eq = part.indexOf("=");
    if (eq === -1) continue;
    if (part.slice(0, eq).trim() === name) {
      return { value: part.slice(eq + 1).trim(), present: true };
    }
  }
  return { value: "", present: false };
}

function evaluateConsent(request: Request, cookieName: string, mode: string): ConsentState {
  if (mode !== "opt_in") {
    return { mode: "declined", categories: { analytics: false, replay: false, network: false } };
  }
  const cookie = getCookie(request, cookieName);
  if (!cookie.present) {
    return { mode: "cookieless", categories: { analytics: false, replay: false, network: false } };
  }
  const categories = { analytics: false, replay: false, network: false };
  for (const raw of cookie.value.split(",")) {
    const cat = raw.trim();
    if (cat === "none") {
      return { mode: "declined", categories: { analytics: false, replay: false, network: false } };
    }
    if (cat === "analytics") categories.analytics = true;
    else if (cat === "replay") categories.replay = true;
    else if (cat === "network") categories.network = true;
  }
  if (!categories.analytics) {
    return { mode: "declined", categories: { analytics: false, replay: false, network: false } };
  }
  return { mode: "full", categories };
}

function safeJsonForScriptTag(value: unknown): string {
  return JSON.stringify(value)
    .replaceAll("<", "\\u003c")
    .replaceAll(">", "\\u003e")
    .replaceAll("&", "\\u0026")
    .replaceAll("\u2028", "\\u2028")
    .replaceAll("\u2029", "\\u2029");
}

function json(body: unknown, status: number, extraHeaders?: Record<string, string>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
      ...extraHeaders,
    },
  });
}

function escapeAttr(value: string): string {
  return value
    .replaceAll("&", "&amp;")
    .replaceAll('"', "&quot;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

function defaultSessionId(): string {
  return crypto.randomUUID();
}

function originAllowed(allowed: string[], origin: string | null): boolean {
  if (!origin) return false;
  return allowed.includes(origin);
}

function corsHeaders(allowed: string[], origin: string | null): Record<string, string> {
  if (origin && originAllowed(allowed, origin)) {
    return { "access-control-allow-origin": origin };
  }
  return {};
}

async function injectHead(
  response: Response,
  request: Request,
  url: URL,
  loaded: LoadedEdgeConfig,
  bootstrap: {
    token: string;
    sessionId: string;
    distinctId: string | null;
    user: string | null;
    release: string | null;
    consent: ConsentState;
    shouldSetDid: boolean;
  },
): Promise<Response> {
  const sdk = loaded.config.sdk;
  if (!sdk) return response;

  const traceparent = response.headers.get("traceparent") ?? request.headers.get("traceparent");
  const metaTag = traceparent
    ? `<meta name="traceparent" content="${escapeAttr(traceparent)}">`
    : "";
  const cfg = {
    v: 1 as const,
    token: bootstrap.token,
    session_id: bootstrap.sessionId,
    distinct_id: bootstrap.distinctId,
    user: bootstrap.user,
    ingest_url: "",
    renew_url: RENEW_PATH,
    release: bootstrap.release,
    cookieless: bootstrap.consent.mode === "cookieless",
    consent: bootstrap.consent.categories,
    remote_config: loaded.remoteConfig,
  };
  const configScript =
    `<script type="application/json" id="turmeric-config" data-turmeric="v1">${safeJsonForScriptTag(cfg)}</script>`;
  const scriptTag =
    `<script async src="${escapeAttr(sdk.path)}" integrity="${escapeAttr(sdk.integrity)}" ` +
    `crossorigin="anonymous" data-turmeric="v1"></script>`;
  const snippet = `${metaTag}${configScript}${scriptTag}`;

  const outHeaders = new Headers(response.headers);
  outHeaders.set("turmeric-injected", "v1");
  if (bootstrap.release) {
    outHeaders.set("x-release", bootstrap.release);
  }
  if (bootstrap.consent.categories.analytics && loaded.remoteConfig.profiling) {
    outHeaders.set("document-policy", "js-profiling");
  }
  if (bootstrap.shouldSetDid && bootstrap.distinctId) {
    const secure = url.protocol === "https:" ? "; Secure" : "";
    outHeaders.append(
      "set-cookie",
      `turmeric_did=${bootstrap.distinctId}; Path=/; SameSite=Lax; Max-Age=34560000${secure}`,
    );
  }

  const rewriterCtor = (globalThis as unknown as {
    HTMLRewriter?: new () => {
      on(selector: string, handler: { element(el: { prepend(html: string, opts?: { html?: boolean }): void }): void }): unknown;
      transform(res: Response): Response;
    };
  }).HTMLRewriter;

  if (rewriterCtor) {
    const rw = new rewriterCtor();
    rw.on("head", {
      element(el) {
        el.prepend(snippet, { html: true });
      },
    });
    const transformed = rw.transform(response);
    return new Response(transformed.body, {
      status: transformed.status,
      statusText: transformed.statusText,
      headers: outHeaders,
    });
  }

  // Fallback for non-Workers test runtimes without HTMLRewriter.
  const html = await response.text();
  const updated = html.includes("<head>")
    ? html.replace("<head>", `<head>${snippet}`)
    : `${snippet}${html}`;
  outHeaders.delete("content-length");
  return new Response(updated, {
    status: response.status,
    statusText: response.statusText,
    headers: outHeaders,
  });
}

export function createTurmericEdge(opts: TurmericEdgeOptions) {
  const cache = opts.cache ?? new EdgeConfigCache();
  const nowMs = opts.nowMs ?? (() => Date.now());
  const newSessionId = opts.newSessionId ?? defaultSessionId;

  async function loadConfig(): Promise<LoadedEdgeConfig | null> {
    return cache.get({
      service: opts.telemetryEdge,
      projectId: opts.projectId,
      credential: opts.credential,
      nowMs: nowMs(),
    });
  }

  async function mintFor(
    loaded: LoadedEdgeConfig,
    origin: string,
    sessionId: string,
    user?: string,
  ): Promise<{ token: string; exp: number }> {
    const iat = Math.floor(nowMs() / 1000);
    const exp = iat + loaded.config.token_ttl_secs;
    const claims: TokenClaims = {
      kid: loaded.config.signing_key.kid,
      project: loaded.config.project,
      origin,
      session_id: sessionId,
      ...(user ? { user } : {}),
      iat,
      exp,
    };
    const token = await mintToken(claims, loaded.keyBytes);
    return { token, exp };
  }

  async function handleIngestProxy(request: Request, url: URL): Promise<Response> {
    if (request.method !== "POST") {
      return json({ error: "method_not_allowed" }, 405);
    }
    const loaded = await loadConfig();
    if (!loaded) {
      return json({ error: "unavailable" }, 503);
    }
    const origin = request.headers.get("origin");
    // spec/token.md: Origin check MUST run before token parsing.
    if (!originAllowed(loaded.config.allowed_origins, origin)) {
      return json({ error: "origin_not_allowed" }, 403);
    }
    const token = url.searchParams.get("t") ?? "";
    const nowUnix = Math.floor(nowMs() / 1000);
    const verified = await verifyToken(
      token,
      (kid) => (kid === loaded.config.signing_key.kid ? loaded.keyBytes : null),
      nowUnix,
      origin!,
    );
    if (!verified.ok) {
      const status = verified.error === "origin_mismatch" ? 403 : 401;
      return json({ error: verified.error }, status, corsHeaders(loaded.config.allowed_origins, origin));
    }

    const forwardHeaders = new Headers();
    for (const h of [
      "content-type",
      "content-encoding",
      "origin",
      "user-agent",
      "cf-ipcountry",
      "traceparent",
      "tracestate",
    ]) {
      const val = request.headers.get(h);
      if (val !== null) forwardHeaders.set(h, val);
    }

    const upstream = await opts.telemetryEdge.fetch(
      `https://edge/turmeric${url.pathname}${url.search}`,
      {
        method: "POST",
        headers: forwardHeaders,
        body: request.body,
      },
    );
    if (upstream.ok) {
      return json({ ok: true }, 200, corsHeaders(loaded.config.allowed_origins, origin));
    }
    return new Response(upstream.body, {
      status: upstream.status,
      headers: {
        "content-type": upstream.headers.get("content-type") ?? "application/json; charset=utf-8",
        ...corsHeaders(loaded.config.allowed_origins, origin),
      },
    });
  }

  async function handleRenew(request: Request, url: URL): Promise<Response> {
    if (request.method !== "POST") {
      return json({ error: "method_not_allowed" }, 405);
    }
    const loaded = await loadConfig();
    if (!loaded) {
      return json({ error: "unavailable" }, 503);
    }
    const origin = request.headers.get("origin") ?? url.origin;
    if (!originAllowed(loaded.config.allowed_origins, origin)) {
      return json({ error: "origin_not_allowed" }, 403);
    }
    let sessionId = newSessionId();
    try {
      const body = (await request.json()) as { session_id?: unknown };
      if (typeof body?.session_id === "string" && body.session_id.length > 0) {
        sessionId = body.session_id;
      }
    } catch {
      // Empty/non-JSON renew request falls back to a freshly generated session id.
    }
    const user = opts.getUser ? await opts.getUser(request) : undefined;
    const { token, exp } = await mintFor(loaded, origin, sessionId, user);
    return json(
      { token, exp, remote_config: loaded.config.remote_config },
      200,
      corsHeaders(loaded.config.allowed_origins, origin),
    );
  }

  return {
    async handle(request: Request, next: () => Promise<Response>): Promise<Response> {
      const url = new URL(request.url);

      if (url.pathname.startsWith(SDK_PREFIX)) {
        return opts.telemetryEdge.fetch(`https://edge/turmeric${url.pathname}`, {
          method: request.method,
          headers: request.headers,
        });
      }
      if (url.pathname === INGEST_PATH || url.pathname === REPLAY_PATH) {
        return handleIngestProxy(request, url);
      }
      if (url.pathname === RENEW_PATH) {
        return handleRenew(request, url);
      }

      const response = await next();
      const contentType = response.headers.get("content-type") ?? "";
      if (!contentType.toLowerCase().includes("text/html")) {
        return response;
      }

      // Fail open: any config/token error leaves the application HTML untouched.
      try {
        const loaded = await loadConfig();
        if (!loaded || !loaded.config.sdk) return response;
        if (!originAllowed(loaded.config.allowed_origins, url.origin)) return response;
        const consent = evaluateConsent(
          request,
          opts.consentCookie ?? "turmeric_consent",
          loaded.config.consent?.mode ?? "opt_in",
        );
        if (consent.mode === "declined") return response;

        const sidCookie = consent.mode === "full" ? getCookie(request, "turmeric_sid").value : "";
        const didCookie = consent.mode === "full" ? getCookie(request, "turmeric_did").value : "";
        const sessionId = UUID_RE.test(sidCookie) ? sidCookie : newSessionId();
        const distinctId =
          consent.mode === "full" ? (UUID_RE.test(didCookie) ? didCookie : newSessionId()) : null;
        const shouldSetDid = consent.mode === "full" && !UUID_RE.test(didCookie) && distinctId !== null;

        const user = opts.getUser ? await opts.getUser(request) : undefined;
        const { token } = await mintFor(loaded, url.origin, sessionId, user);
        return await injectHead(response, request, url, loaded, {
          token,
          sessionId,
          distinctId,
          user: user ?? null,
          release: opts.release ?? null,
          consent,
          shouldSetDid,
        });
      } catch {
        return response;
      }
    },
  };
}
