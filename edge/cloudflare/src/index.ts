import { EdgeConfigCache, type FetcherLike, type LoadedEdgeConfig } from "./config";
import { mintToken, verifyToken, type TokenClaims } from "./token";

export { EdgeConfigCache, type EdgeConfig, type FetcherLike, type LoadedEdgeConfig } from "./config";
export { decodeKey, mintToken, verifyToken, type TokenClaims, type TokenError } from "./token";

export interface TurmericEdgeOptions {
  /** Project UUID used for X-Turmeric-Project against edge/config. */
  projectId: string;
  /** Edge credential (Bearer secret) used to read edge/config. */
  credential: string;
  /** Cloudflare Service Binding to the private aether-edge-telemetry Worker. */
  telemetryEdge: FetcherLike;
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
  loaded: LoadedEdgeConfig,
  token: string,
): Promise<Response> {
  const sdk = loaded.config.sdk;
  if (!sdk) return response;

  const traceparent = request.headers.get("traceparent");
  const metaTag = traceparent
    ? `<meta name="traceparent" content="${escapeAttr(traceparent)}">`
    : "";
  const scriptTag =
    `<script src="${escapeAttr(sdk.path)}" integrity="${escapeAttr(sdk.integrity)}" ` +
    `crossorigin="anonymous" data-turmeric-token="${escapeAttr(token)}" ` +
    `data-turmeric-config="${escapeAttr(loaded.config.remote_config)}"></script>`;
  const snippet = `${metaTag}${scriptTag}`;

  const outHeaders = new Headers(response.headers);
  outHeaders.set("document-policy", "js-profiling");

  const rewriterCtor = (globalThis as unknown as {
    HTMLRewriter?: new () => {
      on(selector: string, handler: { element(el: { append(html: string, opts?: { html?: boolean }): void }): void }): unknown;
      transform(res: Response): Response;
    };
  }).HTMLRewriter;

  if (rewriterCtor) {
    const rw = new rewriterCtor();
    rw.on("head", {
      element(el) {
        el.append(snippet, { html: true });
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
  const updated = html.includes("</head>")
    ? html.replace("</head>", `${snippet}</head>`)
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
        const user = opts.getUser ? await opts.getUser(request) : undefined;
        const { token } = await mintFor(loaded, url.origin, newSessionId(), user);
        return await injectHead(response, request, loaded, token);
      } catch {
        return response;
      }
    },
  };
}
