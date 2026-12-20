import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createTurmericEdge, decodeKey, mintToken, type EdgeConfig, type FetcherLike } from "../src/index";

const corpus = JSON.parse(
  readFileSync(join(import.meta.dir, "..", "..", "..", "spec", "token-vectors.json"), "utf8"),
) as { keys: Record<string, string> };

const PROJECT_UUID = "11111111-2222-3333-4444-555555555555";
const KEY_B64 = corpus.keys.k1;
const KEY_BYTES = decodeKey(KEY_B64)!;
const ORIGIN = "https://routefit.seven30.dev";
const NOW_MS = 1_792_454_400_000;

const SESSION_UUID = "019a0000-0000-7000-8000-000000000001";

async function signRemoteConfig(keyBytes: Uint8Array, overrides?: Record<string, unknown>): Promise<string> {
  const b64url = (bytes: Uint8Array) =>
    Buffer.from(bytes).toString("base64").replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
  const payload = b64url(
    new TextEncoder().encode(
      JSON.stringify({
        kid: "k1",
        project: "routefit",
        version: 1,
        iat: 1,
        config: {
          autocapture: true,
          canvas: false,
          console: true,
          errors: true,
          flush_interval_ms: 3000,
          frustration: true,
          mask_all_text: false,
          navigation: true,
          network: true,
          network_bodies: true,
          profiling: true,
          replay: true,
          sample_rate: 1,
          vitals: true,
          ...overrides,
        },
      }),
    ),
  );
  const key = await crypto.subtle.importKey(
    "raw",
    keyBytes.buffer.slice(keyBytes.byteOffset, keyBytes.byteOffset + keyBytes.byteLength) as ArrayBuffer,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = new Uint8Array(
    await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(`tmc1.${payload}`)),
  );
  return `tmc1.${payload}.${b64url(sig)}`;
}

const SAMPLE_CONFIG: EdgeConfig = {
  v: 1,
  project: "routefit",
  signing_key: { kid: "k1", key: KEY_B64 },
  allowed_origins: [ORIGIN],
  token_ttl_secs: 900,
  consent: { mode: "opt_in" },
  sdk: {
    path: "/_turmeric/s/0123456789abcdef.js",
    integrity: "sha384-testintegrity",
  },
  remote_config: await signRemoteConfig(KEY_BYTES),
  max_age_secs: 60,
};

function mockTelemetryEdge(opts?: { failConfig?: boolean }) {
  const calls: Array<{ url: string; method: string; headers: Headers; body: string }> = [];
  const fetcher: FetcherLike = {
    async fetch(input, init) {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = init?.method ?? "GET";
      const headers = new Headers(init?.headers);
      let body = "";
      if (init?.body) {
        body = await new Response(init.body).text();
      }
      calls.push({ url, method, headers, body });

      if (url === "https://edge/turmeric/api/v1/edge/config") {
        if (opts?.failConfig) return new Response("down", { status: 503 });
        return new Response(JSON.stringify(SAMPLE_CONFIG), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      if (url.startsWith("https://edge/turmeric/_turmeric/s/")) {
        return new Response("/* sdk */", {
          status: 200,
          headers: { "content-type": "text/javascript; charset=utf-8" },
        });
      }
      if (
        url.startsWith("https://edge/turmeric/_turmeric/e") ||
        url.startsWith("https://edge/turmeric/_turmeric/r")
      ) {
        return new Response(JSON.stringify({ accepted: true }), { status: 202 });
      }
      return new Response("not found", { status: 404 });
    },
  };
  return { fetcher, calls };
}

describe("createTurmericEdge", () => {
  test("injects #turmeric-config JSON block + SDK + traceparent and respects consent modes", async () => {
    const { fetcher, calls } = mockTelemetryEdge();
    const edge = createTurmericEdge({
      projectId: PROJECT_UUID,
      credential: "cred-1",
      telemetryEdge: fetcher,
      release: "rel-1",
      getUser: () => "ada@seven30.dev",
      nowMs: () => NOW_MS,
      newSessionId: () => SESSION_UUID,
    });

    // Absent consent cookie -> cookieless bootstrap JSON block
    const res = await edge.handle(
      new Request(`${ORIGIN}/dashboard`, {
        headers: { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
      }),
      async () =>
        new Response("<!doctype html><html><head><title>Hi</title></head><body>ok</body></html>", {
          headers: { "content-type": "text/html; charset=utf-8" },
        }),
    );

    expect(res.status).toBe(200);
    expect(res.headers.get("turmeric-injected")).toBe("v1");
    expect(res.headers.get("x-release")).toBe("rel-1");
    const html = await res.text();
    expect(html).toContain('<meta name="traceparent" content="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01">');
    expect(html).toContain('src="/_turmeric/s/0123456789abcdef.js"');
    expect(html).toContain('integrity="sha384-testintegrity"');
    const cfgMatch = html.match(/<script type="application\/json" id="turmeric-config" data-turmeric="v1">([^<]+)<\/script>/);
    expect(cfgMatch).not.toBeNull();
    const cfg = JSON.parse(cfgMatch![1]!);
    expect(cfg.v).toBe(1);
    expect(cfg.token).toMatch(/^tmt1\./);
    expect(cfg.session_id).toBe(SESSION_UUID);
    expect(cfg.distinct_id).toBeNull();
    expect(cfg.user).toBe("ada@seven30.dev");
    expect(cfg.renew_url).toBe("/_turmeric/renew");
    expect(cfg.release).toBe("rel-1");
    expect(cfg.cookieless).toBe(true);
    expect(cfg.consent).toEqual({ analytics: false, replay: false, network: false });
    expect(cfg.remote_config.version).toBe(1);
    expect(cfg.remote_config.autocapture).toBe(true);
    expect(calls[0].headers.get("x-turmeric-project")).toBe(PROJECT_UUID);
    expect(calls[0].headers.get("authorization")).toBe("Bearer cred-1");

    // Full consent cookie -> full mode + Document-Policy + turmeric_did cookie
    const fullRes = await edge.handle(
      new Request(`${ORIGIN}/dashboard`, {
        headers: { cookie: "turmeric_consent=analytics,replay,network" },
      }),
      async () =>
        new Response("<!doctype html><html><head><title>Hi</title></head><body>ok</body></html>", {
          headers: { "content-type": "text/html; charset=utf-8" },
        }),
    );
    expect(fullRes.headers.get("document-policy")).toBe("js-profiling");
    expect(fullRes.headers.get("set-cookie")).toContain(`turmeric_did=${SESSION_UUID}`);

    // Declined consent cookie -> untouched HTML
    const declinedRes = await edge.handle(
      new Request(`${ORIGIN}/dashboard`, {
        headers: { cookie: "turmeric_consent=none" },
      }),
      async () =>
        new Response("<!doctype html><html><head><title>Hi</title></head><body>ok</body></html>", {
          headers: { "content-type": "text/html; charset=utf-8" },
        }),
    );
    expect(declinedRes.headers.get("turmeric-injected")).toBeNull();
  });

  test("fails open when edge/config is unavailable", async () => {
    const { fetcher } = mockTelemetryEdge({ failConfig: true });
    const edge = createTurmericEdge({
      projectId: PROJECT_UUID,
      credential: "cred-1",
      telemetryEdge: fetcher,
    });
    const res = await edge.handle(
      new Request(`${ORIGIN}/`),
      async () => new Response("<html><head></head><body>app ok</body></html>", {
        headers: { "content-type": "text/html" },
      }),
    );
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("<html><head></head><body>app ok</body></html>");
  });

  test("verifies Origin before token and forwards valid batches to TELEMETRY_EDGE", async () => {
    const { fetcher, calls } = mockTelemetryEdge();
    const edge = createTurmericEdge({
      projectId: PROJECT_UUID,
      credential: "cred-1",
      telemetryEdge: fetcher,
      nowMs: () => NOW_MS,
    });

    // Disallowed origin -> 403 even with malformed token.
    const badOrigin = await edge.handle(
      new Request(`${ORIGIN}/_turmeric/e?t=garbage`, {
        method: "POST",
        headers: { origin: "https://evil.example" },
        body: "{}",
      }),
      async () => new Response("unused"),
    );
    expect(badOrigin.status).toBe(403);
    expect(await badOrigin.json()).toEqual({ error: "origin_not_allowed" });

    // Valid origin + expired token -> 401 so browser SDK triggers /_turmeric/renew.
    const expiredToken = await mintToken(
      {
        kid: "k1",
        project: "routefit",
        origin: ORIGIN,
        session_id: "s1",
        iat: Math.floor(NOW_MS / 1000) - 3600,
        exp: Math.floor(NOW_MS / 1000) - 120,
      },
      KEY_BYTES,
    );
    const expired = await edge.handle(
      new Request(`${ORIGIN}/_turmeric/e?t=${expiredToken}`, {
        method: "POST",
        headers: { origin: ORIGIN },
        body: "{}",
      }),
      async () => new Response("unused"),
    );
    expect(expired.status).toBe(401);
    expect(await expired.json()).toEqual({ error: "expired" });

    // Valid origin + valid token -> forwarded to TELEMETRY_EDGE, strips cookie/authorization.
    const validToken = await mintToken(
      {
        kid: "k1",
        project: "routefit",
        origin: ORIGIN,
        session_id: "s1",
        iat: Math.floor(NOW_MS / 1000) - 10,
        exp: Math.floor(NOW_MS / 1000) + 600,
      },
      KEY_BYTES,
    );
    const ok = await edge.handle(
      new Request(`${ORIGIN}/_turmeric/e?t=${validToken}&c=gzip`, {
        method: "POST",
        headers: {
          origin: ORIGIN,
          "content-type": "application/json",
          "content-encoding": "gzip",
          cookie: "secret=1",
          authorization: "Bearer app-secret",
        },
        body: "compressed-batch",
      }),
      async () => new Response("unused"),
    );
    expect(ok.status).toBe(200);
    const fwdCall = calls.find((c) => c.url.includes("/turmeric/_turmeric/e"));
    expect(fwdCall).toBeDefined();
    expect(fwdCall!.headers.get("cookie")).toBeNull();
    expect(fwdCall!.headers.get("authorization")).toBeNull();
    expect(fwdCall!.headers.get("content-encoding")).toBe("gzip");
    expect(fwdCall!.body).toBe("compressed-batch");
  });

  test("handles /_turmeric/renew and proxies /_turmeric/s/*.js", async () => {
    const { fetcher } = mockTelemetryEdge();
    const edge = createTurmericEdge({
      projectId: PROJECT_UUID,
      credential: "cred-1",
      telemetryEdge: fetcher,
      nowMs: () => NOW_MS,
    });

    const renew = await edge.handle(
      new Request(`${ORIGIN}/_turmeric/renew`, {
        method: "POST",
        headers: { origin: ORIGIN, "content-type": "application/json" },
        body: JSON.stringify({ session_id: "s-renew" }),
      }),
      async () => new Response("unused"),
    );
    expect(renew.status).toBe(200);
    const renewBody = (await renew.json()) as { token: string; exp: number };
    expect(renewBody.token.startsWith("tmt1.")).toBe(true);
    expect(renewBody.exp).toBe(Math.floor(NOW_MS / 1000) + 900);

    const sdk = await edge.handle(
      new Request(`${ORIGIN}/_turmeric/s/0123456789abcdef.js`),
      async () => new Response("unused"),
    );
    expect(sdk.status).toBe(200);
    expect(await sdk.text()).toBe("/* sdk */");
  });

  test("propagates response traceparent into <meta name=\"traceparent\"> when request omits it", async () => {
    const { fetcher } = mockTelemetryEdge();
    const edge = createTurmericEdge({
      projectId: PROJECT_UUID,
      credential: "cred-1",
      telemetryEdge: fetcher,
      nowMs: () => NOW_MS,
      newSessionId: () => SESSION_UUID,
    });
    const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const res = await edge.handle(
      new Request(`${ORIGIN}/`),
      async () =>
        new Response("<!doctype html><html><head><title>App</title></head><body>ok</body></html>", {
          headers: { "content-type": "text/html; charset=utf-8", traceparent },
        }),
    );
    expect(res.status).toBe(200);
    const html = await res.text();
    expect(html).toContain(`<meta name="traceparent" content="${traceparent}">`);
  });
});
