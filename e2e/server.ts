import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { readFile } from "node:fs/promises";
import { receiveMetrics, replayMetrics } from "./metrics";

export const AUTH_STUB_COOKIE = "stub_auth=1";
export const AUTH_STUB_USER = "ada@example.com";
export const PLAIN_APP_PORT = 4180;
export const AUTH_STUB_PORT = 4181;

// Playwright runs tests in worker processes, so the plain app's request log is
// read over HTTP at PATHS_ROUTE rather than through a shared in-process value.
export const PLAIN_APP_PATHS_ROUTE = "/__paths";

export async function startHarnessServers(): Promise<() => Promise<void>> {
  const fixture = createServer(fixtureHandler);
  const plain = createServer(plainAppHandler);
  const auth = createServer(authStubHandler);
  const servers = [fixture, plain, auth];
  try {
    await listen(fixture, 4173);
    await Promise.all([listen(plain, PLAIN_APP_PORT), listen(auth, AUTH_STUB_PORT)]);
  } catch (error) {
    await Promise.all(servers.map(close));
    throw error;
  }
  return () => Promise.all(servers.map(close)).then(() => undefined);
}

function listen(server: Server, port: number): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  server.once("error", reject);
  server.listen(port, "127.0.0.1", () => {
    server.off("error", reject);
    resolve();
  });
  return promise;
}

// close() must be called before closeAllConnections(): Bun rejects close() with
// ERR_SERVER_NOT_RUNNING when the connections are dropped first.
function close(server: Server): Promise<void> {
  if (!server.listening) return Promise.resolve();
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  server.close(error => error ? reject(error) : resolve());
  server.closeAllConnections();
  return promise;
}

async function fixtureHandler(req: IncomingMessage, res: ServerResponse) {
  const path = new URL(req.url ?? "/", "http://127.0.0.1:4173").pathname;
  const params = new URL(req.url ?? "/", "http://127.0.0.1:4173").searchParams;
  if (path === "/__metrics" && req.method === "POST") {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    receiveMetrics(Buffer.concat(chunks));
    res.writeHead(200, { "Content-Type": "application/x-protobuf" }).end();
    return;
  }
  if (path === "/__metrics") {
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(replayMetrics));
    return;
  }
  if (/^\/sdk\/[0-9a-f]{16}\.js$/.test(path)) {
    res.writeHead(307, { Location: `http://127.0.0.1:8081/_turmeric/s/${path.slice(5)}` }).end();
    return;
  }
  if (path === "/nested/assets/page") {
    const manifest = JSON.parse(await readFile(new URL("../sdk/browser/dist/manifest.json", import.meta.url), "utf8"));
    const mode = params.get("mode");
    const token = params.get("token") ?? `tmt1.e30.${"a".repeat(43)}`;
    const session = params.has("token") ? JSON.parse(Buffer.from(token.split(".")[1]!, "base64url").toString()).session_id : "01900000-0000-7000-8000-000000000001";
    const nonce = "asset-smoke-nonce";
    res.writeHead(200, {
      "Content-Type": "text/html",
      "Content-Security-Policy": `script-src 'nonce-${nonce}' 'strict-dynamic'; object-src 'none'`,
    });
    const config = {
      v: 1, token, session_id: session,
      distinct_id: null, user: null, ingest_url: "http://127.0.0.1:8081", renew_url: "/_turmeric/renew", release: null, cookieless: mode === "cookieless",
      consent: { analytics: mode !== "cookieless", replay: false, network: false },
      remote_config: { version: 1, autocapture: true, canvas: false, console: false, errors: false, flush_interval_ms: 1000, frustration: mode !== "disabled", mask_all_text: true, navigation: true, network: false, network_bodies: false, profiling: true, replay: false, sample_rate: 1, vitals: mode !== "disabled" },
    };
    const bootstrap = req.url?.includes("injected=1") ? `<script id="turmeric-config" type="application/json" nonce="${nonce}" data-turmeric="v1">${JSON.stringify(config)}</script>` : "";
    res.end(`<html><head><base href="https://unrelated.invalid/base/"></head><body><h1>Real browser vital fixture</h1><button id="dead">Dead</button>${bootstrap}<script nonce="${nonce}" src="http://127.0.0.1:8081/_turmeric/s/${manifest.entry}"></script></body></html>`);
    return;
  }
  const asset = path === "/sdk/turmeric.iife.js"
    ? new URL("../sdk/browser/dist/turmeric.iife.js", import.meta.url)
    : path === "/fixture/app.js"
      ? new URL("fixture/app.js", import.meta.url)
      : new URL("fixture/index.html", import.meta.url);
  try {
    const body = await readFile(asset);
    res.writeHead(200, { "Content-Type": asset.pathname.endsWith(".js") ? "text/javascript" : "text/html" });
    res.end(body);
  } catch (error) {
    console.error(error);
    res.writeHead(500).end("Fixture asset unavailable");
  }
}

// The plain app is the upstream behind Caddy and carries no turmeric code. Any
// /_turmeric/* request that reaches it is a routing bug, so it answers 404 and
// the request is recorded for the test to assert on.
const plainPaths: string[] = [];

async function plainAppHandler(req: IncomingMessage, res: ServerResponse) {
  const path = new URL(req.url ?? "/", `http://127.0.0.1:${PLAIN_APP_PORT}`).pathname;
  if (path === PLAIN_APP_PATHS_ROUTE) {
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(plainPaths));
    return;
  }
  plainPaths.push(path);
  if (path === "/capture-api") {
    res.writeHead(500, { "Content-Type": "application/json" }).end(JSON.stringify({ email: "capture-private@example.com", authorized: req.headers.authorization === "Bearer COMPOSED_AUTH_SECRET", traceparent: req.headers.traceparent }));
    return;
  }
  if (path === "/capture.min.js" || path === "/capture-raw.js") {
    const body = path === "/capture.min.js"
      ? await readFile(new URL("fixture/plain/capture.min.js", import.meta.url), "utf8")
      : 'document.getElementById("raw").onclick=function(){throw new Error("composed raw failure")};';
    res.writeHead(200, { "Content-Type": "text/javascript" }).end(body);
    return;
  }
  if (path === "/capture.css") {
    const run = new URL(req.url!, "http://fixture").searchParams.get("budget");
    const font = Buffer.from(`synthetic-font-${run ?? "capture"}-`.repeat(40)).toString("base64");
    res.writeHead(200, { "Content-Type": "text/css" }).end((run ? `@font-face{font-family:budget;src:url(data:font/woff2;base64,${font})}\n` : "") + ".capture-shared { color: rgb(10, 20, 30); padding: 12px; }\n".repeat(20));
    return;
  }
  if (path === "/capture") {
    const params = new URL(req.url!, `http://127.0.0.1:${PLAIN_APP_PORT}`).searchParams;
    res.writeHead(200, {
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": `script-src 'nonce-capture-e2e' 'strict-dynamic'; worker-src ${params.has("no-worker") ? "'none'" : "'self' blob:"}; object-src 'none'`,
    }).end(`<!doctype html><html><head>${params.has("base") ? '<base href="http://127.0.0.1:4173/">' : ""}<link rel="stylesheet" href="http://127.0.0.1:4174/capture.css${params.has("budget") ? `?budget=${params.get("budget")}` : ""}"></head><body>
      <h1 class="capture-shared" data-turmeric-unmask>Composed capture largest contentful paint</h1>
      ${params.has("budget") ? `<img alt="shared benchmark" src="data:image/svg+xml;base64,${Buffer.from(`<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><!--${params.get("budget")}${"shared-image".repeat(40)}--><rect width="10" height="10"/></svg>`).toString("base64")}">` : ""}
      <button id="dead">Dead</button><button id="rage">Rage</button><button id="slow">Slow</button>
      <button id="api">API</button><button id="mapped">Mapped</button><button id="raw">Raw</button>
      <button id="console">Console</button><button id="long">Long task</button>
      <input id="private-input"><p id="result" data-turmeric-unmask></p>
      <script nonce="capture-e2e" src="http://127.0.0.1:4174/capture.min.js"></script>
      <script nonce="capture-e2e" src="http://127.0.0.1:4174/capture-raw.js"></script>
      </body></html>`);
    return;
  }
  if (path === "/replay") {
    const params = new URL(req.url!, `http://127.0.0.1:${PLAIN_APP_PORT}`).searchParams;
    const script = params.get("csp") === "hash" ? "'sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=' 'strict-dynamic'" : "'nonce-replay-e2e' 'strict-dynamic'";
    res.writeHead(200, {
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": `script-src ${script}; worker-src ${params.has("no-worker") ? "'none'" : "'self'"}; object-src 'none'`,
    }).end(`<!doctype html><html><head><style>${".replay-fixture { color: rgb(10, 20, 30); }\n".repeat(20)}</style></head><body>
      <p data-turmeric-unmask id="mutable">snapshot-visible</p>
      <div data-turmeric-mask data-turmeric-unmask>MASK_SECRET</div>
      <div data-turmeric-block>BLOCK_SECRET</div>
      ${params.has("boundaries") ? '<div id="shadow-visible" data-turmeric-unmask></div><div id="shadow-private" data-turmeric-mask data-turmeric-unmask></div><canvas id="region" width="20" height="10" style="width:40px;height:20px"></canvas><canvas id="null-mask" width="20" height="10"></canvas>' : ""}
      <input id="private-input" value="INPUT_SECRET"><textarea>TEXTAREA_SECRET</textarea>
      </body></html>`);
    return;
  }
  if (path !== "/" && path !== "/rotate") {
    res.writeHead(404).end("not found");
    return;
  }
  const body = await readFile(new URL("fixture/plain/index.html", import.meta.url));
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" }).end(body);
}

// Caddy's forward_auth forwards the browser's cookies here. Only the exact stub
// cookie passes, so a request that drops cookies is rejected at the gate.
function authStubHandler(req: IncomingMessage, res: ServerResponse) {
  const path = new URL(req.url ?? "/", `http://127.0.0.1:${AUTH_STUB_PORT}`).pathname;
  if (path !== "/__auth" || req.method !== "GET") {
    res.writeHead(404).end("not found");
    return;
  }
  if (!hasCookie(req.headers.cookie, AUTH_STUB_COOKIE)) {
    res.writeHead(401).end("unauthorized");
    return;
  }
  res.writeHead(200, {
    "X-Auth-Request-User": AUTH_STUB_USER,
    "X-Auth-Request-Email": AUTH_STUB_USER,
  }).end("ok");
}

function hasCookie(header: string | undefined, pair: string): boolean {
  return (header ?? "").split(";").some(part => part.trim() === pair);
}
