import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { chromium } from "playwright";

const dist = new URL("../dist/", import.meta.url);
const manifest = JSON.parse(readFileSync(new URL("manifest.json", dist), "utf8"));
const files = new Map(manifest.outputs.filter(name => name.endsWith(".js")).map(name => {
  const bytes = readFileSync(new URL(name, dist));
  return [`${createHash("sha256").update(bytes).digest("hex").slice(0, 16)}.js`, bytes];
}));
const entry = `${createHash("sha256").update(readFileSync(new URL(manifest.entry, dist))).digest("hex").slice(0, 16)}.js`;
const vitals = `${createHash("sha256").update(readFileSync(new URL(manifest.assets.vitals, dist))).digest("hex").slice(0, 16)}.js`;
const port = Number(process.argv[2] ?? 18081);
const received = [];
const requested = [];

const server = createServer((request, response) => {
  const url = new URL(request.url ?? "/", `http://127.0.0.1:${port}`);
  requested.push(`${request.method} ${url.pathname}${url.search}`);
  if (url.pathname === "/nested/app") {
    const mode = url.searchParams.get("mode");
    const csp = mode === "nonce" ? "script-src 'nonce-asset-nonce'" : "script-src 'self'";
    response.writeHead(200, { "content-type": "text/html", "content-security-policy": csp });
    const config = JSON.stringify({ token: "header.eyJwcm9qZWN0IjoiZTJlIn0.sig", ingestUrl: `http://127.0.0.1:${port}`, flush_interval_ms: 1000, vitals: mode !== "disabled", frustration: mode !== "disabled", autocapture: true, cookieless: mode === "disabled" });
    response.end(`<!doctype html><html><head><base href="https://cdn.example.test/assets/"></head><body><button id="buy">Buy</button><script id="turmeric-config" type="application/json" nonce="asset-nonce">${config}</script><script async nonce="asset-nonce" src="/_turmeric/s/${entry}" data-turmeric="v1"></script></body></html>`);
    return;
  }
  if (url.pathname === "/_turmeric/e") {
    const chunks = [];
    request.on("data", chunk => chunks.push(chunk));
    request.on("end", () => {
      const raw = Buffer.concat(chunks);
      const body = request.headers["content-encoding"] === "gzip" ? Bun.gunzipSync(raw) : raw;
      received.push(JSON.parse(Buffer.from(body).toString()));
      response.writeHead(204).end();
    });
    return;
  }
  const name = url.pathname.slice("/_turmeric/s/".length);
  const bytes = files.get(name);
  if (!url.pathname.startsWith("/_turmeric/s/") || bytes === undefined || (request.method !== "GET" && request.method !== "HEAD")) {
    response.writeHead(404).end("missing");
    return;
  }
  response.writeHead(200, { "content-type": "text/javascript; charset=utf-8", "cache-control": "public, max-age=31536000, immutable", "x-content-type-options": "nosniff", "access-control-allow-origin": "*" });
  response.end(request.method === "HEAD" ? undefined : bytes);
});

await new Promise(resolve => server.listen(port, "127.0.0.1", resolve));
const browser = await chromium.launch();
const page = await browser.newPage();
page.on("request", request => requested.push(`browser ${request.method()} ${request.url()}`));
await page.goto(`http://127.0.0.1:${port}/nested/app?mode=${process.argv[3] ?? "enabled"}`);
await page.waitForFunction(() => document.documentElement.dataset.turmericReady === "1", undefined, { timeout: 5000 });
if ((process.argv[3] ?? "enabled") !== "disabled") await page.waitForTimeout(1000);
await page.locator("#buy").click();
await page.waitForTimeout(1500);
const result = { requested, received, nonce: await page.locator('script[data-turmeric="v1"]').getAttribute("nonce"), vitals };
console.log(JSON.stringify(result));
await browser.close();
server.close();
