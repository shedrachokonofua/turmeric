import { expect, test } from "bun:test";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const root = new URL("..", import.meta.url).pathname;
const dist = join(root, "dist");
const manifest = JSON.parse(readFileSync(join(dist, "manifest.json"), "utf8")) as {
  entry: string;
  assets: { vitals: string; frustration: string };
  outputs: string[];
};

test("injected assets load under a nested page and a cross-origin base", async () => {
  const app = await listen(18080, async (request, response) => {
    const path = new URL(request.url ?? "/", "http://127.0.0.1").pathname;
    if (path === "/nested/app") {
      response.writeHead(200, { "content-type": "text/html" }).end(`<!doctype html><base href="https://cdn.example.test/app/"><script ${nonceAttr()} src="/_turmeric/s/${idOf(manifest.entry)}.js" data-turmeric="v1"></script>`);
      return;
    }
    const asset = assetFor(path);
    if (asset === undefined || request.method !== "GET" && request.method !== "HEAD") {
      response.writeHead(404).end();
      return;
    }
    response.writeHead(request.method === "HEAD" ? 200 : 200, {
      "content-type": "text/javascript; charset=utf-8",
      "cache-control": "public, max-age=31536000, immutable",
    });
    response.end(request.method === "HEAD" ? undefined : readFileSync(join(dist, asset)));
  });
  const browser = chromium();
  try {
    const disabled = await run(browser, "disabled");
    expect(disabled.assets).toEqual([]);
    expect(disabled.events).toContain("core");
    const blocked = await run(browser, "blocked");
    expect(blocked.assets.every(url => !url.includes(manifest.assets.vitals))).toBe(true);
    expect(blocked.events).toContain("core");
    const enabled = await run(browser, "enabled");
    expect(enabled.assets.some(url => url.endsWith(manifest.assets.vitals))).toBe(true);
    expect(enabled.assets.some(url => url.endsWith(manifest.assets.frustration))).toBe(true);
    expect(enabled.assets.every(url => url.startsWith("http://127.0.0.1:18080/_turmeric/s/"))).toBe(true);
    expect(enabled.events).toContain("core");
    expect(enabled.vital).toBe(true);
    expect(enabled.nonce).toBe("asset-nonce");
  } finally {
    browser.kill();
    await close(app);
  }
});

function nonceAttr(): string {
  return 'nonce="asset-nonce"';
}

async function run(browser: ChildProcess, mode: string): Promise<{ assets: string[]; events: string[]; vital: boolean; nonce: string }> {
  const userData = join("/tmp", `turmeric-assets-${mode}`);
  rmSync(userData, { recursive: true, force: true });
  mkdirSync(userData);
  writeFileSync(join(userData, "page.html"), page(mode));
  const child = spawn(browserCommand(), ["--headless", "--disable-gpu", `--user-data-dir=${userData}`, "--virtual-time-budget=3000", `http://127.0.0.1:18080/nested/app?mode=${mode}`], { stdio: "ignore" });
  await delay(2500);
  child.kill();
  return JSON.parse(readFileSync(join(userData, "result.json"), "utf8")) as { assets: string[]; events: string[]; vital: boolean; nonce: string };
}

function page(mode: string): string {
  return `<!doctype html><meta http-equiv="Content-Security-Policy" content="script-src 'nonce-asset-nonce'"><script nonce="asset-nonce">window.__mode=${JSON.stringify(mode)};</script>`;
}

function assetFor(path: string): string | undefined {
  return manifest.outputs.find(name => path === `/_turmeric/s/${idOf(name)}.js`);
}

function idOf(name: string): string {
  return createHash("sha256").update(readFileSync(join(dist, name))).digest("hex").slice(0, 16);
}

function browserCommand(): string {
  return process.env.CHROME_BIN ?? "chromium";
}

function chromium(): ChildProcess {
  return spawn(browserCommand(), ["--version"], { stdio: "ignore" });
}

function listen(port: number, handler: (request: import("node:http").IncomingMessage, response: import("node:http").ServerResponse) => void): Promise<Server> {
  const server = createServer(handler);
  return new Promise(resolve => server.listen(port, "127.0.0.1", () => resolve(server)));
}

function close(server: Server): Promise<void> {
  return new Promise(resolve => server.close(() => resolve()));
}
