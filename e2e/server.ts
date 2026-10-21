import { createServer } from "node:http";
import { readFile } from "node:fs/promises";

export async function startFixtureServer() {
  const server = createServer(async (req, res) => {
    const path = new URL(req.url ?? "/", "http://127.0.0.1:4173").pathname;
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
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(4173, "127.0.0.1", resolve);
  });
  return async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  };
}
