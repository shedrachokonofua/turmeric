import { afterEach, expect, test } from "bun:test";
import { initNetwork } from "../src/network.ts";
import type { NetworkRecord } from "../src/wire.gen.ts";
import { createServer } from "node:http";

const methods = { open: XMLHttpRequest.prototype.open, send: XMLHttpRequest.prototype.send, setRequestHeader: XMLHttpRequest.prototype.setRequestHeader };
afterEach(() => {
  initNetwork(null);
  Object.assign(XMLHttpRequest.prototype, methods);
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.network"));
});

test("happy-dom XHR calls through and captures redacted text without changing response", async () => {
  const complete = Promise.withResolvers<NetworkRecord>();
  initNetwork({
    bodies: true, sampled: () => true, identity: () => ({ session_id: "session", distinct_id: "visitor" }),
    ownUrls: [], clock: Date.now, enqueue: complete.resolve,
  });
  const server = createServer((request, response) => {
    response.setHeader("content-type", "text/plain");
    response.setHeader("access-control-allow-origin", "*");
    if (request.method === "OPTIONS") {
      response.setHeader("access-control-allow-methods", "POST");
      response.setHeader("access-control-allow-headers", "authorization,content-type");
      response.end();
    } else request.pipe(response);
  });
  const listening = Promise.withResolvers<void>();
  server.listen(0, "127.0.0.1", listening.resolve);
  await listening.promise;
  const address = server.address() as { port: number };
  try {
    const xhr = new XMLHttpRequest();
    const loaded = Promise.withResolvers<void>();
    xhr.addEventListener("loadend", () => loaded.resolve(), { once: true });
    xhr.open("POST", `http://127.0.0.1:${address.port}/echo`);
    xhr.setRequestHeader("content-type", "text/plain");
    xhr.setRequestHeader("Authorization", "Bearer secret");
    xhr.send("contact ada@example.com");
    await loaded.promise;
    expect(xhr.status).toBe(200);
    expect(xhr.responseText).toBe("contact ada@example.com");
    const record = await complete.promise;
    expect(record.initiator).toBe("xhr");
    expect(new Headers(record.request_headers).get("authorization")).toBe("[REDACTED:header]");
    // The ephemeral server is cross-origin: neither body may leave the SDK.
    expect(record.request_body).toBeNull();
    expect(record.response_body).toBeNull();
  } finally { server.closeAllConnections(); server.close(); }
});
