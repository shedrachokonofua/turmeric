import { afterEach, expect, test } from "bun:test";
import { initNetwork } from "../src/network.ts";
import type { NetworkRecord } from "../src/wire.gen.ts";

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
  // happy-dom supports data URLs without external services. Network capture
  // excludes non-HTTP URLs, so exercise its native XHR against a local server.
  const server = Bun.serve({ port: 0, fetch: async request => new Response(await request.text(), { headers: { "content-type": "text/plain" } }) });
  try {
    const xhr = new XMLHttpRequest();
    const loaded = Promise.withResolvers<void>();
    xhr.addEventListener("loadend", () => loaded.resolve(), { once: true });
    xhr.open("POST", `${server.url}echo`);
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
  } finally { await server.stop(true); }
});
