import { afterEach, expect, spyOn, test } from "bun:test";
import { initNetwork, BODY_CAP, type NetworkOptions } from "../src/network.ts";
import { createDiagnostics } from "../src/diagnostics.ts";
import { init } from "../src/index.ts";
import { createMemoryOutbox } from "../src/outbox.ts";
import * as redact from "../src/redact.ts";
import type { Batch, NetworkRecord } from "../src/wire.gen.ts";

const nativeFetch = globalThis.fetch;
const nativeObserver = globalThis.PerformanceObserver;
const nativeXHR = globalThis.XMLHttpRequest;
let observe: PerformanceObserverCallback;
let sentHeaders: Headers[];
let response: Response;
let pending: Promise<Response>;
let rows: NetworkRecord[];
let received = Promise.withResolvers<void>();
const xhrMethods = { open: nativeXHR.prototype.open, send: nativeXHR.prototype.send, setRequestHeader: nativeXHR.prototype.setRequestHeader };

// Each harness owns a new browser surface, like a fresh document. The global
// symbol itself is also exercised by the idempotence test.
afterEach(() => {
  initNetwork(null);
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.network"));
  globalThis.fetch = nativeFetch;
  globalThis.PerformanceObserver = nativeObserver;
  globalThis.XMLHttpRequest = nativeXHR;
  Object.assign(nativeXHR.prototype, xhrMethods);
  document.querySelector('meta[name="traceparent"]')?.remove();
  document.querySelector('base[data-network-test]')?.remove();
});

function harness(overrides: Partial<NetworkOptions> = {}) {
  initNetwork(null);
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.network"));
  Object.assign(nativeXHR.prototype, xhrMethods);
  received = Promise.withResolvers<void>();
  rows = [];
  sentHeaders = [];
  response = new Response("hello", { status: 201, headers: { "content-type": "text/plain" } });
  globalThis.fetch = ((_input: RequestInfo | URL, init?: RequestInit) => {
    sentHeaders.push(new Headers(init?.headers ?? (_input instanceof Request ? _input.headers : undefined)));
    pending = Promise.resolve(response);
    return pending;
  }) as typeof fetch;
  globalThis.PerformanceObserver = class {
    constructor(callback: PerformanceObserverCallback) { observe = callback; }
    observe() {}
    disconnect() {}
    takeRecords() { return []; }
  } as unknown as typeof PerformanceObserver;
  const gate = createDiagnostics({
    peekSessionId: () => "session", rateLimit: { perSecond: 100, burst: 100 }, clock: Date.now,
    pushNetwork: r => { rows.push(r); received.resolve(); }, pushError: () => {}, pushVital: () => {},
  });
  const options: NetworkOptions = {
    bodies: true, sampled: () => true, identity: () => ({ session_id: "session", distinct_id: "visitor" }),
    enqueue: gate.enqueueNetwork, ownUrls: ["/custom-renew"], clock: Date.now, ...overrides,
  };
  initNetwork(options);
  return options;
}

async function settled(count = 1) {
  while (rows.length < count) {
    await received.promise;
    received = Promise.withResolvers<void>();
  }
  expect(rows).toHaveLength(count);
}

test("fetch returns the native promise and untouched response/body while capture clones", async () => {
  harness();
  const result = fetch("/api/items");
  expect(result).toBe(pending);
  expect(await result).toBe(response);
  expect(await (await result).text()).toBe("hello");
  await settled();
  expect(rows[0]).toMatchObject({ status: 201, method: "GET", initiator: "fetch", response_body: { body: "hello", truncated: false, original_size: 5 } });
  expect(sentHeaders[0]!.get("traceparent")).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
  expect(sentHeaders[0]!.get("traceparent")).toBe(`00-${rows[0]!.trace_id}-${rows[0]!.span_id}-01`);
});

test("SDK ingest, renewal, recorder and assets never capture or trace", async () => {
  harness();
  for (const path of ["/_turmeric/e?t=credential", "/_turmeric/renew", "/_turmeric/s/recorder.js", "/_turmeric/assets/hash", "/custom-renew?sid=1"]) await fetch(path);
  expect(rows).toEqual([]);
  expect(sentHeaders.map(h => h.get("traceparent"))).toEqual([null, null, null, null, null]);
});

test("cross-origin bodies stay absent even when trace propagation is allowlisted", async () => {
  harness({ traceOrigins: ["https://api.example.test"] });
  await fetch("https://api.example.test/items", { method: "POST", body: "private", headers: { "content-type": "text/plain" } });
  await settled();
  expect(rows[0]!.request_body).toBeNull();
  expect(rows[0]!.response_body).toBeNull();
  expect(sentHeaders[0]!.get("traceparent")).toMatch(/^00-/);
  await fetch("https://api.example.test.evil/items");
  await settled(2);
  expect(sentHeaders[1]!.get("traceparent")).toBeNull();
});

test("relative fetch policy uses the effective document base", async () => {
  const base = document.createElement("base");
  base.dataset.networkTest = "";
  base.href = "https://external.example/";
  document.head.prepend(base);
  harness();
  await fetch("api", { method: "POST", body: "private", headers: { "content-type": "text/plain" } });
  await settled();
  expect(rows[0]!.url).toBe("https://external.example/api");
  expect(rows[0]!.request_body).toBeNull();
  expect(rows[0]!.response_body).toBeNull();
  expect(sentHeaders[0]!.get("traceparent")).toBeNull();
});

test("XHR retains the effective URL from open even when the document base changes", async () => {
  const base = document.createElement("base");
  base.dataset.networkTest = "";
  base.href = "https://external.example/";
  document.head.prepend(base);
  let actualURL = "";
  const headers = new Headers();
  class BrowserXHR extends EventTarget {
    status = 200;
    responseType = "";
    responseText = "private response";
    open(_method: string, url: string) { actualURL = new URL(url, document.baseURI).href; }
    setRequestHeader(name: string, value: string) { headers.append(name, value); }
    getAllResponseHeaders() { return "content-type: text/plain"; }
    getResponseHeader() { return "text/plain"; }
    send() { this.dispatchEvent(new Event("loadend")); }
  }
  // Model browser resolution explicitly: happy-dom does not honor <base> in XHR.
  globalThis.XMLHttpRequest = BrowserXHR as unknown as typeof XMLHttpRequest;
  harness();
  const xhr = new XMLHttpRequest();
  xhr.open("POST", "api");
  base.href = location.origin + "/";
  xhr.setRequestHeader("content-type", "text/plain");
  xhr.send("private request");
  await settled();
  expect(actualURL).toBe("https://external.example/api");
  expect(rows[0]!.url).toBe(actualURL);
  expect(rows[0]!.request_body).toBeNull();
  expect(rows[0]!.response_body).toBeNull();
  expect(headers.get("traceparent")).toBeNull();
});

test("unsampled requests pass through without trace headers or capture", async () => {
  harness({ sampled: () => false });
  expect(await fetch("/api/items")).toBe(response);
  expect(sentHeaders[0]!.get("traceparent")).toBeNull();
  expect(rows).toEqual([]);
});

test("existing app trace context is not overwritten; no-cors never gets a trace header", async () => {
  harness();
  const trace = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00";
  const headers = new Headers({ traceparent: trace });
  await fetch("/api/items", { headers });
  await fetch("/api/other", { mode: "no-cors" });
  await settled(2);
  expect(headers.get("traceparent")).toBe(trace);
  expect(sentHeaders[0]!.get("traceparent")).toBe(trace);
  expect(rows[0]!.trace_id).toBe("0123456789abcdef0123456789abcdef");
  expect(sentHeaders[1]!.get("traceparent")).toBeNull();
});

test("text bodies are UTF-8 capped with original byte size and privacy floor", async () => {
  harness();
  const body = "a".repeat(BODY_CAP + 100);
  response = new Response(body, { headers: { "content-type": "application/json" } });
  await fetch("/api/items", { method: "POST", body, headers: { "content-type": "text/plain", Authorization: "Bearer secret", "x-email": "ada@example.com" } });
  await settled();
  expect(rows[0]!.request_body).toEqual({ body: "a".repeat(BODY_CAP), truncated: true, original_size: BODY_CAP + 100 });
  expect(rows[0]!.response_body).toEqual({ body: "a".repeat(BODY_CAP), truncated: true, original_size: BODY_CAP + 100 });
  expect(new Headers(rows[0]!.request_headers).get("authorization")).toBe("[REDACTED:header]");
  expect(rows[0]!.request_headers["x-email"]).toBe("[REDACTED:email]");
  expect(sentHeaders[0]!.get("Authorization")).toBe("Bearer secret");
});

test("body feature off and binary content never capture bodies", async () => {
  harness({ bodies: false });
  await fetch("/api/items", { method: "POST", body: "secret" });
  await settled();
  expect(rows[0]!.request_body).toBeNull();
  expect(rows[0]!.response_body).toBeNull();
  harness();
  response = new Response(new Uint8Array([1, 2, 3]), { headers: { "content-type": "application/octet-stream" } });
  await fetch("/api/items", { method: "POST", body: new Blob(["secret"], { type: "image/png" }) });
  await settled();
  expect(rows[0]!.request_body).toBeNull();
  expect(rows[0]!.response_body).toBeNull();
});

test("Request bodies use clone without consuming the application request", async () => {
  harness();
  const request = new Request(`${location.origin}/api/items`, { method: "POST", body: "message", headers: { "content-type": "text/plain" } });
  await fetch(request);
  expect(await request.text()).toBe("message");
  await settled();
  expect(rows[0]!.request_body).toEqual({ body: "message", original_size: 7, truncated: false });
});

test("capture failure and native rejection preserve application error identity", async () => {
  const failure = new Error("app network failure");
  const failedCapture = Promise.withResolvers<void>();
  harness({ enqueue: () => { failedCapture.resolve(); throw new Error("capture failed"); } });
  await fetch("/api/items");
  await failedCapture.promise;
  initNetwork(null);
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.network"));
  globalThis.fetch = (() => Promise.reject(failure)) as unknown as typeof fetch;
  initNetwork({ bodies: true, sampled: () => true, identity: () => ({ session_id: "s", distinct_id: "d" }), enqueue: r => { rows.push(r); received.resolve(); }, ownUrls: [], clock: Date.now });
  try { await fetch("/api/items"); throw new Error("expected failure"); } catch (error) { expect(error).toBe(failure); }
  await settled();
  expect(rows[0]).toMatchObject({ status: null, error: "Network request failed" });
});

test("patches are shared across initializations, disabled policy pauses capture", async () => {
  const options = harness();
  const patchedFetch = fetch;
  const patchedSend = XMLHttpRequest.prototype.send;
  initNetwork(options);
  expect(fetch).toBe(patchedFetch);
  expect(XMLHttpRequest.prototype.send).toBe(patchedSend);
  initNetwork(null);
  await fetch("/api/items");
  expect(rows).toEqual([]);
  expect(sentHeaders[0]!.get("traceparent")).toBeNull();
});

function resource(name: string, initiatorType = "img", startTime = 1) {
  observe({ getEntries: () => [{ name, initiatorType, startTime, duration: 20, domainLookupStart: 2, domainLookupEnd: 4, connectStart: 4, connectEnd: 8, secureConnectionStart: 5, requestStart: 8, responseStart: 10, responseEnd: 21 }] } as unknown as PerformanceObserverEntryList, {} as PerformanceObserver);
}

test("resource timing captures assets without bodies and merges a matching fetch", async () => {
  harness();
  resource(`${location.origin}/image.png`);
  await settled();
  expect(rows[0]).toMatchObject({ initiator: "resource", timing: { dns: 2, connect: 4, tls: 3, request: 2, response: 11 }, request_headers: {}, response_headers: {} });
  const start = performance.now();
  await fetch("/api/items");
  resource(`${location.origin}/api/items`, "fetch", start);
  await settled(2);
  expect(rows[1]!.initiator).toBe("fetch");
  expect(rows[1]!.timing.dns).toBe(2);
  resource(`${location.origin}/_turmeric/recorder.js`);
  expect(rows).toHaveLength(2);
});

test("consent off installs no patches; redact callback drops before batch delivery", async () => {
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.network"));
  globalThis.fetch = nativeFetch;
  const send = XMLHttpRequest.prototype.send;
  const batches: Batch[] = [];
  const options = {
    token: "tmt1.payload.signature", ingestUrl: "", outbox: createMemoryOutbox(),
    autocapture: false, navigation: false, gzip: false, setInterval: () => 0,
    lifecycle: { on() {} },
    fetch: async (_url: string, init: RequestInit) => { batches.push(JSON.parse(String(init.body))); return new Response(null, { status: 200 }); },
  };
  await init({ ...options, features: { network: false } });
  expect(fetch).toBe(nativeFetch);
  expect(XMLHttpRequest.prototype.send).toBe(send);
  harness();
  let callbacks = 0;
  const callback = Promise.withResolvers<void>();
  const sdk = await init({ ...options, redact_network: record => { callbacks++; callback.resolve(); expect(new Headers(record.request_headers).get("authorization")).toBe("[REDACTED:header]"); return null; } });
  await fetch("/api/items", { headers: { Authorization: "private" } });
  await callback.promise;
  expect(callbacks).toBe(1);
  await sdk.flush();
  expect(batches).toEqual([]);
});

test("pageview reuses edge meta trace context and before_send remains Event-only", async () => {
  harness();
  const meta = document.createElement("meta");
  meta.name = "traceparent";
  meta.content = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
  document.head.append(meta);
  const batches: Batch[] = [];
  const callback = Promise.withResolvers<void>();
  const sdk = await init({
    token: "tmt1.payload.signature", ingestUrl: "", outbox: createMemoryOutbox(), autocapture: false,
    setInterval: () => 0, lifecycle: { on() {} }, gzip: false,
    before_send: event => { expect(typeof event.event).toBe("string"); return event; },
    before_send_network: r => { callback.resolve(); return { ...r, request_headers: { authorization: "reintroduced" } }; },
    fetch: async (_url, init) => { batches.push(JSON.parse(String(init.body))); return new Response(null, { status: 200 }); },
  });
  await fetch("/api/items");
  await callback.promise;
  await sdk.flush();
  expect(batches.flatMap(b => b.events).find(e => e.event === "$pageview")?.properties).toMatchObject({ $trace_id: "0123456789abcdef0123456789abcdef", $span_id: "0123456789abcdef" });
  expect(batches.flatMap(b => b.network ?? [])[0]?.request_headers.authorization).toBe("[REDACTED:header]");
});

test("auto-ignores OTLP telemetry endpoints (/v1/traces, /v1/metrics, /v1/logs)", async () => {
  harness();
  const captured: string[] = [];
  initNetwork({
    bodies: false,
    sampled: () => true,
    identity: () => ({ session_id: "s1", distinct_id: "d1" }),
    enqueue: (r) => { captured.push(new URL(r.url).pathname); },
    ownUrls: [],
    clock: Date.now,
  });
  await fetch("/api/otel/v1/traces", { method: "POST" });
  await fetch("/otlp/v1/metrics", { method: "POST" });
  await fetch("/v1/logs", { method: "POST" });
  await fetch("/api/orders");
  await new Promise((r) => setTimeout(r, 10));
  expect(captured).toEqual(["/api/orders"]);
});

test("idle pause drops 200 OK background polls after 5m idle, keeps errors, and drops all after 30m idle without extending session", async () => {
  harness();
  localStorage.clear();
  let now = Date.now();
  const batches: Batch[] = [];
  const sdk = await init({
    token: "tmt1.payload.signature",
    ingestUrl: "",
    outbox: createMemoryOutbox(),
    autocapture: false,
    setInterval: () => 0,
    lifecycle: { on() {} },
    gzip: false,
    clock: () => now,
    fetch: async (_url, init) => {
      batches.push(JSON.parse(String(init.body)));
      return new Response(null, { status: 200 });
    },
  });
  const tick = () => new Promise((r) => setTimeout(r, 5));

  const firstSession = sdk.getSessionId();

  // Active (< 5m idle): 200 OK poll IS captured
  now += 60 * 1000;
  response = new Response("ok", { status: 200 });
  await fetch("/api/active-poll");
  await tick();

  // Idle-paused (6m idle, < 30m): 200 OK poll is DROPPED, 503 error IS captured
  now += 6 * 60 * 1000;
  response = new Response("ok", { status: 200 });
  await fetch("/api/idle-poll");
  await tick();
  response = new Response("err", { status: 503 });
  await fetch("/api/idle-fail");
  await tick();

  // Session idle-expired (>30m since last user activity): ALL background fetches dropped, session NOT extended
  now += 26 * 60 * 1000;
  response = new Response("ok", { status: 200 });
  await fetch("/api/zombie-poll");
  await tick();
  response = new Response("err", { status: 503 });
  await fetch("/api/zombie-fail");
  await tick();

  await sdk.flush();

  const netPaths = batches.flatMap((b) => b.network ?? []).map((n) => new URL(n.url).pathname);
  expect(netPaths).toEqual(["/api/active-poll", "/api/idle-fail"]);

  // Next real user activity cleanly rolls to a NEW session id
  sdk.capture("user_returned");
  expect(sdk.getSessionId()).not.toBe(firstSession);
});

test("SSE records headers and timing without waiting for stream completion", async () => {
  harness();
  response = new Response(new ReadableStream(), { headers: { "content-type": "text/event-stream" } });
  const stream = await fetch("/stream");
  await settled();
  expect(stream.bodyUsed).toBe(false);
  expect(rows[0]?.timing.request).toBeDefined();
  expect(rows[0]?.status).toBe(200);
  await stream.body?.cancel();
});

test("each CapturedBody is redacted once across readBody, finish, and diagnostics", async () => {
  const spy = spyOn(redact, "redactText");
  try {
    harness();
    response = new Response("contact ada@example.com", { headers: { "content-type": "text/plain" } });
    await fetch("/api/once", { method: "POST", body: "token=abc123", headers: { "content-type": "text/plain" } });
    await settled();
    expect(rows[0]!.request_body?.body).toBe("token=[REDACTED:oauth]");
    expect(rows[0]!.response_body?.body).toBe("contact [REDACTED:email]");
    expect(spy).toHaveBeenCalledTimes(2);
  } finally {
    spy.mockRestore();
  }
});

test("before_send_network still re-redacts replaced or mutated CapturedBody", () => {
  const captured: NetworkRecord[] = [];
  const gate = createDiagnostics({
    peekSessionId: () => "session",
    rateLimit: { perSecond: 100, burst: 100 },
    clock: Date.now,
    beforeSendNetwork: (r) => {
      if (r.request_body) r.request_body.body = "mutated@example.com";
      return {
        ...r,
        response_body: { body: "replaced@example.com", truncated: false, original_size: 20 },
      };
    },
    pushNetwork: (r) => captured.push(r),
    pushError: () => {},
    pushVital: () => {},
  });
  gate.enqueueNetwork({
    session_id: "session", distinct_id: "visitor", uuid: "00000000-0000-7000-8000-000000000001",
    ts: "2026-10-20T12:00:00.000Z", url: "https://example.test/api", method: "POST", initiator: "fetch",
    start: 0, duration: 1, status: 200, request_headers: {}, response_headers: {}, timing: {},
    request_body: redact.markRedactedBody({ body: "clean", truncated: false, original_size: 5 }),
    response_body: redact.markRedactedBody({ body: "clean", truncated: false, original_size: 5 }),
  });
  expect(captured[0]!.request_body?.body).toBe("[REDACTED:email]");
  expect(captured[0]!.response_body?.body).toBe("[REDACTED:email]");
});

test("Content-Length cancels response body capture at BODY_CAP while keeping metadata and app response intact", async () => {
  harness();
  const chunkSize = 64 * 1024;
  const totalChunks = 12;
  const totalSize = chunkSize * totalChunks;
  let pulled = 0;
  let cancelled = false;
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (pulled >= totalChunks) {
        controller.close();
        return;
      }
      pulled++;
      controller.enqueue(new Uint8Array(chunkSize).fill(97));
    },
    cancel() {
      cancelled = true;
    },
  }, { highWaterMark: 0 });
  response = new Response(stream, {
    status: 200,
    headers: { "content-type": "text/plain", "content-length": String(totalSize) },
  });
  const res = await fetch("/api/large");
  await settled();
  // 3 chunks (192 KiB) cross BODY_CAP (150 KiB); tee/Response may prefetch 1 chunk.
  expect(pulled).toBeLessThanOrEqual(4);
  expect(pulled).toBeLessThan(totalChunks);
  expect(cancelled).toBe(false);
  expect(rows[0]!.status).toBe(200);
  expect(rows[0]!.trace_id).toMatch(/^[0-9a-f]{32}$/);
  expect(rows[0]!.response_headers["content-length"]).toBe(String(totalSize));
  expect(rows[0]!.response_body).toEqual({
    body: "a".repeat(BODY_CAP),
    truncated: true,
    original_size: totalSize,
  });
  expect((await res.arrayBuffer()).byteLength).toBe(totalSize);
});

test("compressed Content-Encoding does not trust wire Content-Length for original_size", async () => {
  harness();
  const body = "b".repeat(BODY_CAP + 50);
  response = new Response(body, {
    headers: { "content-type": "text/plain", "content-encoding": "gzip", "content-length": "100" },
  });
  await fetch("/api/gzipped");
  await settled();
  expect(rows[0]!.response_body).toEqual({
    body: "b".repeat(BODY_CAP),
    truncated: true,
    original_size: BODY_CAP + 50,
  });
});
