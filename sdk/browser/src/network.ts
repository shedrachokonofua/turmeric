import {interaction} from "./interaction.ts";
import { uuidv7 } from "./identity.ts";
import { createTrace, parseTraceparent, traceparent } from "./trace.ts";
import { markRedactedBody, redactNetworkRecord, redactText } from "./redact.ts";
import type { CapturedBody, NetworkRecord } from "./wire.gen.ts";

export const BODY_CAP = 150 * 1024;
const PATCH_KEY = Symbol.for("turmeric.network");
const TEXT_TYPE = /^(text\/|application\/(?:json|[^;]+\+json|xml|[^;]+\+xml|javascript|x-www-form-urlencoded)(?:;|$))/i;

export type NetworkFact = { kind: "start"; at: number; uuid: string }
  | { kind: "end"; at: number; uuid: string; failed: boolean; trace_id?: string };
const FACTS_KEY = Symbol.for("turmeric.network.facts");
export function onNetwork(listener: (fact: NetworkFact) => void): () => void {
  let listeners = Reflect.get(globalThis, FACTS_KEY) as Set<(fact: NetworkFact) => void> | undefined;
  if (!listeners) Reflect.set(globalThis, FACTS_KEY, listeners = new Set());
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}
function notifyNetwork(fact: NetworkFact): void {
  const listeners = Reflect.get(globalThis, FACTS_KEY) as Set<(fact: NetworkFact) => void> | undefined;
  for (const listener of listeners ?? []) {
    try { listener(fact); } catch { /* Consumers cannot break requests. */ }
  }
}

export interface NetworkOptions {
  lifecycle?:(channel:string,state:string)=>void; bodies: boolean;
  sampled: () => boolean;
  identity: () => { session_id: string; distinct_id: string };
  enqueue: (record: NetworkRecord) => void;
  ownUrls: string[];
  traceOrigins?: string[];
  clock: () => number;
}

interface PatchState { options: NetworkOptions | null }

// One patch across separately bundled ESM and IIFE copies. Re-init replaces policy,
// never layers wrappers; disabled policy also discards in-flight captures.
export function initNetwork(options: NetworkOptions | null): void {
  const existing = Reflect.get(globalThis, PATCH_KEY) as PatchState | undefined;
  if (existing) { existing.options = options; return; }
  if (!options) return;
  const state: PatchState = { options };
  Reflect.set(globalThis, PATCH_KEY, state);
  for(const channel of ["WebSocket","EventSource"] as const){
    const original=globalThis[channel];
    if(!original)continue;
    Reflect.set(globalThis,channel,new Proxy(original as typeof WebSocket,{construct(t,args,newTarget){
      const socket=Reflect.construct(t,args,newTarget);
      for(const name of ["open","error","close"])socket.addEventListener(name,(e:CloseEvent)=>{
        if(name!=="close"||!e.wasClean)state.options?.lifecycle?.(channel,name);
      });
      return socket;
    }}));
  }
  const recent: NetworkRecord[] = [];
  const merged = new WeakSet<NetworkRecord>();

  function begin(raw: string, method: string, initiator: NetworkRecord["initiator"]): NetworkRecord | null {
    const opts = state.options;
    if (!opts || !opts.sampled()) return null;
    const url = new URL(raw, document.baseURI);
    if (!/^https?:$/.test(url.protocol) || ownTraffic(url, opts)) return null;
    const record: NetworkRecord = {
      ...opts.identity(), ...interaction(), uuid: uuidv7(), ts: new Date(opts.clock()).toISOString(),
      url: url.href, method, initiator, start: performance.now(), duration: 0,
      status: null, request_headers: {}, response_headers: {}, timing: {},
    };
    recent.push(record);
    if (recent.length > 100) recent.shift();
    if (initiator !== "resource") notifyNetwork({ kind: "start", at: record.start, uuid: record.uuid });
    return record;
  }

  function finish(record: NetworkRecord, opts: NetworkOptions): void {
    if (state.options !== opts) return;
    try {
      Object.assign(record, redactNetworkRecord(record));
      opts.enqueue(record);
    } catch { /* Capture cannot break the app. */ }
  }

  function propagate(record: NetworkRecord, headers: Headers, mode?: RequestMode): boolean {
    const opts = state.options!;
    const origin = new URL(record.url).origin;
    if (mode === "no-cors" || (origin !== location.origin && !opts.traceOrigins?.includes(origin))) return false;
    const existing = headers.get("traceparent");
    const trace = existing === null ? createTrace() : parseTraceparent(existing);
    if (trace) Object.assign(record, trace);
    if (existing !== null) return false;
    headers.set("traceparent", traceparent(trace!));
    return true;
  }

  if (typeof globalThis.fetch === "function") {
    const original = globalThis.fetch;
    const patched = function(this: typeof globalThis, input: RequestInfo | URL, init?: RequestInit) {
      let record: NetworkRecord | null = null;
      let requestBody: Promise<CapturedBody | null> = Promise.resolve(null);
      let args: [RequestInfo | URL, RequestInit?] = [input, init];
      const opts = state.options;
      try {
        const request = input instanceof Request ? input : null;
        record = begin(request ? request.url : String(input), init?.method ?? request?.method ?? "GET", "fetch");
        if (record) {
          const headers = new Headers(init?.headers ?? request?.headers);
          if (propagate(record, headers, init?.mode ?? request?.mode)) args = [input, { ...init, headers }];
          record.request_headers = Object.fromEntries(headers);
          if (opts!.bodies && new URL(record.url).origin === location.origin) {
            if (init?.body != null) requestBody = Promise.resolve().then(() => captureBody(init.body, headers.get("content-type")));
            else if (request?.body && TEXT_TYPE.test(headers.get("content-type") ?? "")) {
              const clone = request.clone();
              requestBody = Promise.resolve().then(() => readBody(clone.body, parseContentLength(headers)));
            }
          }
        }
      } catch { record = null; }
      // Return the original promise and Response, not a chained promise or clone.
      const result = Reflect.apply(original, this, args) as Promise<Response>;
      if (record && opts) {
        const captured = record;
        void result.then(response => {
          try {
            captured.duration = performance.now() - captured.start;
            captured.status = response.status;
            if (/^text\/event-stream/i.test(response.headers.get("content-type") ?? "")) {
              captured.timing.request = captured.duration;
              if (response.status >= 400) captured.error = "Stream open failed";
            }
            if (state.options === opts) notifyNetwork({ kind: "end", at: performance.now(), uuid: captured.uuid,
              failed: response.status >= 400, trace_id: captured.trace_id ?? undefined });
            captured.response_headers = Object.fromEntries(response.headers);
            const body = opts.bodies && new URL(captured.url).origin === location.origin
              && (!response.url || new URL(response.url).origin === location.origin)
              && !/^text\/event-stream/i.test(response.headers.get("content-type")??"")
              && TEXT_TYPE.test(response.headers.get("content-type") ?? "")
              ? readBody(response.clone().body, parseContentLength(response.headers)) : Promise.resolve(null);
            void Promise.all([requestBody, body]).then(([req, res]) => {
              captured.request_body = req;
              captured.response_body = res;
              finish(captured, opts);
            }).catch(() => finish(captured, opts));
          } catch { finish(captured, opts); }
        }, () => {
          captured.duration = performance.now() - captured.start;
          captured.error = "Network request failed";
          if (state.options === opts) notifyNetwork({ kind: "end", at: performance.now(), uuid: captured.uuid,
            failed: true, trace_id: captured.trace_id ?? undefined });
          finish(captured, opts);
        }).catch(() => {});
      }
      return result;
    } as typeof fetch;
    if (typeof original.preconnect === "function") patched.preconnect = original.preconnect.bind(original);
    globalThis.fetch = patched;
  }

  if (typeof XMLHttpRequest !== "undefined") {
    const proto = XMLHttpRequest.prototype;
    const open = proto.open;
    const send = proto.send;
    const setHeader = proto.setRequestHeader;
    const requests = new WeakMap<XMLHttpRequest, { url: string; method: string; headers: Headers }>();
    proto.open = function(this: XMLHttpRequest, method: string, url: string | URL, async?: boolean, username?: string | null, password?: string | null) {
      const result = open.call(this, method, url, async ?? true, username, password);
      try { requests.set(this, { method, url: new URL(String(url), document.baseURI).href, headers: new Headers() }); } catch { /* Ignore. */ }
      return result;
    };
    proto.setRequestHeader = function(this: XMLHttpRequest, name: string, value: string) {
      const result = setHeader.call(this, name, value);
      try { requests.get(this)?.headers.append(name, value); } catch { /* Ignore. */ }
      return result;
    };
    proto.send = function(this: XMLHttpRequest, body?: Document | XMLHttpRequestBodyInit | null) {
      try {
        const request = requests.get(this);
        const opts = state.options;
        const record = request && begin(request.url, request.method, "xhr");
        if (record && opts && request) {
          if (propagate(record, request.headers)) setHeader.call(this, "traceparent", request.headers.get("traceparent")!);
          record.request_headers = Object.fromEntries(request.headers);
          const bodies = opts.bodies && new URL(record.url).origin === location.origin;
          const req = bodies ? captureBody(body, request.headers.get("content-type")) : Promise.resolve(null);
          this.addEventListener("loadend", () => {
            try {
              record.duration = performance.now() - record.start;
              record.status = this.status || null;
              if (!this.status) record.error = "Network request failed";
              if (state.options === opts) notifyNetwork({ kind: "end", at: performance.now(), uuid: record.uuid,
                failed: !this.status || this.status >= 400, trace_id: record.trace_id ?? undefined });
              record.response_headers = parseHeaders(this.getAllResponseHeaders());
              const type = this.getResponseHeader("content-type");
              let res: Promise<CapturedBody | null> = Promise.resolve(null);
              if (bodies && (!this.responseURL || new URL(this.responseURL).origin === location.origin) && TEXT_TYPE.test(type ?? "")) {
                if (this.responseType === "" || this.responseType === "text") res = captureBody(this.responseText, type);
                else if (this.responseType === "json") res = captureBody(JSON.stringify(this.response), type);
                else if (this.responseType === "blob") res = captureBody(this.response, type);
              }
              void Promise.all([req, res]).then(([request_body, response_body]) => {
                Object.assign(record, { request_body, response_body });
                finish(record, opts);
              }).catch(() => finish(record, opts));
            } catch { finish(record, opts); }
          }, { once: true });
        }
      } catch { /* Always call the native method. */ }
      return send.call(this, body);
    };
  }

  try {
    const observer = new PerformanceObserver(list => {
      for (const entry of list.getEntries()) {
        try {
          const resource = entry as PerformanceResourceTiming;
          const opts = state.options;
          if (!opts || ownTraffic(new URL(resource.name, location.href), opts)) continue;
          const initiator = resource.initiatorType === "xmlhttprequest" ? "xhr" : resource.initiatorType;
          const matched = recent.find(r => !merged.has(r) && r.url === resource.name && r.initiator === initiator && Math.abs(r.start - resource.startTime) < 100);
          if (matched) merged.add(matched);
          const record = matched ?? begin(resource.name, "GET", "resource");
          if (!record) continue;
          record.start = resource.startTime;
          record.duration = resource.duration;
          Object.assign(record.timing, {
            dns: phase(resource.domainLookupStart, resource.domainLookupEnd),
            connect: phase(resource.connectStart, resource.connectEnd),
            tls: phase(resource.secureConnectionStart, resource.connectEnd),
            request: phase(resource.requestStart, resource.responseStart),
            response: phase(resource.responseStart, resource.responseEnd),
          });
          if (!matched && opts) {
            // Resource timing supplies original lifecycle times, never observer delivery time.
            notifyNetwork({ kind: "start", at: resource.startTime, uuid: record.uuid });
            notifyNetwork({ kind: "end", at: resource.responseEnd, uuid: record.uuid, failed: false });
            finish(record, opts);
          }
        } catch { /* Resource entries are optional. */ }
      }
    });
    observer.observe({ type: "resource", buffered: true });
  } catch { /* Older browsers have no resource observer. */ }
}

function ownTraffic(url: URL, opts: NetworkOptions): boolean {
  // The SDK namespace includes ingest, renewal, recorder chunks and asset URLs.
  // Also skip standard OTLP telemetry endpoints so observability traffic never
  // recursively floods session network logs.
  if (/\/(_turmeric\/|v1\/(traces|metrics|logs)$)/.test(url.pathname)) return true;
  return opts.ownUrls.some(raw => {
    const own = new URL(raw, document.baseURI);
    return own.origin === url.origin && own.pathname === url.pathname;
  });
}

function phase(start: number, end: number): number | null {
  return start > 0 && end >= start ? end - start : null;
}

function parseHeaders(raw: string): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/)) {
    const colon = line.indexOf(":");
    if (colon > 0) headers[line.slice(0, colon).trim().toLowerCase()] = line.slice(colon + 1).trim();
  }
  return headers;
}

async function captureBody(body: unknown, contentType: string | null): Promise<CapturedBody | null> {
  try {
    const type = contentType ?? (body instanceof URLSearchParams ? "application/x-www-form-urlencoded" : typeof body === "string" ? "text/plain" : body instanceof Blob ? body.type : "");
    if (!TEXT_TYPE.test(type)) return null;
    if (typeof body === "string" || body instanceof URLSearchParams) return readBody(new Blob([String(body)]).stream());
    if (body instanceof Blob) return readBody(body.stream());
  } catch { /* Streams and binary/form-data are intentionally not inspected. */ }
  return null;
}

function parseContentLength(headers: Headers): number | null {
  const encoding = headers.get("content-encoding")?.trim().toLowerCase();
  if (encoding && encoding !== "identity") return null;
  const raw = headers.get("content-length")?.trim();
  if (!raw || !/^\d+$/.test(raw)) return null;
  const value = Number(raw);
  return Number.isSafeInteger(value) ? value : null;
}

async function readBody(
  stream: ReadableStream<Uint8Array> | null,
  contentLength: number | null = null,
): Promise<CapturedBody | null> {
  if (!stream) return null;
  try {
    const reader = stream.getReader();
    const prefix = new Uint8Array(BODY_CAP);
    let size = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (size < BODY_CAP) prefix.set(value.subarray(0, BODY_CAP - size), size);
      size += value.byteLength;
      if (contentLength !== null && contentLength >= BODY_CAP && size >= BODY_CAP) {
        void reader.cancel().catch(() => {});
        break;
      }
    }
    const originalSize = contentLength !== null ? Math.max(size, contentLength) : size;
    const truncated = originalSize > BODY_CAP;
    let text = new TextDecoder().decode(prefix.subarray(0, Math.min(size, BODY_CAP)));
    // Close an interrupted JSON string so the shared credential-field rule can
    // redact it, even if its closing quote fell beyond the retained prefix.
    if (truncated) text = text.replace(/\\+$/, "") + '"';
    text = redactText(text);
    if (truncated) text = text.slice(0, -1);
    return markRedactedBody({ body: text, truncated, original_size: originalSize });
  } catch { return null; }
}
