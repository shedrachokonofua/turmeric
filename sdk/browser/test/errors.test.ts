import { afterEach, expect, test } from "bun:test";
import { flushErrorCapture, initErrorCapture, onError, parseStack, stringifyArg, capArgs, MAX_ARGS, MAX_ARG_LENGTH, type ConsoleLike } from "../src/errors.ts";
import { init } from "../src/index.ts";
import { createMemoryOutbox } from "../src/outbox.ts";
import type { ErrorRecord } from "../src/wire.gen.ts";

const stops: (() => void)[] = [];
afterEach(() => { initErrorCapture(null); for (const stop of stops.splice(0)) stop(); });
function setup(consoleEnabled = true, errors = true) {
  const rows: ErrorRecord[] = [];
  const calls: unknown[][] = [];
  const target = new EventTarget();
  const consoleTarget = Object.fromEntries(["log", "info", "warn", "error", "debug"].map(level => [level, (...args: unknown[]) => { calls.push(args); return level; }])) as ConsoleLike;
  const original = consoleTarget.log;
  let now = 1700000000000;
  let id = 0;
  const options = { console: consoleEnabled, errors, consoleTarget, target, identity: () => ({ session_id: "session", distinct_id: "person" }), release: "release", enqueue: (row: ErrorRecord) => rows.push(structuredClone(row)), clock: () => now, uuid: () => String(++id), pageUrl: () => "https://app.test/" };
  initErrorCapture(options);
  return { rows, calls, target, consoleTarget, original, options, advance: () => { now += 1001; } };
}
function error(target: EventTarget, value: unknown) {
  target.dispatchEvent(Object.assign(new Event("error"), { error: value }));
}
test("stack parser covers V8, Firefox and Safari", () => {
  for (const stack of ["Error: bad\n at render (https://app.test/a.js:12:3)", "render@https://app.test/a.js:12:3", "global code@https://app.test/a.js:12:3"]) {
    expect(parseStack(stack)).toEqual([{ url: "https://app.test/a.js", function: stack.startsWith("global") ? "global code" : "render", line: 12, column: 3 }]);
  }
});
test("console preserves arguments and return without stacking wrappers", () => {
  const s = setup();
  const patched = s.consoleTarget.log;
  initErrorCapture(s.options);
  expect(s.consoleTarget.log).toBe(patched);
  const arg = { value: 2 };
  expect(s.consoleTarget.log(arg, "hello")).toBe("log");
  expect(s.calls[0]![0]).toBe(arg);
  flushErrorCapture();
  expect(s.rows[0]).toMatchObject({ level: "log", kind: "console", url: "https://app.test/", release: "release" });
});
test("serialization is bounded and handles cycles, Errors and DOM", () => {
  const cycle: Record<string, unknown> = {}; cycle.self = cycle;
  expect(stringifyArg(cycle)).toContain("[Circular]");
  expect(stringifyArg(new TypeError("bad"))).toContain("TypeError: bad");
  expect(stringifyArg(document.createElement("div"))).toBe("<div>");
  expect(stringifyArg("x".repeat(2000)).length).toBe(MAX_ARG_LENGTH);
  expect(capArgs(Array(20).fill("x")).length).toBe(MAX_ARGS);
  expect(stringifyArg({ a: { b: { c: { d: { secret: "hidden" } } } } })).not.toContain("hidden");
});
test("burst counts survive a copying enqueue gate and flush boundary", () => {
  const s = setup();
  s.consoleTarget.error("same"); s.consoleTarget.error("same");
  flushErrorCapture();
  expect(s.rows.map(r => r.count ?? 1)).toEqual([2]);
  s.consoleTarget.error("same"); flushErrorCapture();
  expect(s.rows.map(r => r.count ?? 1)).toEqual([2, 1]);
});
test("identical records outside the dedupe window stay separate", () => {
  const s = setup();
  s.consoleTarget.error("same");
  s.advance();
  s.consoleTarget.error("same");
  flushErrorCapture();
  expect(s.rows.map(r => r.count ?? 1)).toEqual([1, 1]);
});
test("rejections accept non-Errors and messages and args redact PII", () => {
  const s = setup();
  s.target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: { code: 42 } }));
  s.consoleTarget.warn("ada@example.com", "Bearer code=abc123");
  flushErrorCapture();
  expect(s.rows[0]).toMatchObject({ kind: "unhandledrejection", type: "" });
  expect(s.rows[0]!.message).toContain("42");
  expect(s.rows[1]!.message).not.toContain("ada@example.com");
  expect(s.rows[1]!.args.join()).toContain("[REDACTED:oauth]");
});
test("structured OAuth credentials redact in console messages and arguments", () => {
  const s = setup();
  for (const value of [
    { access_token: "opaque-secret", refresh_token: "refresh-secret" },
    { nested: [{ access_token: 'escaped-"secret', refresh_token: "refresh-secret" }] },
    { access_token: "opaque-secret-" + "x".repeat(MAX_ARG_LENGTH + 100) },
    { padding: "x".repeat(MAX_ARG_LENGTH - 100), refresh_token: "refresh-secret-" + "x".repeat(MAX_ARG_LENGTH) },
  ]) s.consoleTarget.log(value);
  flushErrorCapture();
  for (const row of s.rows) {
    expect(row.message).toContain('[REDACTED:oauth]');
    expect(row.args[0]).toContain('[REDACTED:oauth]');
    expect(row.message).not.toContain("secret");
    expect(row.args[0]).not.toContain("secret");
  }
});
test("uncaught hook preserves UUID and actual duplicate occurrence time without recursion", () => {
  const s = setup();
  const seen: ErrorRecord[] = [];
  stops.push(onError(row => { seen.push(row); s.consoleTarget.log("internal"); }));
  error(s.target, "bad");
  s.options.clock = () => 1700000000500;
  error(s.target, "bad");
  flushErrorCapture();
  expect(seen.map(r => r.uuid)).toEqual([s.rows[0]!.uuid, s.rows[0]!.uuid]);
  expect(seen[1]!.ts).toBe("2023-11-14T22:13:20.500Z");
  expect(s.rows.map(r => r.message)).toEqual(["bad"]);
});
test("disabled channels install no console patch or error listener", () => {
  const s = setup(false, false);
  expect(s.consoleTarget.log).toBe(s.original);
  s.consoleTarget.log("off"); error(s.target, "off"); flushErrorCapture();
  expect(s.rows).toEqual([]);
});
test("resource errors are recorded", () => {
  const s = setup();
  const event = new Event("error");
  Object.defineProperty(event, "target", { value: document.createElement("img") });
  s.target.dispatchEvent(event); flushErrorCapture();
  expect(s.rows[0]?.message).toBe("Failed resource img");
});
test("CSP violations include redacted blockedURI and ignore own worker-src probes", () => {
  const s = setup();
  s.target.dispatchEvent(Object.assign(new Event("securitypolicyviolation"), { effectiveDirective: "worker-src", blockedURI: "blob" }));
  s.target.dispatchEvent(Object.assign(new Event("securitypolicyviolation"), { effectiveDirective: "script-src", blockedURI: "eval" }));
  s.target.dispatchEvent(Object.assign(new Event("securitypolicyviolation"), { effectiveDirective: "script-src", blockedURI: "https://cdn.example/app.js?token=secret" }));
  flushErrorCapture();
  expect(s.rows.map(r => r.message)).toEqual(["CSP script-src (eval)", "CSP script-src (https://cdn.example/app.js)"]);
});
test("init delivers coalesced console records through diagnostics on explicit flush", async () => {
  const bodies: string[] = [];
  const instance = await init({ token: "tmt1.payload.signature", ingestUrl: "https://ingest.test", outbox: createMemoryOutbox(), gzip: false, fetch: async (_url, options) => { bodies.push(String(options?.body)); return new Response(null, { status: 200 }); }, setInterval: () => 0, lifecycle: { on() {} }, features: { console: true, errors: true, network: false, navigation: false, autocapture: false } });
  console.warn("integration capture"); console.warn("integration capture");
  await instance.flush();
  const batch = JSON.parse(bodies[0]!);
  expect(batch.errors.map((r: ErrorRecord) => [r.message, r.count])).toEqual([["integration capture", 2]]);
});
test("cookieless init suppresses console and uncaught error producers", async () => {
  const bodies: string[] = [];
  const instance = await init({ cookieless: true, token: "tmt1.payload.signature", ingestUrl: "https://ingest.test", outbox: createMemoryOutbox(), gzip: false, fetch: async (_url, options) => { bodies.push(String(options?.body)); return new Response(null, { status: 200 }); }, setInterval: () => 0, lifecycle: { on() {} }, features: { network: false, navigation: false, autocapture: false } });
  console.log("cookieless message");
  globalThis.dispatchEvent(Object.assign(new Event("error"), { error: new Error("cookieless exception") }));
  globalThis.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: "cookieless rejection" }));
  instance.capture("allowed event");
  await instance.flush();
  const batches = bodies.map(body => JSON.parse(body));
  expect(batches.flatMap(batch => batch.events).map(event => event.event)).toEqual(["allowed event"]);
  expect(batches.flatMap(batch => batch.errors ?? [])).toEqual([]);
});
