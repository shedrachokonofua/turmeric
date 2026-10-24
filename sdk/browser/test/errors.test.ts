import { beforeEach, describe, expect, test } from "bun:test";
import { init } from "../src/index.ts";
import {
  capArgs,
  DEDUPE_WINDOW_MS,
  initErrorCapture,
  MAX_ARGS,
  MAX_ARG_LENGTH,
  MAX_RECORDS_PER_PAGE,
  onError,
  parseStack,
  stringifyArg,
  type ConsoleLike,
  type ErrorCaptureOptions,
} from "../src/errors.ts";
import { createMemoryOutbox } from "../src/outbox.ts";
import type { ErrorRecord } from "../src/wire.gen.ts";

const NOW = 1_700_000_000_000;

function fakeConsole(calls: unknown[][]): ConsoleLike {
  return {
    log(...args: unknown[]) { calls.push(args); return "log"; },
    info(...args: unknown[]) { calls.push(args); return "info"; },
    warn(...args: unknown[]) { calls.push(args); return "warn"; },
    error(...args: unknown[]) { calls.push(args); return "error"; },
    debug(...args: unknown[]) { calls.push(args); return "debug"; },
  };
}

describe("console and error capture", () => {
  let calls: unknown[][];
  let rows: ErrorRecord[];
  let target: EventTarget;
  let consoleTarget: ConsoleLike;
  let now: number;
  let uuids: number;
  let unsubscribes: (() => void)[];

  function options(overrides: Partial<ErrorCaptureOptions> = {}): ErrorCaptureOptions {
    return {
      console: true,
      errors: true,
      identity: () => ({ session_id: "sess-1", distinct_id: "dist-1" }),
      release: "1.2.3",
      enqueue(row) { rows.push(row); },
      clock: () => now,
      uuid: () => `00000000-0000-7000-8000-${String(++uuids).padStart(12, "0")}`,
      consoleTarget,
      target,
      pageUrl: () => "https://app.test/home",
      ...overrides,
    };
  }

  function start(overrides: Partial<ErrorCaptureOptions> = {}): ErrorCaptureOptions {
    const opts = options(overrides);
    initErrorCapture(opts);
    return opts;
  }

  function errorEvent(props: {
    message?: string;
    error?: unknown;
    filename?: string;
    lineno?: number;
    colno?: number;
  }): Event {
    const event = new Event("error");
    Object.assign(event, props);
    return event;
  }

  beforeEach(() => {
    initErrorCapture(null);
    calls = [];
    rows = [];
    target = new EventTarget();
    consoleTarget = fakeConsole(calls);
    now = NOW;
    uuids = 0;
    unsubscribes = [];
  });

  test("stack parser handles the three engine formats", () => {
    expect(parseStack([
      "Error: boom",
      "  at render (https://app.test/main.js:42:7)",
      "  at Object.mount (https://app.test/vendor.js:9:3)",
      "  at https://app.test/main.js:100:1",
    ].join("\n"))).toEqual([
      { url: "https://app.test/main.js", function: "render", line: 42, column: 7 },
      { url: "https://app.test/vendor.js", function: "Object.mount", line: 9, column: 3 },
      { url: "https://app.test/main.js", function: "", line: 100, column: 1 },
    ]);
    expect(parseStack("render@https://app.test/main.js:42:7\n@https://app.test/main.js:100:1")).toEqual([
      { url: "https://app.test/main.js", function: "render", line: 42, column: 7 },
      { url: "https://app.test/main.js", function: "", line: 100, column: 1 },
    ]);
    expect(parseStack("global code@https://app.test/main.js:10:3")).toEqual([
      { url: "https://app.test/main.js", function: "global code", line: 10, column: 3 },
    ]);
  });

  test("console call-through preserves args and return, and records level and url", () => {
    start();
    const marker = { id: 1 };
    expect(consoleTarget.log("a", marker, 4)).toBe("log");
    expect(calls).toEqual([["a", marker, 4]]);
    expect(rows).toHaveLength(1);
    const row = rows[0]!;
    expect(row.kind).toBe("console");
    expect(row.level).toBe("log");
    expect(row.url).toBe("https://app.test/home");
    expect(row.release).toBe("1.2.3");
    expect(row.args[0]).toBe("a");
    expect(row.args[1]).toContain("\"id\": 1");
    expect(row.args[2]).toBe("4");

    for (const [level] of [["info"], ["warn"], ["error"], ["debug"]] as const) {
      calls.length = 0;
      rows.length = 0;
      expect(consoleTarget[level]("x")).toBe(level);
      expect(rows[0]!.level).toBe(level);
    }
  });

  test("the console patch is installed once across instances", () => {
    start();
    const patched = consoleTarget.log;
    start();
    start(options());
    expect(consoleTarget.log).toBe(patched);
    consoleTarget.log("once");
    expect(rows).toHaveLength(1);
  });

  test("arg counts, per-arg length and serialization depth are capped", () => {
    expect(MAX_ARGS).toBeLessThanOrEqual(8);
    const many = capArgs(Array.from({ length: MAX_ARGS + 3 }, (_, i) => i));
    expect(many).toHaveLength(MAX_ARGS);
    expect(many.at(-1)).toContain("more arguments");

    expect(stringifyArg("x".repeat(MAX_ARG_LENGTH + 500))).toHaveLength(MAX_ARG_LENGTH);

    const deep = stringifyArg({ a: { b: { c: { d: { e: 1 } } } } });
    expect(deep).not.toContain("\"e\": 1");
    expect(deep).toContain("[Object]");

    expect(stringifyArg([1, 2, 3])).toBe("[1, 2, 3]");
    expect(stringifyArg(42)).toBe("42");
    expect(stringifyArg(null)).toBe("null");
    expect(stringifyArg(undefined)).toBe("undefined");
  });

  test("stringify is cycle-safe and renders Errors, DOM nodes and exotic values", () => {
    const cyclic: Record<string, unknown> = { name: "c" };
    cyclic.self = cyclic;
    expect(stringifyArg(cyclic)).toContain("[Circular]");
    expect(stringifyArg(new TypeError("bad"))).toBe("TypeError: bad");
    const div = document.createElement("div");
    expect(stringifyArg(div)).toBe("<div>");
    expect(stringifyArg(new Set([1, 2]))).toBe("Set{1, 2}");
    expect(stringifyArg(Symbol("s"))).toBe("Symbol(s)");
    expect(stringifyArg(10n)).toBe("10n");
    expect(stringifyArg(new Date(0))).toBe("1970-01-01T00:00:00.000Z");
  });

  test("unhandledrejection with a non-Error reason still records", () => {
    start();
    target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: "boom" }));
    target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: { code: 42 } }));
    expect(rows).toHaveLength(2);
    expect(rows[0]!.kind).toBe("unhandledrejection");
    expect(rows[0]!.message).toBe("boom");
    expect(rows[0]!.type).toBe("");
    expect(rows[1]!.message).toContain("\"code\": 42");
  });

  test("uncaught error events parse the stack, and Error reasons keep type and frames", () => {
    const failure = new Error("boom");
    failure.stack = "Error: boom\n    at render (https://app.test/main.js:42:7)";
    start();
    target.dispatchEvent(errorEvent({ message: "Uncaught Error: boom", error: failure, filename: "", lineno: 1, colno: 1 }));
    expect(rows).toHaveLength(1);
    expect(rows[0]!.kind).toBe("exception");
    expect(rows[0]!.message).toBe("boom");
    expect(rows[0]!.type).toBe("Error");
    expect(rows[0]!.stack).toEqual([
      { url: "https://app.test/main.js", function: "render", line: 42, column: 7 },
    ]);
    target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: failure }));
    expect(rows[1]!.kind).toBe("unhandledrejection");
    expect(rows[1]!.type).toBe("Error");
    expect(rows[1]!.stack).toEqual(rows[0]!.stack);
  });

  test("an error event with no error object falls back to filename and position", () => {
    start();
    target.dispatchEvent(errorEvent({ message: "Script error.", filename: "https://cdn.test/x.js", lineno: 5, colno: 9 }));
    expect(rows[0]!.message).toBe("Script error.");
    expect(rows[0]!.stack).toEqual([
      { url: "https://cdn.test/x.js", function: "", line: 5, column: 9 },
    ]);
  });

  test("identical errors within a second coalesce into a count, then re-open", () => {
    start();
    consoleTarget.error("boom");
    consoleTarget.error("boom");
    expect(rows).toHaveLength(1);
    expect(rows[0]!.count).toBe(2);

    now += DEDUPE_WINDOW_MS + 1;
    consoleTarget.error("boom");
    expect(rows).toHaveLength(2);
    expect(rows[1]!.count).toBeUndefined();

    target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: new Error("boom") }));
    expect(rows).toHaveLength(3);
    expect(rows[2]!.count).toBeUndefined();
  });

  test("onError observes the same record UUID for uncaught errors", () => {
    const seen: ErrorRecord[] = [];
    unsubscribes.push(onError((row) => seen.push(row)));
    start();
    const failure = new Error("kaput");
    target.dispatchEvent(errorEvent({ error: failure }));
    expect(seen).toHaveLength(1);
    expect(seen[0]!.uuid).toBe(rows[0]!.uuid);
    expect(seen[0]!.kind).toBe("exception");

    target.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: "again" }));
    expect(seen[1]!.uuid).toBe(rows[1]!.uuid);
    expect(seen[1]!.kind).toBe("unhandledrejection");

    // Coalesced duplicates re-notify with the original UUID.
    consoleTarget.error("dup");
    consoleTarget.error("dup");
    expect(seen.at(-1)!.uuid).toBe(seen.at(-2)!.uuid);
    expect(seen.at(-1)!.count).toBe(2);
  });

  test("the page cap drops later records but keeps notifying the hook", () => {
    const seen: ErrorRecord[] = [];
    unsubscribes.push(onError((row) => seen.push(row)));
    start();
    for (let i = 0; i < MAX_RECORDS_PER_PAGE + 5; i++) {
      consoleTarget.error(`error-${i}`);
    }
    expect(rows).toHaveLength(MAX_RECORDS_PER_PAGE);
    expect(seen.length).toBeGreaterThan(MAX_RECORDS_PER_PAGE);
    expect(calls).toHaveLength(MAX_RECORDS_PER_PAGE + 5);
  });

  test("PII in messages and args is redacted before egress", () => {
    start();
    consoleTarget.error("failed for ada@example.com", { token: "abc", note: "ada@example.com" }, "Bearer code=abc123");
    expect(rows).toHaveLength(1);
    const row = rows[0]!;
    expect(row.message).not.toContain("ada@example.com");
    expect(row.message).toContain("[REDACTED:email]");
    expect(row.args.join(" ")).not.toContain("ada@example.com");
    expect(row.args[2]).toContain("[REDACTED:oauth]");
  });

  test("capture does not recurse when the SDK itself logs from a listener", () => {
    unsubscribes.push(
      onError(() => {
        consoleTarget.error("inner");
      }),
    );
    start();
    consoleTarget.error("outer");
    expect(rows).toHaveLength(1);
    expect(rows[0]!.message).toBe("outer");
    expect(calls).toHaveLength(2);
  });

  test("switch off installs no patch and captures nothing", () => {
    const original = consoleTarget.log;
    start({ console: false, errors: false });
    expect(consoleTarget.log).toBe(original);
    consoleTarget.log("x");
    target.dispatchEvent(errorEvent({ error: new Error("nope") }));
    expect(rows).toHaveLength(0);

    // Only one channel off: console still captures, errors stay silent.
    start({ console: true, errors: false });
    consoleTarget.log("kept");
    target.dispatchEvent(errorEvent({ error: new Error("nope") }));
    expect(rows).toHaveLength(1);
    expect(rows[0]!.kind).toBe("console");
  });

  test("resource load errors are skipped, not recorded as exceptions", () => {
    start();
    const child = new EventTarget();
    const event = new Event("error", { bubbles: true });
    child.dispatchEvent(event);
    const forged = new Event("error");
    Object.defineProperty(forged, "target", { value: child });
    target.dispatchEvent(forged);
    expect(rows).toHaveLength(0);
  });

  test("init wires console and errors into the errors batch", async () => {
    const bodies: string[] = [];
    const captured: unknown[][] = [];
    const consoleFake = fakeConsole(captured);
    const realConsole = globalThis.console;
    globalThis.console = consoleFake as unknown as Console;
    try {
      const instance = await init({
        token: "tmt1.payload.signature",
        ingestUrl: "https://ingest.example.test",
        outbox: createMemoryOutbox(),
        fetch: async (_url: unknown, init?: { body?: unknown }) => {
          bodies.push(String(init?.body));
          return new Response(null, { status: 200 });
        },
        setInterval: () => 0,
        lifecycle: { on() {} },
        features: { console: true, errors: true, autocapture: false, navigation: false, network: false },
        gzip: false,
      });
      consoleFake.error("integration boom");
      globalThis.dispatchEvent(errorEvent({ error: new Error("wired") }));
      await instance.flush();
    } finally {
      globalThis.console = realConsole;
      initErrorCapture(null);
    }
    expect(bodies).toHaveLength(1);
    const batch = JSON.parse(bodies[0]!) as { errors: ErrorRecord[] };
    expect(batch.errors.map((row) => row.message)).toEqual(["integration boom", "wired"]);
    expect(batch.errors[0]!.kind).toBe("console");
    expect(batch.errors[1]!.kind).toBe("exception");
  });
});
