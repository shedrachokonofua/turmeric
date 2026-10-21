import { IDBFactory } from "fake-indexeddb";
import { afterEach, beforeEach, expect, spyOn, test } from "bun:test";
import fixture from "../../../spec/examples/sdk-config.json";
import { optionsFromInjected, readInjectedConfig, validateInjectedConfig } from "../src/bootstrap.ts";
import { init } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";

beforeEach(() => {
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.init"));
});

afterEach(() => {
  document.getElementById("turmeric-config")?.remove();
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.init"));
});

function injectConfig(body: unknown, attr?: string): void {
  const script = document.createElement("script");
  script.id = "turmeric-config";
  script.type = "application/json";
  if (attr !== undefined) script.setAttribute("data-turmeric", attr);
  script.textContent = typeof body === "string" ? body : JSON.stringify(body);
  document.head.append(script);
}

test("a valid injected config maps to the same options the edge fixture implies", () => {
  injectConfig(fixture, "v1");
  const injected = readInjectedConfig();
  expect(injected).not.toBeNull();
  expect(optionsFromInjected(injected!)).toMatchObject({
    token: fixture.token,
    sessionId: fixture.session_id,
    renewUrl: "/_turmeric/renew",
    ingestUrl: "",
    cookieless: true,
    flushIntervalMs: fixture.remote_config.flush_interval_ms,
    sampleRate: fixture.remote_config.sample_rate,
  });
});

test("a config with the wrong version or a foreign data-turmeric marker is ignored", () => {
  injectConfig({ ...fixture, v: 2 });
  expect(readInjectedConfig()).toBeNull();
  document.getElementById("turmeric-config")!.remove();
  injectConfig(fixture, "v2");
  expect(readInjectedConfig()).toBeNull();
});

test("malformed JSON and invalid fields leave the page without an injected config", () => {
  injectConfig("{ not json");
  expect(readInjectedConfig()).toBeNull();
  document.getElementById("turmeric-config")!.remove();
  injectConfig({ ...fixture, remote_config: { ...fixture.remote_config, sample_rate: 1.5 } });
  expect(readInjectedConfig()).toBeNull();
  expect(validateInjectedConfig({ ...fixture, renew_url: "/elsewhere" })).toBeNull();
});

test("the IIFE bootstrap is suppressed when an explicit init already started", async () => {
  injectConfig({ ...fixture, cookieless: false });
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    await init({
      token: fixture.token,
      ingestUrl: "https://manual.test",
      setInterval: () => 0,
      outbox: await openOutbox(new IDBFactory()),
      navigation: false,
      autocapture: false,
    });
    const before = interval.mock.calls.length;
    // Re-evaluating the IIFE under a fresh query is the behavior under test, so the
    // module must load at runtime rather than through a static import.
    const entry = "../src/iife.ts?suppressed";
    await import(entry);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(interval.mock.calls.length).toBe(before);
  } finally {
    interval.mockRestore();
  }
});
