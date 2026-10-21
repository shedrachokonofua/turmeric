import { afterEach, beforeEach, expect, spyOn, test } from "bun:test";
import type { Turmeric, TurmericOptions } from "../src/index.ts";
import fixture from "../../../spec/examples/sdk-config.json";

type GlobalInit = ((options: TurmericOptions) => Promise<Turmeric>) & { instance?: Turmeric };
const browser = window as unknown as { turmeric: GlobalInit };

beforeEach(() => {
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.init"));
  Reflect.deleteProperty(window, "turmeric");
});

afterEach(() => {
  document.getElementById("turmeric-config")?.remove();
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.init"));
  Reflect.deleteProperty(window, "turmeric");
});

function config() {
  const script = document.createElement("script");
  script.id = "turmeric-config";
  script.type = "application/json";
  script.textContent = JSON.stringify({ ...fixture, remote_config: { ...fixture.remote_config, navigation: false, autocapture: false } });
  document.head.append(script);
}

test("IIFE bootstraps the edge fixture and publishes the resolved instance", async () => {
  config();
  // Module loading itself is the behavior under test; a static import runs before setup.
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    const entry = "../src/iife.ts?config"; await import(entry);
    document.dispatchEvent(new Event("DOMContentLoaded"));
    for (let i = 0; i < 100 && !browser.turmeric.instance; i++) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(typeof browser.turmeric).toBe("function");
    expect(browser.turmeric.instance).toBeDefined();
    expect(interval).toHaveBeenCalledWith(expect.any(Function), fixture.remote_config.flush_interval_ms);
    expect(browser.turmeric.instance!.getSessionId()).toBe(fixture.session_id);
  } finally {
    interval.mockRestore();
  }
});

test("an explicit in-flight init suppresses automatic bootstrap", async () => {
  config();
  // Reload the entry point while parsing so the page can initialize before bootstrap.
  Object.defineProperty(document, "readyState", { configurable: true, value: "loading" });
  const entry = "../src/iife.ts?manual"; await import(entry);
  Reflect.deleteProperty(document, "readyState");
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    const pending = browser.turmeric({ token: "manual", ingestUrl: "https://manual.test", navigation: false, autocapture: false });
    expect(browser.turmeric.instance).toBeUndefined();
    document.dispatchEvent(new Event("DOMContentLoaded"));
    const instance = await pending;
    expect(browser.turmeric.instance).toBe(instance);
    expect(interval).toHaveBeenCalledTimes(1);
  } finally {
    interval.mockRestore();
  }
});
