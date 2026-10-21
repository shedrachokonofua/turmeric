import { IDBFactory } from "fake-indexeddb";
import { afterEach, beforeEach, expect, spyOn, test } from "bun:test";
import fixture from "../../../spec/examples/sdk-config.json";
import { optionsFromInjected, readInjectedConfig, validateInjectedConfig } from "../src/bootstrap.ts";
import { init, type Turmeric, type TurmericOptions } from "../src/index.ts";
import { openOutbox, type Outbox } from "../src/outbox.ts";
import { uuidv7 } from "../src/identity.ts";

type BrowserWrapper = ((options?: TurmericOptions) => Promise<Turmeric>) & {
  ready?: Promise<Turmeric>;
  instance?: Turmeric;
};

function resetPage(): void {
  document.getElementById("turmeric-config")?.remove();
  Reflect.deleteProperty(globalThis, Symbol.for("turmeric.init"));
  Reflect.deleteProperty(window, "turmeric");
}

beforeEach(resetPage);
afterEach(resetPage);

function injectConfig(body: unknown, attr?: string): void {
  const script = document.createElement("script");
  script.id = "turmeric-config";
  script.type = "application/json";
  if (attr !== undefined) script.setAttribute("data-turmeric", attr);
  script.textContent = typeof body === "string" ? body : JSON.stringify(body);
  document.head.append(script);
}

// Each query string forces a fresh evaluation of the IIFE. A static import cannot
// do that: the module runs once, before the test has set up the page.
function loadIife(tag: string): Promise<unknown> {
  const entry = `../src/iife.ts?${tag}`;
  return import(entry);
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

test("the window wrapper publishes no instance until its async init resolves", async () => {
  await loadIife("instance-timing");
  const browser = window as unknown as { turmeric: BrowserWrapper };
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const pending = browser.turmeric({
    token: fixture.token,
    ingestUrl: "",
    setInterval: () => 0,
    navigation: false,
    autocapture: false,
    outbox: gatedOutbox(gate, await openOutbox(new IDBFactory())),
  });
  for (let i = 0; i < 5; i++) await new Promise((resolve) => setTimeout(resolve, 0));
  expect(browser.turmeric.instance).toBeUndefined();
  release();
  const instance = await pending;
  expect(browser.turmeric.instance).toBe(instance);
});

function gatedOutbox(gate: Promise<void>, inner: Outbox): Outbox {
  return {
    save: (batch, now) => inner.save(batch, now),
    remove: (batchId) => inner.remove(batchId),
    pending: async (now) => {
      await gate;
      return inner.pending(now);
    },
    scoped: (partition) => gatedOutbox(gate, inner.scoped(partition)),
  };
}

test("the window wrapper returns one promise for every call, so no second instance starts", async () => {
  injectConfig({ ...fixture, remote_config: { ...fixture.remote_config, navigation: false, autocapture: false } });
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    await loadIife("wrapper-reuse");
    const browser = window as unknown as { turmeric: BrowserWrapper };
    const first = browser.turmeric({ token: fixture.token, ingestUrl: "" });
    const second = browser.turmeric({ token: fixture.token, ingestUrl: "" });
    expect(second).toBe(first);
    expect(await second).toBe(await first);
    expect(interval).toHaveBeenCalledTimes(1);
  } finally {
    interval.mockRestore();
  }
});

test("evaluating the IIFE script again keeps the first wrapper and its instance", async () => {
  injectConfig({ ...fixture, remote_config: { ...fixture.remote_config, navigation: false, autocapture: false } });
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    await loadIife("evaluation-one");
    const browser = window as unknown as { turmeric: BrowserWrapper };
    const first = browser.turmeric;
    const firstInstance = await first.ready!;
    await loadIife("evaluation-two");
    expect(browser.turmeric).toBe(first);
    expect(browser.turmeric.instance).toBe(firstInstance);
    expect(interval).toHaveBeenCalledTimes(1);
  } finally {
    interval.mockRestore();
  }
});

test("malformed config leaves SDK idle and automatic bootstrap does not expose an instance", async () => {
  injectConfig("{ invalid json ");
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    await loadIife("malformed-idle");
    const browser = window as unknown as { turmeric: BrowserWrapper };
    expect(typeof browser.turmeric).toBe("function");
    expect(browser.turmeric.instance).toBeUndefined();
    expect(browser.turmeric.ready).toBeUndefined();
    expect(interval).not.toHaveBeenCalled();
  } finally {
    interval.mockRestore();
  }
});

test("the window wrapper adopts a previously recorded explicit-init promise when called with no arguments", async () => {
  const explicit = init({
    token: fixture.token,
    ingestUrl: "https://manual.test",
    setInterval: () => 0,
    outbox: await openOutbox(new IDBFactory()),
    navigation: false,
    autocapture: false,
  });
  await loadIife("adopt-explicit");
  const browser = window as unknown as { turmeric: BrowserWrapper };
  const adopted = browser.turmeric();
  expect(adopted).toBe(explicit);
  expect(await adopted).toBe(await explicit);
  expect(browser.turmeric.instance).toBe(await explicit);
});

test("a failed init must not expose instance on the window wrapper", async () => {
  await loadIife("failed-init");
  const browser = window as unknown as { turmeric: BrowserWrapper };
  const failing = browser.turmeric({
    token: "invalid-token",
    ingestUrl: "",
    outbox: {
      save: async () => {},
      remove: async () => {},
      pending: async () => { throw new Error("outbox open failed"); },
      scoped: (p) => browser.turmeric as unknown as Outbox,
    },
  });
  let threw = false;
  try {
    await failing;
  } catch {
    threw = true;
  }
  expect(threw).toBe(true);
  expect(browser.turmeric.instance).toBeUndefined();
});

test("full mode keeps an active stored session over the injected one on automatic bootstrap", async () => {
  const STORED = "0199f24c-0000-7000-8000-00000000000b";
  const INJECTED = fixture.session_id;
  const now = Date.now();
  localStorage.setItem("turmeric_session", JSON.stringify({ id: STORED, startedAt: now, lastActivityAt: now }));
  injectConfig({ ...fixture, cookieless: false, remote_config: { ...fixture.remote_config, navigation: false, autocapture: false } });
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  try {
    await loadIife("stored-over-injected");
    const browser = window as unknown as { turmeric: BrowserWrapper };
    const instance = await browser.turmeric.ready!;
    expect(instance.getSessionId()).toBe(STORED);
    expect(instance.getSessionId()).not.toBe(INJECTED);
  } finally {
    interval.mockRestore();
    localStorage.clear();
  }
});

test("a throwing cookie store does not escape automatic bootstrap and the injected session starts", async () => {
  localStorage.clear();
  const injectedSession = uuidv7(Date.now());
  injectConfig({ ...fixture, session_id: injectedSession, cookieless: false, remote_config: { ...fixture.remote_config, navigation: false, autocapture: false } });
  const interval = spyOn(globalThis, "setInterval").mockImplementation(() => 0 as never);
  Object.defineProperty(document, "cookie", {
    configurable: true,
    get: () => { throw new DOMException("blocked", "SecurityError"); },
    set: () => { throw new DOMException("blocked", "SecurityError"); },
  });
  try {
    await loadIife("throwing-cookie");
    const browser = window as unknown as { turmeric: BrowserWrapper };
    const instance = await browser.turmeric.ready!;
    expect(instance.getSessionId()).toBe(injectedSession);
  } finally {
    Reflect.deleteProperty(document, "cookie");
    interval.mockRestore();
    localStorage.clear();
  }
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
    await loadIife("suppressed");
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(interval.mock.calls.length).toBe(before);
  } finally {
    interval.mockRestore();
  }
});
