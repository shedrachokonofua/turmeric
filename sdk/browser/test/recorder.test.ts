import { beforeEach, expect, test } from "bun:test";
import { init } from "../src/index.ts";
import { createMemoryOutbox } from "../src/outbox.ts";
import { createMaskCache, maskText } from "../src/recorder.ts";
import { isSessionSampled } from "../src/sampling.ts";
import { SESSION_KEY } from "../src/session.ts";

let idle: IdleRequestCallback[];
beforeEach(() => {
  idle = [];
  localStorage.clear();
  document.cookie = "turmeric_sid=; Path=/; Max-Age=0";
  globalThis.requestIdleCallback = callback => { idle.push(callback); return idle.length; };
});
const base = {
  token: "test", ingestUrl: "https://ingest.test", outbox: createMemoryOutbox(),
  features: { vitals: false, frustration: false, network: false, console: false, errors: false, autocapture: false, navigation: false },
  setInterval: () => 0, schedule: () => {},
};

test("replay switch, cookieless and sampling withhold idle recorder work", async () => {
  await init({ ...base, features: { ...base.features, replay: false } });
  await init({ ...base, cookieless: true });
  await init({ ...base, sampleRate: 0 });
  expect(idle).toEqual([]);
});

test("an initially unsampled session schedules recording when a sampled session begins", async () => {
  let now = Date.now();
  const ids = Array.from({ length: 100 }, (_, i) => `01900000-0000-7000-8000-${String(i).padStart(12, "0")}`);
  const unsampled = ids.find(id => !isSessionSampled(id, 0.5))!;
  const sampled = ids.find(id => isSessionSampled(id, 0.5))!;
  localStorage.setItem(SESSION_KEY, JSON.stringify({ id: unsampled, startedAt: now, lastActivityAt: now }));
  const sdk = await init({ ...base, sampleRate: 0.5, clock: () => now });
  expect(idle).toEqual([]);
  now += 100;
  localStorage.setItem(SESSION_KEY, JSON.stringify({ id: sampled, startedAt: now, lastActivityAt: now }));
  expect(sdk.getSessionId()).toBe(sampled);
  expect(idle).toHaveLength(1);
});

test("attribute masking floors cover unmask and composed shadow ancestry", () => {
  const root = document.createElement("section");
  root.innerHTML = '<p data-turmeric-unmask>public</p><div data-turmeric-mask><span data-turmeric-unmask>private</span></div><input type="email" data-turmeric-unmask>';
  expect(maskText("public", root.querySelector("p"), true)).toBe("public");
  expect(maskText("private", root.querySelector("span"), false)).toBe("*******");
  expect(maskText("a@b.test", root.querySelector("input"), false)).toBe("********");
  const host = root.querySelector("div")!;
  const child = document.createElement("span");
  host.attachShadow({ mode: "open" }).append(child);
  expect(maskText("secret", child, false)).toBe("******");
});

test("createMaskCache caches WeakMap lookups and invalidates on mask/unmask, reparenting, and shadow mutations", () => {
  const container = document.createElement("section");
  const wrapper = document.createElement("div");
  const leaf = document.createElement("span");
  wrapper.append(leaf);
  container.append(wrapper);
  document.body.append(container);
  const cache = createMaskCache(true, document);
  try {
    expect(cache.mask("hello", leaf)).toBe("*****");
    let attrChecks = 0;
    const origHasAttribute = leaf.hasAttribute.bind(leaf);
    leaf.hasAttribute = (name: string) => {
      attrChecks++;
      return origHasAttribute(name);
    };
    expect(cache.mask("hello", leaf)).toBe("*****");
    expect(attrChecks).toBe(0);

    // Synchronous unmask mutation invalidates cache immediately.
    wrapper.setAttribute("data-turmeric-unmask", "");
    expect(cache.mask("hello", leaf)).toBe("hello");

    // Ancestor data-turmeric-mask still overrides descendant data-turmeric-unmask.
    container.setAttribute("data-turmeric-mask", "");
    expect(cache.mask("hello", leaf)).toBe("*****");

    // Reparenting out of masked container invalidates cache.
    const outside = document.createElement("div");
    outside.setAttribute("data-turmeric-unmask", "");
    document.body.append(outside);
    outside.append(leaf);
    expect(cache.mask("hello", leaf)).toBe("hello");

    // Shadow root mutation invalidates cache.
    const shadowHost = document.createElement("div");
    const shadowRoot = shadowHost.attachShadow({ mode: "open" });
    const shadowInner = document.createElement("p");
    const shadowLeaf = document.createElement("span");
    shadowInner.append(shadowLeaf);
    shadowRoot.append(shadowInner);
    outside.append(shadowHost);
    expect(cache.mask("secret", shadowLeaf)).toBe("secret");
    shadowInner.setAttribute("data-turmeric-mask", "");
    expect(cache.mask("secret", shadowLeaf)).toBe("******");
  } finally {
    cache.disconnect();
    container.remove();
  }
});
