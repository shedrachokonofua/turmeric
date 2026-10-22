import { afterEach, expect, test } from "bun:test";
import Ajv2020 from "ajv/dist/2020";
import addFormats from "ajv-formats";
import { IDBFactory } from "fake-indexeddb";
import { initAutocapture } from "../src/autocapture.ts";
import { init } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";
import type { Element as WireElement, Batch } from "../src/wire.gen.ts";

const cleanups: (() => void)[] = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
  document.body.innerHTML = "";
});

function capture(markup: string, selector = "#target", eventType = "click") {
  document.body.innerHTML = markup;
  const events: Record<string, unknown>[] = [];
  let touches = 0;
  cleanups.push(initAutocapture({
    enqueue: (name, properties) => {
      expect(name).toBe("$autocapture");
      events.push(properties);
    },
    touchSession: () => { touches++; },
  }));
  const target = document.querySelector(selector)!;
  const event = new Event(eventType, { bubbles: true });
  Object.defineProperty(event, "clipboardData", { get() { throw new Error("clipboard accessed"); } });
  target.addEventListener(eventType, (e) => e.stopPropagation());
  target.dispatchEvent(event);
  return { events, touches };
}

for (const tag of ["div", "span", "button"]) {
  for (const eventType of ["click", "change", "submit", "copy", "cut", "paste"]) {
    test(`${eventType} captures ${tag} in capture phase without reading clipboard`, () => {
      const { events, touches } = capture(`<${tag} id="target">Buy</${tag}>`, "#target", eventType);
      expect(events).toHaveLength(1);
      expect(touches).toBe(1);
      expect(events[0]!.$event_type).toBe(eventType);
      expect((events[0]!.$elements as WireElement[])[0]!.tag).toBe(tag);
    });
  }
}

test("chain is target-first, lowercase, indexed, and excludes html", () => {
  const { events } = capture(
    '<div id="parent"><span></span><button></button><button id="target" class="primary large" role="button" data-x-capture-attribute="bag" data-user-capture-attribute-private="PRIVATE_METADATA" constructor="opaque-private-value" data-other="no" value="secret">Buy</button></div>',
  );
  const chain = events[0]!.$elements as WireElement[];
  expect(chain.map((el) => el.tag)).toEqual(["button", "div", "body"]);
  expect(chain[0]).toMatchObject({
    nth_child: 3,
    nth_of_type: 2,
    id: "target",
    classes: ["primary", "large"],
    attributes: { role: "button", "data-x-capture-attribute": "bag" },
  });
  expect(chain[0]!.attributes["data-user-capture-attribute-private"]).toBeUndefined();
  expect(chain[0]!.attributes["constructor"]).toBeUndefined();
  expect(chain[0]!.attributes["data-other"]).toBeUndefined();
  expect(chain[0]!.attributes["value"]).toBeUndefined();
});

test("direct text is trimmed, redacted, truncated and excludes descendants", () => {
  const { events } = capture(`<button id="target">  person@example.com ${"x".repeat(300)}<span>CHILD SECRET</span>  </button>`);
  const text = events[0]!.$el_text as string;
  expect(text).toHaveLength(255);
  expect(text).not.toContain("person@example.com");
  expect(text).not.toContain("CHILD SECRET");
  expect(text).not.toStartWith(" ");
  expect((events[0]!.$elements as WireElement[])[0]!.text).toBe(text);
});

const sensitiveMarkup = [
  '<input value="SECRET">', '<textarea>SECRET</textarea>', '<select><option>SECRET</option></select>',
  '<div contenteditable>SECRET</div>', '<div contenteditable="false">SECRET</div>',
  '<div type="password">SECRET</div>', '<div type="hidden">SECRET</div>',
  '<div autocomplete="section-blue cc-number">SECRET</div>',
  ...["password", "card", "cvv", "ssn", "secret", "token"].flatMap((name) => [
    `<div name="${name}">SECRET</div>`, `<div id="${name}">SECRET</div>`,
  ]),
  '<div data-turmeric-no-capture>SECRET</div>',
];
for (const markup of sensitiveMarkup) {
  for (const ancestor of [false, true]) {
    if (ancestor && markup.startsWith("<input")) continue;
    test(`sensitive text suppressed: ${markup}, ancestor=${ancestor}`, () => {
      const html = ancestor
        ? markup.replace("SECRET", '<span id="target">SECRET</span>')
        : markup.replace(">", ' data-target="yes">');
      const { events } = capture(html, ancestor ? "#target" : '[data-target="yes"]');
      expect(events).toHaveLength(1);
      expect(events[0]!.$el_text).toBeNull();
      expect((events[0]!.$elements as WireElement[]).every((el) => el.text === null)).toBe(true);
      expect(JSON.stringify(events)).not.toContain("SECRET");
    });
  }
}

test("a throwing sensitive getter fails closed", () => {
  document.body.innerHTML = '<div><button id="target">SECRET</button></div>';
  const target = document.querySelector("#target")!;
  const parent = target.parentElement!;
  Object.defineProperty(parent, "getAttribute", { configurable: true, value() { throw new Error("denied"); } });
  cleanups.push(() => { Reflect.deleteProperty(parent, "getAttribute"); });
  const events: Record<string, unknown>[] = [];
  cleanups.push(initAutocapture({ enqueue: (_name, props) => events.push(props), touchSession: () => {} }));
  target.dispatchEvent(new Event("click", { bubbles: true }));
  expect(events).toHaveLength(1);
  expect(JSON.stringify(events)).not.toContain("SECRET");
});

for (const markup of ['<button id="target" data-turmeric-ignore>Hidden</button>', '<div data-turmeric-ignore><button id="target">Hidden</button></div>']) {
  test(`ignore suppresses interaction: ${markup}`, () => {
    expect(capture(markup)).toEqual({ events: [], touches: 0 });
  });
}

for (const [attributes, label, expected] of [
  ['data-turmeric-name="Custom" aria-label="Aria" placeholder="Hint"', 'Label', 'Custom'],
  ['aria-label="Aria" placeholder="Hint"', 'Label', 'Label'],
  ['aria-label="Aria" placeholder="Hint"', '', 'Aria'],
  ['placeholder="Hint"', '', 'Hint'],
  ['', '', 'Direct'],
]) {
  test(`naming precedence chooses ${expected}`, () => {
    const { events } = capture(`${label ? `<label for="target">${label}</label>` : ""}<button id="target" ${attributes}>Direct<span>Child</span></button>`);
    expect(events[0]!.$el_name).toBe(expected);
  });
}

test("wrapping labels exclude sensitive descendant text", () => {
  const { events } = capture('<label>Public <span data-turmeric-no-capture>SECRET</span><button id="target">Action</button></label>');
  expect(events[0]!.$el_name).toBe("Public");
  expect(JSON.stringify(events)).not.toContain("SECRET");
});

test("associated input labels omit nested sensitive and ignored text", () => {
  const { events } = capture('<label for="target">Public <span data-turmeric-no-capture>SECRET</span><span data-turmeric-ignore>SECRET</span></label><input id="target" value="SECRET">');
  expect(events[0]!.$el_name).toBe("Public");
  expect(JSON.stringify(events)).not.toContain("SECRET");
});

test("sensitive associated label roots do not expose direct text", () => {
  const { events } = capture('<label for="target" data-turmeric-no-capture>SECRET</label><button id="target" aria-label="Public">Action</button>');
  expect(events[0]!.$el_name).toBe("Public");
  expect(JSON.stringify(events)).not.toContain("SECRET");
});

test("custom names and href redact email addresses", () => {
  const { events } = capture('<a id="target" data-turmeric-name="person@example.com" href="https://example.test/person@example.com">person@example.com</a>');
  expect(JSON.stringify(events)).not.toContain("person@example.com");
});

test("emitted autocapture batches validate against the wire schema", async () => {
  const schema = await Bun.file(new URL("../../../spec/wire.schema.json", import.meta.url)).json();
  const ajv = new Ajv2020({ strict: true, allErrors: true });
  addFormats(ajv);
  ajv.addFormat("uint8", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 255 });
  ajv.addFormat("uint16", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 0xffff });
  ajv.addFormat("uint32", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 0xffffffff });
  ajv.addFormat("uint64", { type: "number", validate: (n: number) => Number.isSafeInteger(n) && n >= 0 });
  const validate = ajv.compile(schema);
  const sent: Batch[] = [];
  const sdk = await init({
    token: "tmt1.payload.signature", ingestUrl: "https://ingest.example.test", navigation: false, autocapture: false,
    setInterval: () => 0, outbox: await openOutbox(new IDBFactory()), gzip: false,
    fetch: async (_url, options) => { sent.push(JSON.parse(String(options.body))); return new Response(null, { status: 200 }); },
  });
  cleanups.push(initAutocapture({ enqueue: sdk.capture, touchSession: () => {} }));
  document.body.innerHTML = '<div><button id="target">Buy</button></div>';
  for (const name of ["click", "change", "submit", "copy", "cut", "paste"]) {
    document.querySelector("#target")!.dispatchEvent(new Event(name, { bubbles: true }));
  }
  await sdk.flush();
  expect(sent).toHaveLength(1);
  expect(sent[0]!.events).toHaveLength(6);
  expect(validate(sent[0])).toBe(true);
  expect(validate.errors ?? []).toEqual([]);
});

test("mask_all_text drops direct text but keeps explicit names", () => {
  document.body.innerHTML = '<div>Account balance<button id="target" data-turmeric-name="Buy" aria-label="Purchase">Confidential</button></div>';
  const events: Record<string, unknown>[] = [];
  cleanups.push(initAutocapture({
    enqueue: (_name, properties) => events.push(properties),
    touchSession: () => {},
    maskAllText: true,
  }));
  document.querySelector("#target")!.dispatchEvent(new Event("click", { bubbles: true }));
  expect(events).toHaveLength(1);
  expect(events[0]!.$el_text).toBeNull();
  expect(events[0]!.$el_name).toBe("Buy");
  const chain = events[0]!.$elements as WireElement[];
  expect(chain.every((el) => el.text === null)).toBe(true);
  expect(JSON.stringify(events)).not.toContain("Confidential");
  expect(JSON.stringify(events)).not.toContain("Account balance");
});

test("without mask_all_text direct text is still captured", () => {
  const { events } = capture('<button id="target">Buy</button>');
  expect(events[0]!.$el_text).toBe("Buy");
  expect(events[0]!.$el_name).toBe("Buy");
});
