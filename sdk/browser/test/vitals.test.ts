import { describe, expect, test } from "bun:test";
import { isSensitive, resolveElementName } from "../src/elements.ts";
import {
  JANK_THRESHOLD_MS,
  decodeProfile,
  MAX_PROFILE_GZIP_BYTES,
  encodeProfile,
  initVitals,
  installVitals,
  mapMetric,
  mapScripts,
  stopVitals,
  emptyAttribution,
  profileSettled,
  recordMetric,
  type VitalsHost,
  type VitalsOptions,
} from "../src/vitals.ts";
import type { VitalRecord } from "../src/wire.gen.ts";

const IDENTITY = { session_id: "sess-1", distinct_id: "user-1" };

test("enabled installation replaces a prior disabled stop flag", () => {
  FakeObserver.instances = [];
  FakeObserver.supported = ["long-animation-frame"];
  Reflect.set(globalThis, Symbol.for("turmeric.vitals.stop"), true);
  const { options, records } = recordsOf();
  installVitals(options);
  FakeObserver.instances.find((observer) => observer.types.includes("long-animation-frame"))?.emit([{ startTime: 1, duration: 80, scripts: [] }]);
  expect(records[0]?.name).toBe("loaf");
  expect(records[0]?.value).toBe(80);
  stopVitals();
});

test("INP uses interaction identity across rollover rather than installation or report identity", () => {
  const { options } = recordsOf();
  const rollover = performance.timeOrigin + 100;
  const a = { session_id: "A", distinct_id: "user-A" };
  const b = { session_id: "B", distinct_id: "user-B" };
  const policy = { ...options, identity: () => b, identityAt: (time: number) => time < rollover ? a : b };
  const before = recordMetric(policy, { name: "INP", value: 80, attribution: { interactionTime: 50 } });
  const after = recordMetric(policy, { name: "INP", value: 90, attribution: { interactionTime: 150 } });
  expect(before?.session_id).toBe("A");
  expect(before?.distinct_id).toBe("user-A");
  expect(after?.session_id).toBe("B");
  expect(after?.distinct_id).toBe("user-B");
});

function recordsOf(): { records: VitalRecord[]; options: VitalsOptions; host: FakeHost } {
  const records: VitalRecord[] = [];
  const host = new FakeHost();
  const options: VitalsOptions = {
    profiling: false,
    identity: () => IDENTITY,
    enqueue: (record) => records.push(record),
    clock: () => Date.parse("2026-04-12T00:00:00.000Z"),
    uuid: () => "018f0000-0000-7000-8000-000000000001",
    host,
  };
  return { records, options, host };
}

class FakeObserver {
  static instances: FakeObserver[] = [];
  static supported: string[] = [];
  callback: PerformanceObserverCallback;
  types: string[] = [];
  disconnected = false;
  constructor(callback: PerformanceObserverCallback) {
    this.callback = callback;
    FakeObserver.instances.push(this);
  }
  observe(options: { type: string }): void {
    this.types.push(options.type);
  }
  disconnect(): void {
    this.disconnected = true;
  }
  emit(entries: Array<{ startTime: number; duration: number; scripts?: unknown[] }>): void {
    this.callback({ getEntries: () => entries } as unknown as PerformanceObserverEntryList, this as unknown as PerformanceObserver);
  }
}
Object.defineProperty(FakeObserver, "supportedEntryTypes", {
  get: () => FakeObserver.supported,
});

class FakeHost implements VitalsHost {
  frames: FrameRequestCallback[] = [];
  cancelled: number[] = [];
  now = 0;
  Profiler?: VitalsHost["Profiler"];
  PerformanceObserver = FakeObserver as unknown as typeof PerformanceObserver;
  performance = { now: () => this.now } as Performance;
  document = globalThis.document;
  requestAnimationFrame = (callback: FrameRequestCallback): number => {
    this.frames.push(callback);
    return this.frames.length;
  };
  cancelAnimationFrame = (handle: number): void => {
    this.cancelled.push(handle);
  };
}

describe("metric attribution mapping", () => {
  test("maps LCP sub-parts and the element through the sensitive filter", () => {
    document.body.innerHTML = `<button id="hero" aria-label="Buy now">secret text</button>`;
    const button = document.querySelector("#hero");
    expect(button).not.toBeNull();
    const mapped = mapMetric({
      name: "LCP",
      value: 2400,
      rating: "needs-improvement",
      navigationType: "navigate",
      attribution: {
        timeToFirstByte: 400,
        resourceLoadDelay: 120,
        resourceLoadDuration: 800,
        elementRenderDelay: 1080,
        target: "button#hero",
        url: "https://cdn.example/hero.png?token=abc",
        lcpEntry: { element: button },
      },
    });
    expect(mapped.name).toBe("lcp");
    expect(mapped.value).toBe(2400);
    expect(mapped.rating).toBe("needs-improvement");
    expect(mapped.navigation_type).toBe("navigate");
    expect(mapped.attribution.time_to_first_byte).toBe(400);
    expect(mapped.attribution.resource_load_delay).toBe(120);
    expect(mapped.attribution.resource_load_duration).toBe(800);
    expect(mapped.attribution.element_render_delay).toBe(1080);
    expect(mapped.attribution.resource_url).toBe("https://cdn.example/hero.png?token=abc");
    expect(mapped.attribution.element).toBe(resolveElementName(button!, false, false));
    expect(mapped.attribution.input_delay).toBeNull();
    expect(mapped.loaf_scripts).toEqual([]);
  });

  test("drops a sensitive LCP element instead of keeping the library selector", () => {
    document.body.innerHTML = `<input id="password" type="password" />`;
    const input = document.querySelector("input");
    expect(isSensitive(input!)).toBe(true);
    const mapped = mapMetric({
      name: "LCP",
      value: 100,
      attribution: { target: "input#password", lcpEntry: { element: input } },
    });
    expect(mapped.attribution.element).toBeNull();
  });

  test("maps INP delay parts, the target and LoAF scripts", () => {
    document.body.innerHTML = `<button data-turmeric-name="checkout">pay</button>`;
    const button = document.querySelector("button");
    const mapped = mapMetric({
      name: "INP",
      value: 320,
      rating: "poor",
      navigationType: "back-forward-cache",
      entries: [{ target: button } as unknown as PerformanceEntry],
      attribution: {
        inputDelay: 40,
        processingDuration: 200,
        presentationDelay: 80,
        interactionTarget: "button",
        longAnimationFrameEntries: [
          {
            scripts: [
              { sourceURL: "https://app.example/a.js", sourceFunctionName: "onClick", invoker: "BUTTON.onclick", invokerType: "event-listener", startTime: 10, duration: 30, forcedStyleAndLayoutDuration: 4 },
              { sourceURL: "https://app.example/b.js", sourceFunctionName: "render", invoker: "requestAnimationFrame", invokerType: "user-callback", startTime: 40, duration: 180, forcedStyleAndLayoutDuration: 12 },
            ],
          },
        ],
      },
    });
    expect(mapped.name).toBe("inp");
    expect(mapped.attribution.input_delay).toBe(40);
    expect(mapped.attribution.processing_duration).toBe(200);
    expect(mapped.attribution.presentation_delay).toBe(80);
    expect(mapped.attribution.interaction_target).toBe("checkout");
    expect(mapped.loaf_scripts.map((script) => script.function)).toEqual(["render", "onClick"]);
    expect(mapped.loaf_scripts[0]).toMatchObject({
      source_url: "https://app.example/b.js",
      invoker: "requestAnimationFrame",
      invoker_type: "user-callback",
      duration: 180,
      forced_style_and_layout_duration: 12,
    });
  });

  test("real INP entries reject sensitive and ignored targets without selector fallback", () => {
    document.body.innerHTML = `<input type="password" data-turmeric-sensitive id="private-password"><button data-turmeric-ignore id="private-button">private</button>`;
    for (const target of document.body.children) {
      const mapped = mapMetric({
        name: "INP", value: 100,
        entries: [{ target } as unknown as PerformanceEntry],
        attribution: { interactionTarget: `${target.localName}#${target.id}` },
      }, true);
      expect(mapped.attribution.interaction_target).toBeNull();
    }
  });

  test("maps CLS largest shift and TTFB timing parts", () => {
    document.body.innerHTML = `<img id="banner" alt="sale">`;
    const image = document.querySelector("img");
    const cls = mapMetric({
      name: "CLS",
      value: 0.18,
      rating: "needs-improvement",
      attribution: {
        largestShiftTarget: "img#banner",
        largestShiftValue: 0.12,
        largestShiftSource: { node: image },
        loadState: "dom-content-loaded",
      },
    });
    expect(cls.attribution.largest_shift_target).toBe("img");
    expect(cls.attribution.largest_shift_value).toBe(0.12);
    expect(cls.attribution.load_state).toBe("dom-content-loaded");
    const ttfb = mapMetric({
      name: "TTFB",
      value: 900,
      rating: "poor",
      attribution: { dnsDuration: 20, connectionDuration: 40, requestDuration: 10, waitingDuration: 700, cacheDuration: 0 },
    });
    expect(ttfb.attribution).toMatchObject({ dns_duration: 20, connection_duration: 40, request_duration: 10, waiting_duration: 700, cache_duration: 0 });
    const fcp = mapMetric({ name: "FCP", value: 1100, rating: "good", attribution: { timeToFirstByte: 400, loadState: "loading" } });
    expect(fcp.attribution.time_to_first_byte).toBe(400);
    expect(fcp.attribution.load_state).toBe("loading");
    expect(fcp.name).toBe("fcp");
  });

  test("keeps a library selector only after the node is gone and ignores non-finite numbers", () => {
    const mapped = mapMetric({
      name: "INP",
      value: 10,
      attribution: { interactionTarget: "button.save", inputDelay: Number.NaN, processingDuration: Number.POSITIVE_INFINITY },
    });
    expect(mapped.attribution.interaction_target).toBe("button.save");
    expect(mapped.attribution.input_delay).toBeNull();
    expect(mapped.attribution.processing_duration).toBeNull();
  });
});

describe("LoAF script attribution", () => {
  test("sorts by duration and caps the list", () => {
    const scripts = mapScripts(
      Array.from({ length: 12 }, (_, index) => ({
        sourceURL: `https://app.example/${index}.js`,
        sourceFunctionName: `fn${index}`,
        duration: index,
        invoker: "x",
        invokerType: "classic-script",
      })),
    );
    expect(scripts).toHaveLength(10);
    expect(scripts[0]?.function).toBe("fn11");
    expect(scripts[9]?.function).toBe("fn2");
    expect(scripts[0]).toMatchObject({ start: 0, forced_style_and_layout_duration: 0 });
  });

  test("buffered LoAF uses frame identity rather than observer delivery identity", () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["long-animation-frame"];
    const { records, options } = recordsOf();
    const rollover = performance.timeOrigin + 100;
    initVitals({
      ...options,
      identity: () => ({ session_id: "B", distinct_id: "user-B" }),
      identityAt: (time) => time < rollover
        ? { session_id: "A", distinct_id: "user-A" }
        : { session_id: "B", distinct_id: "user-B" },
    });
    FakeObserver.instances[0]?.emit([{ startTime: 10, duration: 80 }, { startTime: 150, duration: 90 }]);
    expect(records.map(({ session_id, distinct_id }) => [session_id, distinct_id])).toEqual([
      ["A", "user-A"], ["B", "user-B"],
    ]);
    stopVitals();
  });

  test("emits a loaf record from a long animation frame and not a jank record", () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["long-animation-frame"];
    const { records, options, host } = recordsOf();
    initVitals(options);
    expect(host.frames).toHaveLength(0);
    const observer = FakeObserver.instances[0];
    expect(observer?.types).toEqual(["long-animation-frame"]);
    observer?.emit([
      {
        startTime: 1000,
        duration: 87,
        scripts: [{ sourceURL: "https://app.example/app.js", sourceFunctionName: "work", invoker: "setTimeout", invokerType: "user-callback", startTime: 1004, duration: 70, forcedStyleAndLayoutDuration: 8 }],
      },
    ]);
    expect(records).toHaveLength(1);
    expect(records[0]).toMatchObject({
      name: "loaf",
      value: 87,
      session_id: "sess-1",
      distinct_id: "user-1",
      ts: "2026-04-12T00:00:00.000Z",
      profile: null,
      loaf_scripts: [{ source_url: "https://app.example/app.js", function: "work", invoker: "setTimeout", duration: 70, forced_style_and_layout_duration: 8 }],
    });
    expect(records[0]?.attribution).toEqual(emptyAttribution());
    stopVitals();
  });
});

describe("RAF jank fallback", () => {
  test("emits jank only when LoAF is unsupported and a frame exceeds 50 ms", () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["event"];
    const { records, options, host } = recordsOf();
    initVitals(options);
    expect(FakeObserver.instances).toHaveLength(0);
    expect(host.frames).toHaveLength(1);
    host.now = 16;
    host.frames[0]?.(16);
    expect(records).toHaveLength(0);
    host.now = 16 + JANK_THRESHOLD_MS + 1;
    host.frames[1]?.(host.now);
    expect(records).toHaveLength(1);
    expect(records[0]).toMatchObject({ name: "jank", value: JANK_THRESHOLD_MS + 1, loaf_scripts: [], profile: null });
    stopVitals();
    expect(host.cancelled.length).toBeGreaterThan(0);
    const pending = host.frames.length;
    host.frames[pending - 1]?.(host.now + 500);
    expect(records).toHaveLength(1);
  });

  test("does not start the RAF loop when LoAF is supported", () => {
    FakeObserver.supported = ["long-animation-frame"];
    const { options, host } = recordsOf();
    initVitals(options);
    expect(host.frames).toHaveLength(0);
    stopVitals();
  });
});

describe("JS self-profiling", () => {
  test("does not construct a profiler when the feature or the API is absent", async () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["event", "longtask"];
    let constructed = 0;
    class Profiler {
      constructor() {
        constructed += 1;
      }
      stop(): Promise<{ samples: []; stacks: [] }> {
        return Promise.resolve({ samples: [], stacks: [] });
      }
    }
    const { options, host } = recordsOf();
    host.Profiler = Profiler;
    initVitals(options);
    FakeObserver.instances[0]?.emit([{ startTime: 1, duration: 20 }]);
    await Promise.resolve();
    expect(constructed).toBe(0);

    stopVitals();
    FakeObserver.instances = [];
    initVitals({ ...options, profiling: true, host: { ...host, Profiler: undefined } });
    expect(FakeObserver.instances.filter((observer) => observer.types.includes("event"))).toHaveLength(0);
  });

  test("ships a decodable gzip payload and drops one that exceeds the cap", async () => {
    const encoded = await encodeProfile({
      samples: [{ timestamp: 12.5, stackId: 0 }, { timestamp: 22.5 }],
      stacks: [{ frameId: 1 }],
      frames: [{ name: "onClick", resourceId: 0, line: 10, column: 2 }],
      resources: ["https://app.example/app.js"],
    });
    expect(encoded?.startsWith("tp1.")).toBe(true);
    expect(await decodeProfile(encoded!)).toEqual({
      samples: [[12.5, 0], [22.5, null]],
      stacks: [[1, null]],
      frames: [["onClick", 0, 10, 2]],
      resources: ["https://app.example/app.js"],
    });
    const huge = await encodeProfile({
      samples: [{ timestamp: 1, stackId: 0 }],
      stacks: [{ frameId: 0 }],
      frames: [{ name: "x".repeat(MAX_PROFILE_GZIP_BYTES + 1) }],
      resources: [],
    });
    expect(huge).toBeNull();
  });

  test("redacts profile resources and frame strings before compression", async () => {
    const profile = await encodeProfile({
      samples: [{ timestamp: 1, stackId: 0 }], stacks: [{ frameId: 0 }],
      frames: [{ name: "alice@example.com" }],
      resources: ["https://example.test/app.js?token=private-secret&email=alice@example.com"],
    });
    const decoded = JSON.stringify(await decodeProfile(profile!));
    expect(decoded).not.toContain("private-secret");
    expect(decoded).not.toContain("alice@example.com");
    expect(decoded).toContain("REDACTED");
  });

  test("a profile record is enqueued with its payload and the session is only read", async () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["event"];
    const seen: string[] = [];
    let constructed = false;
    let identity = IDENTITY;
    class Profiler {
      constructor() { constructed = true; }
      stop(): Promise<{ samples: Array<{ timestamp: number; stackId: number }>; stacks: Array<{ frameId: number }>; frames: []; resources: string[] }> {
        return Promise.resolve({
          samples: [{ timestamp: 1, stackId: 0 }],
          stacks: [{ frameId: 0 }],
          frames: [],
          resources: ["https://app.example/app.js"],
        });
      }
    }
    const { records, options } = recordsOf();
    const pending: Array<() => void> = [];
    let reads = 0;
    initVitals({
      ...options,
      profiling: true,
      schedule: (run) => pending.push(run),
      identity: () => {
        reads += 1;
        seen.push("read");
        return identity;
      },
      host: { ...options.host, Profiler },
    });
    expect(constructed).toBe(true);
    identity = { session_id: "session-B", distinct_id: "user-B" };
    FakeObserver.instances.find((observer) => observer.types.includes("event"))?.emit([{ startTime: 5, duration: 30 }]);
    await Promise.resolve();
    expect(records).toHaveLength(0);
    for (const run of pending.splice(0)) run();
    await profileSettled();
    expect(records).toHaveLength(1);
    expect(records[0]?.name).toBe("loaf");
    expect(records[0]?.profile?.startsWith("tp1.")).toBe(true);
    expect(records[0]?.loaf_scripts).toEqual([]);
    expect(records[0]?.session_id).toBe(IDENTITY.session_id);
    const decoded = await decodeProfile(records[0]!.profile!);
    expect(decoded).toMatchObject({ resources: ["https://app.example/app.js"] });
    stopVitals();
  });
});

describe("lifecycle", () => {
  test("null options tear observers down and a later init replaces them", () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["long-animation-frame"];
    const first = recordsOf();
    initVitals(first.options);
    const observer = FakeObserver.instances[0];
    initVitals(null);
    expect(observer?.disconnected).toBe(true);
    observer?.emit([{ startTime: 1, duration: 80, scripts: [] }]);
    expect(first.records).toHaveLength(0);

    const second = recordsOf();
    initVitals(second.options);
    FakeObserver.instances.at(-1)?.emit([{ startTime: 2, duration: 60, scripts: [] }]);
    expect(second.records).toHaveLength(1);
    expect(first.records).toHaveLength(0);
    stopVitals();
  });

  test("a vitals callback does not advance the session", () => {
    FakeObserver.instances = [];
    FakeObserver.supported = ["long-animation-frame"];
    const { options } = recordsOf();
    let reads = 0;
    initVitals({
      ...options,
      identity: () => {
        reads += 1;
        return IDENTITY;
      },
    });
    FakeObserver.instances.at(-1)?.emit([{ startTime: 1, duration: 70, scripts: [] }]);
    expect(reads).toBe(1);
    stopVitals();
  });

  test("vital records include page url and release, and redactVitalRecord redacts url", async () => {
    const { redactVitalRecord } = await import("../src/redact.ts");
    const { options } = recordsOf();
    const record = recordMetric(
      {
        ...options,
        release: "2026.12.07",
        url: () => "https://home.shdr.ch/threads/1?token=secret123&email=ada@example.com",
      },
      { name: "CLS", value: 0.04, rating: "good", navigationType: "navigate" },
    );
    expect(record).not.toBeNull();
    expect(record!.url).toBe("https://home.shdr.ch/threads/1?token=secret123&email=ada@example.com");
    expect(record!.release).toBe("2026.12.07");
    const redacted = redactVitalRecord(record!);
    expect(redacted.url).toBe("https://home.shdr.ch/threads/1?token=[REDACTED:oauth]&email=[REDACTED:email]");
  });
});
