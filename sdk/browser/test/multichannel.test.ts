import { beforeEach, describe, expect, test } from "bun:test";
import { createHandoffBudget } from "../src/handoff.ts";
import { IDBFactory } from "fake-indexeddb";
import { createDelivery } from "../src/delivery.ts";
import { createDiagnostics, enqueueNetwork, enqueueError, enqueueVital, type DiagnosticsOptions } from "../src/diagnostics.ts";
import { init } from "../src/index.ts";
import { openOutbox, type Outbox } from "../src/outbox.ts";
import {
  createTransport,
  KEEPALIVE_BUDGET_BYTES,
  type FetchLike,
  type ScheduleRetry,
  type Transport,
} from "../src/transport.ts";
import type { Batch, ErrorRecord, Event, NetworkRecord, VitalRecord } from "../src/wire.gen.ts";

const INGEST = "https://ingest.example.test";
const TOKEN = "tmt1.payload.signature";
const T0 = Date.UTC(2026, 9, 22, 12, 0, 0);

beforeEach(() => {
  localStorage.clear();
});

function event(i: number, session = "sess-1", padding = 0): Event {
  return {
    uuid: `00000000-0000-7000-8000-${String(i).padStart(12, "0")}`,
    event: "click",
    ts: new Date(T0).toISOString(),
    distinct_id: "anon-1",
    session_id: session,
    properties: { $el_text: "x".repeat(padding) },
  };
}

function network(i: number, session = "sess-1", padding = 0): NetworkRecord {
  return {
    uuid: `00000000-0000-7000-8000-${String(10_000 + i).padStart(12, "0")}`,
    distinct_id: "anon-1",
    session_id: session,
    ts: new Date(T0).toISOString(),
    url: "https://api.example.test/checkout",
    method: "GET",
    initiator: "fetch",
    start: 0,
    duration: 12,
    status: 200,
    request_headers: {},
    response_headers: {},
    timing: {},
    request_body: padding > 0 ? { body: "x".repeat(padding), original_size: padding, truncated: false } : null,
  };
}

function error(i: number, session = "sess-1", padding = 0): ErrorRecord {
  return {
    uuid: `00000000-0000-7000-8000-${String(20_000 + i).padStart(12, "0")}`,
    distinct_id: "anon-1",
    session_id: session,
    ts: new Date(T0).toISOString(),
    kind: "exception",
    type: "TypeError",
    message: padding > 0 ? "x".repeat(padding) : "boom",
    args: [],
    release: "",
    url: "https://app.example.test/app.js",
    stack: [],
  };
}

function vital(i: number, session = "sess-1", padding = 0): VitalRecord {
  return {
    uuid: `00000000-0000-7000-8000-${String(30_000 + i).padStart(12, "0")}`,
    distinct_id: "anon-1",
    session_id: session,
    ts: new Date(T0).toISOString(),
    name: "lcp",
    value: 1234,
    attribution: { ...(padding > 0 ? { padding: "x".repeat(padding) } : {}) },
    loaf_scripts: [],
  };
}

function batchOf(
  parts: { events?: Event[]; network?: NetworkRecord[]; errors?: ErrorRecord[]; vitals?: VitalRecord[] },
  batchId = "00000000-0000-7000-8000-00000000000a",
): Batch {
  return {
    batch_id: batchId,
    sent_at: new Date(T0).toISOString(),
    attempt: 1,
    sdk: { name: "@turmeric/browser", version: "0.1.0" },
    events: parts.events ?? [],
    ...(parts.network ? { network: parts.network } : {}),
    ...(parts.errors ? { errors: parts.errors } : {}),
    ...(parts.vitals ? { vitals: parts.vitals } : {}),
  };
}

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error("condition not met before timeout");
    }
    // Polling bound, not a guessed duration: IndexedDB commits and beacon
    // callbacks expose no promise to await, so each 5 ms tick only re-checks
    // the real condition.
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, 5);
    await promise;
  }
}

// Every channel's record UUIDs that are either in a delivered body or still in
// the outbox, so a test can assert exact multiset equality with its input.
async function accounted(
  outbox: Outbox,
  bodies: string[],
): Promise<Record<"events" | "network" | "errors" | "vitals", string[]>> {
  const unique = new Map((await outbox.pending()).map(b => [b.batch_id, b]));
  for (const text of bodies) { const batch: Batch = JSON.parse(text); unique.set(batch.batch_id, batch); }
  const batches = [...unique.values()];
  const channels: Record<"events" | "network" | "errors" | "vitals", string[]> = {
    events: [],
    network: [],
    errors: [],
    vitals: [],
  };
  for (const b of batches) {
    channels.events.push(...b.events.map((r) => r.uuid));
    channels.network.push(...(b.network ?? []).map((r) => r.uuid));
    channels.errors.push(...(b.errors ?? []).map((r) => r.uuid));
    channels.vitals.push(...(b.vitals ?? []).map((r) => r.uuid));
  }
  return channels;
}

describe("delivery channels", () => {
  test("records of one session share one batch across all channels", async () => {
    const sent: Batch[] = [];
    const delivery = createDelivery({ send: async (b) => void sent.push(b), replay: async () => {}, unload: () => {} });
    delivery.push(event(1));
    delivery.pushNetwork(network(1));
    delivery.pushError(error(1));
    delivery.pushVital(vital(1));
    await delivery.flush();
    expect(sent).toHaveLength(1);
    expect(sent[0]!.events.map((e) => e.uuid)).toEqual([event(1).uuid]);
    expect(sent[0]!.network?.map((r) => r.uuid)).toEqual([network(1).uuid]);
    expect(sent[0]!.errors?.map((r) => r.uuid)).toEqual([error(1).uuid]);
    expect(sent[0]!.vitals?.map((r) => r.uuid)).toEqual([vital(1).uuid]);
  });

  test("a session rotation flushes before queueing, whichever channel rotates", async () => {
    const sent: Batch[] = [];
    const delivery = createDelivery({ send: async (b) => void sent.push(b), replay: async () => {}, unload: () => {} });
    delivery.push(event(1));
    delivery.pushNetwork(network(1));
    delivery.pushVital(vital(1));
    delivery.pushError(error(2, "sess-2"));
    delivery.push(event(3, "sess-3"));
    await delivery.flush();
    expect(sent).toHaveLength(3);
    expect(sent.map((b) => [...b.events, ...(b.network ?? []), ...(b.errors ?? []), ...(b.vitals ?? [])].every(
      (r, _, all) => r.session_id === all[0]!.session_id,
    ))).toEqual([true, true, true]);
    expect(sent[0]!.events).toHaveLength(1);
    expect(sent[0]!.network).toHaveLength(1);
    expect(sent[0]!.vitals).toHaveLength(1);
    expect(sent[1]!.errors?.[0]?.session_id).toBe("sess-2");
    expect(sent[2]!.events[0]!.session_id).toBe("sess-3");
  });

  test("a diagnostics-only session rotation cuts a batch too", async () => {
    const sent: Batch[] = [];
    const delivery = createDelivery({ send: async (b) => void sent.push(b), replay: async () => {}, unload: () => {} });
    delivery.pushNetwork(network(1));
    delivery.pushNetwork(network(2, "sess-2"));
    await delivery.flush();
    expect(sent).toHaveLength(2);
    expect(sent[0]!.network?.map((r) => r.session_id)).toEqual(["sess-1"]);
    expect(sent[1]!.network?.map((r) => r.session_id)).toEqual(["sess-2"]);
    expect(sent[0]!.events).toEqual([]);
  });

  test("the record cap counts every channel, not only events", async () => {
    const sent: Batch[] = [];
    const delivery = createDelivery({ send: async (b) => void sent.push(b), replay: async () => {}, unload: () => {} });
    for (let i = 0; i < 50; i++) {
      delivery.pushNetwork(network(i));
    }
    expect(sent).toHaveLength(1);
    expect(sent[0]!.network).toHaveLength(50);
  });
});

describe("diagnostics gate", () => {
  function harness(overrides: Partial<DiagnosticsOptions> = {}) {
    const pushed = { network: [] as NetworkRecord[], errors: [] as ErrorRecord[], vitals: [] as VitalRecord[] };
    let now = T0;
    const diagnostics = createDiagnostics({
      sampleRate: undefined,
      peekSessionId: () => "sess-1",
      rateLimit: { perSecond: 10, burst: 100 },
      clock: () => now,
      pushNetwork: (r) => pushed.network.push(r),
      pushError: (r) => pushed.errors.push(r),
      pushVital: (r) => pushed.vitals.push(r),
      ...overrides,
    });
    return {
      diagnostics,
      pushed,
      advance(ms: number) {
        now += ms;
      },
    };
  }

  test("applies the network redaction floor: denylist headers, body text, url", () => {
    const { diagnostics, pushed } = harness();
    diagnostics.enqueueNetwork({
      ...network(1),
      url: "https://api.example.test/u?mail=ada@example.com",
      request_headers: { Authorization: "Bearer x", "X-Access-Token": "t", Accept: "text/html" },
      response_headers: { "Set-Cookie": "sid=1" },
      request_body: { body: '{"email":"ada@example.com","page":2}', original_size: 0, truncated: false },
    });
    expect(pushed.network).toHaveLength(1);
    const record = pushed.network[0]!;
    expect(record.request_headers).toEqual({ Authorization: "[REDACTED:header]", "X-Access-Token": "[REDACTED:header]", Accept: "text/html" });
    expect(record.response_headers).toEqual({ "Set-Cookie": "[REDACTED:header]" });
    expect(record.request_body!.body).toBe('{"email":"[REDACTED:email]","page":2}');
    expect(record.url).toBe("https://api.example.test/u?mail=[REDACTED:email]");
  });

  test("applies the error redaction floor: message, args, url, stack urls", () => {
    const { diagnostics, pushed } = harness();
    diagnostics.enqueueError({
      ...error(1),
      kind: "console",
      level: "error",
      message: "failed for ada@example.com",
      args: ["token=abc", "plain"],
      stack: [{ function: "f", url: "https://cdn.example.test/a.js?mail=ada@example.com" }],
    });
    const record = pushed.errors[0]!;
    expect(record.message).toBe("failed for [REDACTED:email]");
    expect(record.args).toEqual(["token=[REDACTED:oauth]", "plain"]);
    expect(record.stack[0]!.url).toBe("https://cdn.example.test/a.js?mail=[REDACTED:email]");
  });

  test("applies the vital redaction floor: attribution targets and urls", () => {
    const { diagnostics, pushed } = harness();
    diagnostics.enqueueVital({
      ...vital(1),
      attribution: { element: "a:has-text('ada@example.com')", resource_url: "https://cdn.example.test/img?u=ada@example.com" },
      loaf_scripts: [{ duration: 1, forced_style_and_layout_duration: 0, function: "f", invoker: "i", invoker_type: "user", source_url: "https://app.example/test.js?code=abc", start: 0 }],
    });
    const record = pushed.vitals[0]!;
    expect(record.attribution.element).toBe("a:has-text('[REDACTED:email]')");
    expect(record.attribution.resource_url).toBe("https://cdn.example.test/img?u=[REDACTED:email]");
    expect(record.loaf_scripts[0]!.source_url).toBe("https://app.example/test.js?code=[REDACTED:oauth]");
  });

  test("sampling drops diagnostics for unsampled sessions without minting activity", () => {
    const peeked: string[] = [];
    const { diagnostics, pushed } = harness({ sampleRate: 0, peekSessionId: () => (peeked.push("sess-1"), "sess-1") });
    diagnostics.enqueueNetwork(network(1));
    diagnostics.enqueueError(error(1));
    diagnostics.enqueueVital(vital(1));
    expect(pushed.network).toHaveLength(0);
    expect(pushed.errors).toHaveLength(0);
    expect(pushed.vitals).toHaveLength(0);
    expect(peeked).toEqual(["sess-1", "sess-1", "sess-1"]);
  });

  test("the client rate cap drops excess records per channel and counts them", () => {
    const { diagnostics, pushed, advance } = harness({ rateLimit: { perSecond: 0, burst: 2 } });
    diagnostics.enqueueNetwork(network(1));
    diagnostics.enqueueNetwork(network(2));
    diagnostics.enqueueNetwork(network(3));
    diagnostics.enqueueError(error(1));
    diagnostics.enqueueError(error(2));
    diagnostics.enqueueError(error(3));
    advance(1000);
    expect(pushed.network).toHaveLength(2);
    expect(pushed.errors).toHaveLength(2);
    expect(diagnostics.droppedByRateLimit()).toBe(2);
  });

  test("typed callbacks drop on null and replace on return, after the floor", () => {
    const { diagnostics, pushed } = harness({
      beforeSendNetwork: (r) => null,
      beforeSendErrors: (r) => ({ ...r, message: "rewritten" }),
    });
    diagnostics.enqueueNetwork(network(1));
    diagnostics.enqueueError({ ...error(1), message: "ada@example.com" });
    expect(pushed.network).toHaveLength(0);
    expect(pushed.errors).toHaveLength(1);
    expect(pushed.errors[0]!.message).toBe("rewritten");
  });

});

describe("transport sessions", () => {
  test("a diagnostics-only batch selects its session token and renewal session", async () => {
    const outbox = await openOutbox(new IDBFactory());
    const asked: string[] = [];
    const transport = createTransport({
      ingestUrl: INGEST,
      renewUrl: "/_turmeric/renew",
      outbox,
      schedule: () => {},
      gzip: false,
      tokens: {
        setSession: () => {},
        current: () => "diag-1",
        cachedFor: (id) => (id === "diag-1" ? "tok-diag" : null),
        forSession: async (id) => {
          asked.push(id);
          return id === "diag-1" ? "tok-diag-renewed" : null;
        },
        invalidate: () => {},
      },
      fetch: async (_url, init) => {
        asked.push(String(init.body).length > 0 ? "posted" : "posted-empty");
        return new Response(JSON.stringify({ error: "expired" }), { status: asked.filter(a => a === "posted").length === 1 ? 401 : 503 });
      },
    });
    await transport.send(batchOf({ errors: [error(1, "diag-1")], vitals: [vital(1, "diag-1")] }));
    expect(asked.filter((a) => a.startsWith("diag-1"))).toEqual(["diag-1", "diag-1"]);
    const pending = await outbox.pending();
    expect(pending).toHaveLength(1);
    expect(pending[0]!.errors?.map((r) => r.session_id)).toEqual(["diag-1"]);
  });
});

// Waits until the delivered bodies plus the outbox account for exactly the
// input records, which is also the state the final assertions read. Returns the
// input's per-channel UUID lists, sorted, for multiset comparison.
async function expectAccounted(outbox: Outbox, bodies: string[], input: ReturnType<typeof batchOf>) {
  const want = {
    events: [...(input.events ?? [])].map((r) => r.uuid).sort(),
    network: [...(input.network ?? [])].map((r) => r.uuid).sort(),
    errors: [...(input.errors ?? [])].map((r) => r.uuid).sort(),
    vitals: [...(input.vitals ?? [])].map((r) => r.uuid).sort(),
  };
  await waitFor(async () => {
    const seen = await accounted(outbox, bodies);
    return (["events", "network", "errors", "vitals"] as const).every(
      (c) => [...seen[c]].sort().join(",") === want[c].join(","),
    );
  });
  return { want, seen: await accounted(outbox, bodies) };
}

describe("unload multichannel splitting", () => {
  test("a mixed oversized batch splits with exact uuid multiset equality and byte budget", async () => {
    const bodies: string[] = [];
    const outbox = await openOutbox(new IDBFactory());
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      sendBeacon: (_url, body) => {
        void body.text().then((t) => bodies.push(t));
        return true;
      },
      fetch: async () => new Response(null, { status: 200 }),
    });
    const input = batchOf({
      events: [event(1, "sess-1", 9000), event(2, "sess-1", 9000), event(3, "sess-1", 9000)],
      network: [network(1, "sess-1", 9000), network(2, "sess-1", 9000)],
      errors: [error(1, "sess-1", 6000), error(2, "sess-1", 6000)],
      vitals: [vital(1, "sess-1", 3000), vital(2, "sess-1", 3000)],
    });
    transport.unload(input);
    const { want, seen } = await expectAccounted(outbox, bodies, input);
    expect(bodies.length + (await outbox.pending()).length).toBeGreaterThan(1);
    expect([...seen.events].sort()).toEqual(want.events);
    expect([...seen.network].sort()).toEqual(want.network);
    expect([...seen.errors].sort()).toEqual(want.errors);
    expect([...seen.vitals].sort()).toEqual(want.vitals);
    for (const body of bodies) {
      expect(new TextEncoder().encode(body).length).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
    }
  });

  test("a diagnostics-only oversized batch splits with exact uuid multiset equality", async () => {
    const bodies: string[] = [];
    const outbox = await openOutbox(new IDBFactory());
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      sendBeacon: (_url, body) => {
        void body.text().then((t) => bodies.push(t));
        return true;
      },
      fetch: async () => new Response(null, { status: 200 }),
    });
    const input = batchOf({
      network: [network(1, "sess-1", 9000), network(2, "sess-1", 9000), network(3, "sess-1", 9000)],
      errors: [error(1, "sess-1", 9000), error(2, "sess-1", 9000), error(3, "sess-1", 9000)],
      vitals: [vital(1, "sess-1", 9000), vital(2, "sess-1", 9000), vital(3, "sess-1", 9000)],
    });
    transport.unload(input);
    const { want, seen } = await expectAccounted(outbox, bodies, input);
    expect(bodies.reduce((sum, body) => sum + new TextEncoder().encode(body).length, 0)).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
    expect(seen.events).toEqual([]);
    expect([...seen.network].sort()).toEqual(want.network);
    expect([...seen.errors].sort()).toEqual(want.errors);
    expect([...seen.vitals].sort()).toEqual(want.vitals);
    for (const body of bodies) {
      expect(new TextEncoder().encode(body).length).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
    }
  });

  test("persisted split pieces carry fresh distinct batch ids without reusing the original", async () => {
    const bodies: string[] = [];
    const outbox = await openOutbox(new IDBFactory());
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      sendBeacon: () => false,
      fetch: (_url, init) => {
        bodies.push(String(init.body));
        return Promise.withResolvers<Response>().promise;
      },
    });
    const input = batchOf({
      network: [network(1, "sess-1", 9000), network(2, "sess-1", 9000), network(3, "sess-1", 9000)],
      errors: [error(1, "sess-1", 9000), error(2, "sess-1", 9000), error(3, "sess-1", 9000)],
    });
    transport.unload(input);
    await waitFor(async () => (await outbox.pending()).flatMap(b => [...b.events, ...(b.network ?? []), ...(b.errors ?? []), ...(b.vitals ?? [])]).length === 6);
    const pieces = await outbox.pending();
    const pieceIds = pieces.map(b => b.batch_id);
    expect(pieces.flatMap(b => b.network ?? []).map(r => r.uuid).sort()).toEqual(input.network!.map(r => r.uuid).sort());
    expect(pieces.flatMap(b => b.errors ?? []).map(r => r.uuid).sort()).toEqual(input.errors!.map(r => r.uuid).sort());
    expect(pieceIds.length).toBeGreaterThan(1);
    expect(new Set(pieceIds).size).toBe(pieceIds.length);
    expect(pieceIds).not.toContain(input.batch_id);
  });

  test("an oversized single diagnostic record stays in the outbox for ordinary delivery", async () => {
    const outbox = await openOutbox(new IDBFactory());
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      sendBeacon: () => true,
      fetch: async () => new Response(null, { status: 200 }),
    });
    transport.unload(batchOf({ errors: [error(1, "sess-1", KEEPALIVE_BUDGET_BYTES + 100)] }));
    await waitFor(async () => (await outbox.pending()).length === 1);
    expect((await outbox.pending()).map((b) => b.batch_id)).toEqual(["00000000-0000-7000-8000-00000000000a"]);
  });

  test("refused beacons keep the mixed keepalive in-flight total within budget", async () => {
    const bodies: string[] = [];
    const outbox = await openOutbox(new IDBFactory());
    const transport = createTransport({
      handoffBudget: createHandoffBudget(),
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      sendBeacon: () => false,
      fetch: (_url, init) => {
        bodies.push(String(init.body));
        return Promise.withResolvers<Response>().promise;
      },
    });
    const input = batchOf({
      events: [event(1, "sess-1", 9000), event(2, "sess-1", 9000)],
      network: [network(1, "sess-1", 9000), network(2, "sess-1", 9000)],
      errors: [error(1, "sess-1", 9000), error(2, "sess-1", 9000)],
    });
    transport.unload(input);
    await waitFor(async () => (await outbox.pending()).flatMap(b => [...b.events, ...(b.network ?? []), ...(b.errors ?? [])]).length === 6);
    const inFlight = bodies.reduce((sum, body) => sum + new TextEncoder().encode(body).length, 0);
    expect(bodies.length).toBeGreaterThan(0);
    expect(inFlight).toBeLessThanOrEqual(KEEPALIVE_BUDGET_BYTES);
  });
});

describe("offline retry with real delivery and outbox", () => {
  test("a failed send keeps every channel with the same batch id and attempt counts sends", async () => {
    const answers: Array<number | Error> = [503, 503, 200];
    const calls: Array<{ url: string; body: string }> = [];
    const outbox = await openOutbox(new IDBFactory());
    const retries: Array<() => Promise<void>> = [];
    const transport = createTransport({
      ingestUrl: INGEST,
      token: TOKEN,
      outbox,
      gzip: false,
      schedule: (run) => void retries.push(run),
      fetch: async (url, init) => {
        calls.push({ url, body: String(init.body) });
        const answer = answers.shift() ?? 200;
        if (answer instanceof Error) throw answer;
        return new Response(null, { status: answer });
      },
    });
    const delivery = createDelivery(transport);
    delivery.push(event(1));
    delivery.pushNetwork(network(1));
    delivery.pushError(error(1));
    delivery.pushVital(vital(1));
    await delivery.flush();
    expect(calls).toHaveLength(1);
    const pending = await outbox.pending();
    expect(pending).toHaveLength(1);
    expect(pending[0]!.batch_id).toBe(JSON.parse(calls[0]!.body).batch_id);
    expect(pending[0]!.attempt).toBe(2);
    expect(pending[0]!.events.map((r) => r.uuid)).toEqual([event(1).uuid]);
    expect(pending[0]!.network?.map((r) => r.uuid)).toEqual([network(1).uuid]);
    expect(pending[0]!.errors?.map((r) => r.uuid)).toEqual([error(1).uuid]);
    expect(pending[0]!.vitals?.map((r) => r.uuid)).toEqual([vital(1).uuid]);

    await retries.shift()!();
    expect(calls).toHaveLength(2);
    expect((await outbox.pending()).map((b) => b.attempt)).toEqual([3]);
    await retries.shift()!();
    expect(calls).toHaveLength(3);
    const last = JSON.parse(calls[2]!.body);
    expect(last.batch_id).toBe(pending[0]!.batch_id);
    expect(last.attempt).toBe(3);
    expect(last.events.map((r: Event) => r.uuid)).toEqual([event(1).uuid]);
    expect(last.network.map((r: NetworkRecord) => r.uuid)).toEqual([network(1).uuid]);
    expect(last.errors.map((r: ErrorRecord) => r.uuid)).toEqual([error(1).uuid]);
    expect(last.vitals.map((r: VitalRecord) => r.uuid)).toEqual([vital(1).uuid]);
    expect(await outbox.pending()).toEqual([]);
  });
});

test("init delivers diagnostics through IndexedDB retries and rotates channel sessions", async () => {
  const bodies: Batch[] = [];
  const retries: Array<() => Promise<void>> = [];
  const instance = await init({
    token: TOKEN, ingestUrl: INGEST, gzip: false,
    setInterval: () => 0, lifecycle: { on: () => {} },
    features: { autocapture: false, navigation: false, frustration: false,
      network: false, errors: false, console: false, vitals: false },
    // Exercise explicit diagnostic enqueueing, not asynchronous DOM producers.
    outbox: await openOutbox(new IDBFactory()),
    schedule: run => void retries.push(run),
    fetch: async (_url, request) => {
      bodies.push(JSON.parse(String(request.body)));
      return new Response(null, { status: bodies.length < 3 ? 503 : 200 });
    },
  });
  const session = instance.getSessionId();
  enqueueNetwork(network(1, session));
  enqueueError(error(1, session));
  enqueueVital(vital(1, session));
  await instance.flush();
  await retries.shift()!();
  await retries.shift()!();
  expect(bodies.map(b => b.batch_id)).toEqual(Array(3).fill(bodies[0]!.batch_id));
  expect(bodies[2]).toMatchObject({ events: [], network: [network(1, session)], errors: [error(1, session)], vitals: [vital(1, session)] });
  instance.reset();
  const rotated = instance.getSessionId();
  expect(rotated).not.toBe(session);
  enqueueError(error(2, rotated));
  await instance.flush();
  expect(bodies[3]!.errors).toEqual([error(2, rotated)]);
  expect(bodies[3]!.batch_id).not.toBe(bodies[0]!.batch_id);
});
