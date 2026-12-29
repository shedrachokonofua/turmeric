import { expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { createReplayDelivery } from "../src/replay-delivery.ts";
import { openReplayOutbox } from "../src/replay-outbox.ts";
import type { Tokens } from "../src/token.ts";

test("renewal uses the chunk session and preserves its identity", async () => {
  const calls: string[] = [];
  const bodies: string[] = [];
  let invalidated = false;
  const tokens: Tokens = {
    current: () => null, setSession: () => {}, cachedFor: () => null,
    forSession: async id => { calls.push(id); return invalidated ? "renewed" : "old"; },
    invalidate: id => { expect(id).toBe("recorded-session"); invalidated = true; },
  };
  const outbox = await openReplayOutbox("p", new IDBFactory());
  const delivery = createReplayDelivery({ outbox, tokens, ingestUrl: "https://ingest.test", worker: () => null,
    fetch: async (url, init) => {
      bodies.push(await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text());
      return url.includes("t=old") ? Response.json({ error: "expired" }, { status: 401 }) : new Response(null, { status: 200 });
    } });
  await delivery.beginSession("recorded-session");
  await delivery.append({ type: 2, timestamp: Date.now(), data: {} });
  await delivery.flush();
  expect(calls).toEqual(["recorded-session", "recorded-session"]);
  const [first, second] = bodies.map((body) => JSON.parse(body));
  expect(second).toEqual({ ...first, sent_at: expect.any(String) });
  expect(await outbox.pending()).toEqual([]);
});
