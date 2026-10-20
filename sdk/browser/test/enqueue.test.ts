import { beforeEach, describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { enqueue } from "../src/capture.ts";
import { init } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";
import type { Batch } from "../src/wire.gen.ts";

beforeEach(() => {
  localStorage.clear();
});

const INGEST = "https://ingest.example.test";
const TOKEN = "tmt1.payload.signature";

async function decodeGzipBatch(body: BodyInit): Promise<Batch> {
  const bytes = new Uint8Array(await new Response(body).arrayBuffer());
  const text = await new Response(new Response(bytes).body!.pipeThrough(new DecompressionStream("gzip"))).text();
  return JSON.parse(text) as Batch;
}

describe("enqueue named export", () => {
  test("delivers through the pipeline of the instance init configured", async () => {
    const sent: Batch[] = [];
    const turmeric = await init({
      token: TOKEN,
      ingestUrl: INGEST,
      setInterval: () => 0,
      outbox: await openOutbox(new IDBFactory()),
      autocapture: false,
      navigation: false,
      fetch: async (_url, request) => {
        sent.push(await decodeGzipBatch(request.body as BodyInit));
        return new Response(null, { status: 200 });
      },
    });
    enqueue("integration", { source: "test" });
    await turmeric.flush();
    expect(sent.flatMap((b) => b.events).map((e) => [e.event, e.properties])).toEqual([
      ["integration", expect.objectContaining({ source: "test" })],
    ]);
  });
});
