import { describe, expect, test } from "bun:test";
import Ajv2020 from "ajv/dist/2020";
import addFormats from "ajv-formats";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { IDBFactory } from "fake-indexeddb";
import { init } from "../src/index.ts";
import { openOutbox } from "../src/outbox.ts";
import type { Batch } from "../src/wire.gen.ts";

const SCHEMA_PATH = fileURLToPath(new URL("../../../spec/wire.schema.json", import.meta.url));

async function loadValidator() {
  const schema = JSON.parse(await readFile(SCHEMA_PATH, "utf8"));
  const ajv = new Ajv2020({ strict: true, allErrors: true });
  addFormats(ajv);
  ajv.addFormat("uint8", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 255 });
  ajv.addFormat("uint16", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 0xffff });
  ajv.addFormat("uint32", { type: "number", validate: (n: number) => Number.isInteger(n) && n >= 0 && n <= 0xffffffff });
  ajv.addFormat("uint64", { type: "number", validate: (n: number) => Number.isSafeInteger(n) && n >= 0 });
  return ajv.compile(schema);
}

describe("SDK-built batches conform to spec/wire.schema.json", () => {
  test("a batch built from captured events validates against the Batch schema", async () => {
    const validate = await loadValidator();
    const sent: Batch[] = [];
    const turmeric = await init({
      token: "tmt1.payload.signature",
      ingestUrl: "https://ingest.example.test",
      setInterval: () => 0,
      outbox: await openOutbox(new IDBFactory()),
      gzip: false,
      fetch: async (_url, init) => {
        sent.push(JSON.parse(String(init.body)) as Batch);
        return new Response(null, { status: 200 });
      },
    });
    turmeric.capture("click", { $el_text: "Buy" });
    await turmeric.flush();

    expect(sent).toHaveLength(1);
    const valid = validate(sent[0]);
    expect(validate.errors ?? []).toEqual([]);
    expect(valid).toBe(true);
  });

  test("a batch with attempt 0 is rejected by the schema's uint32 minimum", async () => {
    const validate = await loadValidator();
    const invalid = { batch_id: "6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14", sent_at: "t", attempt: 0, sdk: { name: "n", version: "v" }, events: [] };
    expect(validate(invalid)).toBe(false);
    expect(validate.errors?.map((e) => e.message)).toEqual(["must be >= 1"]);
  });
});
