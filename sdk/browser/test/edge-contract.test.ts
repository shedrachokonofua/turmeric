import { describe, expect, test } from "bun:test";
import Ajv2020 from "ajv/dist/2020";
import addFormats from "ajv-formats";
import { readFile } from "node:fs/promises";

async function load(name: string) {
  return JSON.parse(await readFile(new URL(`../../../spec/${name}.json`, import.meta.url), "utf8"));
}

for (const name of ["edge-config", "sdk-config"]) {
  describe(`${name} producer contract`, () => {
    test("example validates and all producer objects reject extra fields", async () => {
      const ajv = new Ajv2020({ strict: true, allErrors: true });
      addFormats(ajv);
      const validate = ajv.compile(await load(`${name}.schema`));
      const example = await load(`examples/${name}`);
      expect(validate(example)).toBe(true);
      expect(validate.errors ?? []).toEqual([]);

      function checkObjects(value: unknown, path: string[]) {
        if (value === null || typeof value !== "object" || Array.isArray(value)) return;
        const changed = structuredClone(example);
        let target = changed;
        for (const key of path) target = target[key];
        target.unexpected_producer_field = true;
        expect(validate(changed)).toBe(false);
        for (const [key, child] of Object.entries(value)) checkObjects(child, [...path, key]);
      }
      checkObjects(example, []);
      for (const key of Object.keys(example)) {
        const missing = structuredClone(example);
        delete missing[key];
        expect(validate(missing)).toBe(false);
      }
      expect(validate({ ...example, v: 2 })).toBe(false);
    });
  });
}

test("edge asset absence and SDK configuration bounds", async () => {
  const ajv = new Ajv2020({ strict: true });
  addFormats(ajv);
  const edge = ajv.compile(await load("edge-config.schema"));
  const sdk = ajv.compile(await load("sdk-config.schema"));
  const edgeExample = await load("examples/edge-config");
  const sdkExample = await load("examples/sdk-config");
  expect(edge({ ...edgeExample, sdk: null })).toBe(true);
  expect(edge({ ...edgeExample, consent: { mode: "opt_out" } })).toBe(false);
  expect(edge({ ...edgeExample, sdk: { ...edgeExample.sdk, path: "https://external.test/sdk.js" } })).toBe(false);
  expect(sdk({ ...sdkExample, renew_url: null })).toBe(false);
  for (const invalid of [{ sample_rate: -0.1 }, { sample_rate: 1.1 }, { flush_interval_ms: 99 }, { version: 4294967296 }]) {
    expect(sdk({ ...sdkExample, remote_config: { ...sdkExample.remote_config, ...invalid } })).toBe(false);
  }
});
