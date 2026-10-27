import { compile } from "json-schema-to-typescript";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

export const SCHEMA_PATH = fileURLToPath(new URL("../../../spec/wire.schema.json", import.meta.url));
export const OUTPUT_PATH = fileURLToPath(new URL("../src/wire.gen.ts", import.meta.url));

export async function generateWireTypes(): Promise<string> {
  const schema = JSON.parse(await readFile(SCHEMA_PATH, "utf8"));
  return compile(schema, "Batch", {
    unreachableDefinitions: true,
    bannerComment: "/* Generated from spec/wire.schema.json by scripts/wire-gen.ts. Do not edit. */",
  });
}
