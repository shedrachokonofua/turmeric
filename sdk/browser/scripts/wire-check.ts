import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { OUTPUT_PATH, generateWireTypes } from "./wire-codegen.ts";

const fresh = await generateWireTypes();
const dir = await mkdtemp(join(tmpdir(), "turmeric-wire-"));
const tmp = join(dir, "wire.gen.ts");
try {
  await writeFile(tmp, fresh);
  const committed = await readFile(OUTPUT_PATH, "utf8");
  const generated = await readFile(tmp, "utf8");
  if (committed !== generated) {
    console.error("src/wire.gen.ts is out of date with spec/wire.schema.json; run `bun run wire:gen`.");
    process.exit(1);
  }
  console.log("wire types match spec/wire.schema.json");
} finally {
  await rm(dir, { recursive: true, force: true });
}
