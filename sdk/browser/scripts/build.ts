import { rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";

const outdir = "dist";
await rm(outdir, { recursive: true, force: true });
const common = { target: "browser" as const, minify: true, outdir };
const esm = await Bun.build({
  ...common,
  entrypoints: ["src/index.ts"],
  format: "esm",
  splitting: true,
  naming: { entry: "turmeric.js", chunk: "chunk-[hash].js" },
});
const iife = await Bun.build({
  ...common,
  entrypoints: ["src/iife.ts", "src/vitals/entry.ts", "src/frustration.ts"],
  format: "iife",
  splitting: true,
  naming: { entry: "[name]-[hash].js", chunk: "shared-[hash].js" },
});
for (const result of [esm, iife]) {
  if (!result.success) {
    for (const log of result.logs) console.error(log);
    process.exit(1);
  }
}

const assets: Record<string, string> = {};
for (const [id, sourceName] of [["vitals", "entry"], ["frustration", "frustration"]] as const) {
  const output = iife.outputs.find(candidate => candidate.path.includes(`/${sourceName}-`));
  if (output === undefined) throw new Error(`missing ${id} asset`);
  assets[id] = basename(output.path);
}
const entry = iife.outputs.find(candidate => candidate.path.includes("/iife-"));
if (entry === undefined) throw new Error("missing injected entry");
const entryName = basename(entry.path);
const outputs = [...new Set([...esm.outputs, ...iife.outputs].map(output => basename(output.path)))].sort();
for (const name of ["turmeric.js", entryName, ...Object.values(assets)]) {
  if (!outputs.includes(name) || (await stat(join(outdir, name))).size === 0) {
    console.error(`dist/${name} is not a current build output`);
    process.exit(1);
  }
}
await writeFile(join(outdir, "manifest.json"), `${JSON.stringify({ entry: entryName, assets, outputs }, null, 2)}\n`);
console.log(`built injected ${entryName}; optional ${Object.values(assets).join(", ")}`);

function basename(path: string): string {
  return path.slice(path.lastIndexOf("/") + 1);
}
