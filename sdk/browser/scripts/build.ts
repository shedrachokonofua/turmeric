import type { BuildOutput } from "bun";
import { rm, writeFile } from "node:fs/promises";
import { createHash } from "node:crypto";
import { join } from "node:path";

const outdir = "dist";
await rm(outdir, { recursive: true, force: true });
const common = { target: "browser" as const, minify: true };
const assets: Record<string, string> = {};
const outputs: string[] = [];

// Independent classic bundles have no runtime imports or shared-chunk URLs.
// Build leaves first, then embed their final content addresses into the entry.
for (const [id, source] of [["replay-gzip", "src/replay-gzip-worker.ts"], ["recorder", "src/recorder.ts"], ["vitals", "src/vitals/entry.ts"], ["frustration", "src/frustration.ts"]] as const) {
  const result = await Bun.build({ ...common, entrypoints: [source], format: "iife",
    plugins: [{ name: "leaf-assets", setup(build) {
      build.onLoad({ filter: /assets\.manifest\.ts$/ }, () => ({
        contents: `export const ASSET_MANIFEST: Record<string, string> = ${JSON.stringify(assets)};`, loader: "ts",
      }));
      build.onResolve({ filter: /^\.\/load\.ts$/ }, () => ({ path: join(process.cwd(), "src/load.classic.ts") }));
    } }],
  });
  assets[id] = await publish(result);
}
const result = await Bun.build({
  ...common,
  entrypoints: ["src/iife.ts"],
  format: "iife",
  plugins: [{ name: "classic-assets", setup(build) {
    build.onLoad({ filter: /assets\.manifest\.ts$/ }, () => ({
      contents: `export const ASSET_MANIFEST: Record<string, string> = ${JSON.stringify(assets)};`, loader: "ts",
    }));
    build.onResolve({ filter: /^\.\/load\.ts$/ }, () => ({ path: join(process.cwd(), "src/load.classic.ts") }));
  } }],
});
const entry = await publish(result);
// Keep the historical manually included classic entry, byte-identical to the
// injected entry; only SHA-named outputs belong in the ingest catalog.
await Bun.write(join(outdir, "turmeric.iife.js"), await Bun.file(join(outdir, entry)).arrayBuffer());
const esm = await Bun.build({
  ...common, outdir, entrypoints: ["src/index.ts"], format: "esm", splitting: true,
  naming: { entry: "turmeric.js", chunk: "chunk-[hash].js" },
  plugins: [{ name: "worker-manifest", setup(build) {
    build.onLoad({ filter: /assets\.manifest\.ts$/ }, () => ({
      contents: `export const ASSET_MANIFEST: Record<string, string> = ${JSON.stringify(assets)};`, loader: "ts",
    }));
  } }],
});
if (!esm.success) throw new AggregateError(esm.logs, "ESM build failed");
await writeFile(join(outdir, "manifest.json"), `${JSON.stringify({ entry, assets, outputs }, null, 2)}\n`);
await Bun.write(join(outdir, "classic/manifest.json"), await Bun.file(join(outdir, "manifest.json")).arrayBuffer());
for (const name of outputs) await Bun.write(join(outdir, "classic", name), await Bun.file(join(outdir, name)).arrayBuffer());
console.log(`built injected ${entry}; optional ${Object.values(assets).join(", ")}`);

async function publish(result: BuildOutput): Promise<string> {
  if (!result.success) throw new AggregateError(result.logs, "classic build failed");
  if (result.outputs.length !== 1) throw new Error("classic assets must be standalone");
  const bytes = await result.outputs[0]!.arrayBuffer();
  const name = `${createHash("sha256").update(new Uint8Array(bytes)).digest("hex").slice(0, 16)}.js`;
  await Bun.write(join(outdir, name), bytes);
  outputs.push(name);
  return name;
}
