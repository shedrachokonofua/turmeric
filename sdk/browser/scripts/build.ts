import { stat } from "node:fs/promises";

const common = { target: "browser" as const, minify: true, outdir: "dist" };

const esm = await Bun.build({
  ...common,
  entrypoints: ["src/index.ts"],
  format: "esm",
  splitting: true,
  naming: { entry: "turmeric.js", chunk: "chunk-[hash].js" },
});
const iife = await Bun.build({ ...common, entrypoints: ["src/iife.ts"], format: "iife", naming: "turmeric.iife.js" });

for (const result of [esm, iife]) {
  if (!result.success) {
    for (const log of result.logs) {
      console.error(log);
    }
    process.exit(1);
  }
}

for (const file of ["dist/turmeric.js", "dist/turmeric.iife.js"]) {
  if ((await stat(file)).size === 0) {
    console.error(`${file} is empty`);
    process.exit(1);
  }
}
console.log("built dist/turmeric.js and dist/turmeric.iife.js");
