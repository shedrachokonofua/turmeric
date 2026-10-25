import { gzipSync } from "node:zlib";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";

interface Manifest {
  entry: string;
  assets: { vitals: string; frustration: string };
  outputs: string[];
}

const root = resolve(import.meta.dir, "..");
const manifest = JSON.parse(readFileSync(resolve(root, "dist/manifest.json"), "utf8")) as Manifest;
const startup = startupClosure(manifest.entry, manifest.outputs);
const lazy = [manifest.assets.vitals, manifest.assets.frustration]
  .flatMap(name => reachable(name, manifest.outputs))
  .filter(name => !startup.includes(name));
const measured = bytes(startup);
const performance = bytes([...new Set(lazy)]);
const capPath = resolve(root, "size-cap.json");

if (process.argv.includes("--update")) {
  const cap = Math.ceil(measured * 1.1);
  const data = {
    measured_gzip_bytes: measured,
    cap_gzip_bytes: cap,
    measured_on: new Date().toISOString().split("T")[0],
    injected_entry: manifest.entry,
    startup,
    performance_gzip_bytes: performance,
  };
  writeFileSync(capPath, `${JSON.stringify(data, null, 2)}\n`);
  console.log(`Updated size-cap.json: injected core=${measured}B, performance=${performance}B, cap=${cap}B`);
  process.exit(0);
}

const capData = JSON.parse(readFileSync(capPath, "utf8")) as { cap_gzip_bytes: number };
console.log(`injected core gzip: ${measured} bytes across ${startup.join(", ")} (cap ${capData.cap_gzip_bytes}); lazy performance ${performance} bytes across ${[...new Set(lazy)].join(", ")}`);
if (measured > capData.cap_gzip_bytes) {
  console.error(`Size cap exceeded: ${measured} > ${capData.cap_gzip_bytes}`);
  process.exit(1);
}

function startupClosure(entry: string, outputs: string[]): string[] {
  return reachable(entry, outputs);
}

function reachable(entry: string, outputs: string[]): string[] {
  const pending = [entry];
  const seen: string[] = [];
  while (pending.length > 0) {
    const name = pending.pop()!;
    if (seen.includes(name)) continue;
    seen.push(name);
    const source = readFileSync(resolve(root, "dist", name), "utf8");
    for (const output of outputs) {
      if (output !== name && source.includes(output)) pending.push(output);
    }
  }
  return seen.sort();
}

function bytes(names: string[]): number {
  return names.reduce((total, name) => total + gzipSync(readFileSync(resolve(root, "dist", name))).length, 0);
}
