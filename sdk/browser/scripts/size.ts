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
// The classic build enforces one standalone output per bundle. Catalog URL
// strings in the entry name optional loads, not eager JavaScript imports.
const startup = [manifest.entry];
const lazy = [...new Set(Object.values(manifest.assets))].filter(name => !startup.includes(name));
const measured = bytes(startup);
const performance = bytes(lazy);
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
console.log(`injected core gzip: ${measured} bytes across ${startup.join(", ")} (cap ${capData.cap_gzip_bytes}); lazy performance ${performance} bytes across ${lazy.join(", ")}`);
if (measured > capData.cap_gzip_bytes) {
  console.error(`Size cap exceeded: ${measured} > ${capData.cap_gzip_bytes}`);
  process.exit(1);
}

function bytes(names: string[]): number {
  return names.reduce((total, name) => total + gzipSync(readFileSync(resolve(root, "dist", name))).length, 0);
}
