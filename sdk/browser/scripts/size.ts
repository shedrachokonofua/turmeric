import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { gzipSync } from "node:zlib";

const distPath = resolve(import.meta.dir, "../dist/turmeric.js");
const capPath = resolve(import.meta.dir, "../size-cap.json");

const content = readFileSync(distPath);
const gzipped = gzipSync(content);
const measured = gzipped.length;

if (process.argv.includes("--update")) {
  const cap = Math.ceil(measured * 1.1);
  const today = new Date().toISOString().split("T")[0];
  const data = {
    measured_gzip_bytes: measured,
    cap_gzip_bytes: cap,
    measured_on: today,
  };
  writeFileSync(capPath, JSON.stringify(data, null, 2) + "\n");
  console.log(`Updated size-cap.json: measured=${measured}B, cap=${cap}B on ${today}`);
  process.exit(0);
}

let capData: { measured_gzip_bytes: number; cap_gzip_bytes: number; measured_on: string };
try {
  capData = JSON.parse(readFileSync(capPath, "utf8"));
} catch (err) {
  console.error(`Failed to read ${capPath}:`, err);
  process.exit(1);
}

console.log(
  `dist/turmeric.js gzip size: ${measured} bytes (cap: ${capData.cap_gzip_bytes} bytes, recorded: ${capData.measured_gzip_bytes} bytes on ${capData.measured_on})`,
);

if (measured > capData.cap_gzip_bytes) {
  console.error(
    `Size cap exceeded! Measured gzip size ${measured} bytes exceeds cap of ${capData.cap_gzip_bytes} bytes`,
  );
  process.exit(1);
}
