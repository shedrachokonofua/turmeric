import { readFileSync, readdirSync } from "node:fs";
import { resolve } from "node:path";
import { measure } from "./graph.ts";

const root = resolve(import.meta.dir, "..");
const dist = resolve(root, "dist");
const manifest = JSON.parse(readFileSync(resolve(dist, "manifest.json"), "utf8")) as {
  entry: string; assets: Record<string, string>; outputs: string[];
};
const esmRecorder = readdirSync(dist).filter(name => name.startsWith("chunk-") && name.endsWith(".js") &&
  readFileSync(resolve(dist, name), "utf8").includes("turmeric.asset.recorder"));
if (esmRecorder.length !== 1) throw new Error("expected one ESM recorder leaf");
const measurements = {
  injected: measure(dist, [manifest.entry], [manifest.assets.vitals!, manifest.assets.frustration!], [manifest.assets.recorder!]),
  esm: measure(dist, ["turmeric.js"], [], esmRecorder),
};
const caps = JSON.parse(readFileSync(resolve(root, "size-cap.json"), "utf8")) as {
  cap_gzip_bytes: number; esm_cap_gzip_bytes: number; recorder_cap_gzip_bytes: number;
};
for (const result of Object.values(measurements)) {
  if (result.recorder_gzip_bytes > caps.recorder_cap_gzip_bytes || !Number.isFinite(caps.recorder_cap_gzip_bytes)) {
    throw new Error(`recorder cap exceeded or missing: ${result.recorder_gzip_bytes}`);
  }
}
for (const [kind, result] of Object.entries(measurements)) {
  const cap = kind === "injected" ? caps.cap_gzip_bytes : caps.esm_cap_gzip_bytes;
  console.log(`${kind}: ${JSON.stringify(result)}; startup cap=${cap}`);
  if (!Number.isFinite(cap) || result.startup_gzip_bytes > cap) {
    console.error(`${kind} startup cap exceeded or missing: ${result.startup_gzip_bytes} > ${cap}`);
    process.exitCode = 1;
  }
}
