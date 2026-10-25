import { readFileSync, readdirSync } from "node:fs";
import { resolve } from "node:path";
import { measure } from "./graph.ts";

export interface SdkBudgetReport {
  manifest: { entry: string; assets: Record<string, string>; outputs: string[] };
  caps: { cap_gzip_bytes: number; esm_cap_gzip_bytes: number; recorder_cap_gzip_bytes: number };
  measurements: Record<"injected" | "esm", {
    startup: string[]; startup_gzip_bytes: number;
    lazy: string[]; performance_gzip_bytes: number;
    recorder: string[]; recorder_raw_bytes: number; recorder_gzip_bytes: number;
  }>;
  violations: string[];
}

export function sdkBudget(dist: string): SdkBudgetReport {
  const manifest = JSON.parse(readFileSync(resolve(dist, "manifest.json"), "utf8")) as {
    entry: string; assets: Record<string, string>; outputs: string[];
  };
  const esmRecorder = readdirSync(dist).filter(name => name.startsWith("chunk-") && name.endsWith(".js") &&
    readFileSync(resolve(dist, name), "utf8").includes("turmeric.asset.recorder"));
  if (esmRecorder.length !== 1) throw new Error("expected one ESM recorder leaf");
  const worker = [manifest.assets["replay-gzip"]!];
  const measurements = {
    injected: measure(dist, [manifest.entry], [manifest.assets.vitals!, manifest.assets.frustration!], [manifest.assets.recorder!], worker),
    esm: measure(dist, ["turmeric.js"], [], esmRecorder, worker),
  };
  const caps = JSON.parse(readFileSync(resolve(dist, "../size-cap.json"), "utf8")) as {
    cap_gzip_bytes: number; esm_cap_gzip_bytes: number; recorder_cap_gzip_bytes: number;
  };
  const violations: string[] = [];
  for (const [kind, result] of Object.entries(measurements)) {
    const startupCap = kind === "injected" ? caps.cap_gzip_bytes : caps.esm_cap_gzip_bytes;
    for (const [label, actual, cap] of [["startup", result.startup_gzip_bytes, startupCap],
      ["recorder plus worker", result.recorder_gzip_bytes, caps.recorder_cap_gzip_bytes]] as const) {
      if (!Number.isFinite(cap) || actual > cap) violations.push(`${kind} ${label}: ${actual} > ${cap}`);
    }
  }
  return { manifest, caps, measurements, violations };
}
