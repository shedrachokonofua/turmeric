export type AssetId = "vitals" | "frustration" | "recorder";

// ESM consumers retain native, statically analyzable lazy imports. The classic
// build substitutes load.classic.ts; it never emits module imports.
export function loadAsset(id: AssetId): Promise<unknown> {
  if (id === "recorder") return import("./recorder.ts");
  return id === "vitals" ? import("./vitals/entry.ts") : import("./frustration.ts");
}
