export type AssetId = "vitals" | "frustration";

// ESM consumers retain native, statically analyzable lazy imports. The classic
// build substitutes load.classic.ts; it never emits module imports.
export function loadAsset(id: AssetId): Promise<unknown> {
  return id === "vitals" ? import("./vitals/entry.ts") : import("./frustration.ts");
}
