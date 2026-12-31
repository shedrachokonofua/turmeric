import { ASSET_MANIFEST } from "./assets.manifest.ts";

// ESM lazy recorder resolves the gzip worker relative to this module chunk.
export function replayCompressionWorker(): Worker | null {
  const name = ASSET_MANIFEST["replay-gzip"];
  return name ? new Worker(new URL(name, import.meta.url)) : null;
}
