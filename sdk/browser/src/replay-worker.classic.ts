import { ASSET_MANIFEST } from "./assets.manifest.ts";

// Capture while the classic recorder leaf executes: currentScript is null after async init.
const base = (document.currentScript as HTMLScriptElement | null)?.src;

export function replayCompressionWorker(): Worker | null {
  const name = ASSET_MANIFEST["replay-gzip"];
  return base && name ? new Worker(new URL(name, base)) : null;
}
