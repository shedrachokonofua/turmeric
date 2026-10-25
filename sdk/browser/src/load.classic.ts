import { ASSET_MANIFEST } from "./assets.manifest.ts";
import type { AssetId } from "./load.ts";

// Capture while the entry executes: currentScript is null after async init.
const owner = document.currentScript as HTMLScriptElement | null;
const base = owner?.src;
const nonce = owner?.nonce;
const loaded = new Map<AssetId, Promise<unknown>>();

export function loadAsset(id: AssetId): Promise<unknown> {
  const existing = loaded.get(id);
  if (existing !== undefined) return existing;
  const pending = new Promise<unknown>((resolve, reject) => {
    const name = ASSET_MANIFEST[id];
    if (!base || !name) { reject(new Error(`turmeric: ${id} unavailable`)); return; }
    const script = document.createElement("script");
    script.async = true;
    script.src = new URL(name, base).href;
    script.crossOrigin = "anonymous";
    if (nonce) script.nonce = nonce;
    script.onload = () => {
      const installed: unknown = Reflect.get(globalThis, Symbol.for(`turmeric.asset.${id}`));
      if (installed === undefined) reject(new Error(`turmeric: ${id} did not install`));
      else resolve(installed);
    };
    script.onerror = () => { script.remove(); reject(new Error(`turmeric: ${id} failed`)); };
    (document.head ?? document.documentElement).append(script);
  }).catch((error: unknown) => { loaded.delete(id); throw error; });
  loaded.set(id, pending);
  return pending;
}

export function replayCompressionWorker(): Worker | null {
  const name = ASSET_MANIFEST["replay-gzip"];
  if (!base || !name) return null;
  return new Worker(new URL(name, base));
}
