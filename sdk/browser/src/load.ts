import { ASSET_MANIFEST } from "./assets.manifest.ts";

export type AssetId = "vitals" | "frustration";

const loaded = new Map<AssetId, Promise<unknown>>();

/**
 * Loads one optional classic chunk relative to the SDK script, never relative
 * to the document URL or base element. A missing or failed chunk rejects;
 * callers keep core capture running.
 *
 * The build rewrites ASSET_MANIFEST into content-addressed filenames. Source
 * tests and the ESM bundle address chunks by their stable module URL.
 */
export function loadAsset(id: AssetId, nonce?: string | null): Promise<unknown> {
  const existing = loaded.get(id);
  if (existing !== undefined) return existing;
  const created = loadOnce(id, nonce).catch((error: unknown) => {
    loaded.delete(id);
    throw error;
  });
  loaded.set(id, created);
  return created;
}

async function loadOnce(id: AssetId, nonce?: string | null): Promise<unknown> {
  const mapped = ASSET_MANIFEST[id];
  if (mapped === undefined) return import(`./${id === "vitals" ? "vitals/entry.ts" : "frustration.ts"}`);
  if (typeof document === "undefined") throw new Error(`turmeric: ${id} unavailable`);
  const owner = document.querySelector('script[data-turmeric="v1"][src]');
  const ownerSrc = owner?.getAttribute("src");
  if (ownerSrc === null || ownerSrc === undefined || ownerSrc === "") throw new Error("turmeric: SDK script location unavailable");
  const url = new URL(mapped, new URL(ownerSrc, document.location.href)).href;
  await injectScript(url, nonce ?? owner?.getAttribute("nonce"));
  const installed = Reflect.get(globalThis, Symbol.for(`turmeric.asset.${id}`));
  if (installed === undefined) throw new Error(`turmeric: ${id} did not install`);
  return installed;
}

function injectScript(url: string, nonce: string | null | undefined): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const script = document.createElement("script");
  script.async = true;
  script.src = url;
  script.crossOrigin = "anonymous";
  if (nonce !== null && nonce !== undefined && nonce !== "") script.nonce = nonce;
  script.onload = () => resolve();
  script.onerror = () => {
    script.remove();
    reject(new Error(`turmeric: failed to load ${url}`));
  };
  (document.head ?? document.documentElement).append(script);
  return promise;
}
