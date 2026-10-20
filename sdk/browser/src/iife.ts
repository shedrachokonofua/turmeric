import { init } from "./index.ts";

// The IIFE build is loaded by a plain script tag, so the API is exposed as a
// window global. The ESM build (src/index.ts) stays free of this side effect.
(window as unknown as { turmeric: typeof init }).turmeric = init;
