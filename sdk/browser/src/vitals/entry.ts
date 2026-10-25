// Dynamic-import target for the core. Re-exporting from a sibling file keeps
// `import("./vitals/entry.ts")` from statically pulling src/vitals.ts into the
// measured bundle: the importer never names the implementation module.
export { installVitals, type VitalsOptions } from "../vitals.ts";
import { installVitals as install } from "../vitals.ts";

Reflect.set(globalThis, Symbol.for("turmeric.asset.vitals"), { installVitals: install });
