import { expect, test } from "bun:test";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { measure } from "../scripts/graph.ts";

test("startup includes side effects and transitive imports once; lazy excludes shared startup", () => {
  const root = mkdtempSync(join(tmpdir(), "turmeric-graph-"));
  const files: Record<string, string> = {
    "entry.js": 'import "./mandatory.js"; export { x } from "./shared.js"; import("./lazy.js");',
    "mandatory.js": 'import "./shared.js";',
    "shared.js": 'export const x = 1;',
    "lazy.js": 'import "./shared.js"; import("./transitive.js");',
    "transitive.js": 'console.log("optional");',
  };
  try {
    for (const [name, source] of Object.entries(files)) writeFileSync(join(root, name), source);
    const result = measure(root, ["entry.js", "mandatory.js"], []);
    expect(result.startup).toEqual(["entry.js", "mandatory.js", "shared.js"]);
    expect(result.lazy).toEqual(["lazy.js", "transitive.js"]);
    expect(result.startup_gzip_bytes).toBe(["entry.js", "mandatory.js", "shared.js"].reduce((n, name) => n + gzipSync(files[name]!).length, 0));
  } finally { rmSync(root, { recursive: true, force: true }); }
});
