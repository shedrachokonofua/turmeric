import { readFileSync } from "node:fs";
import { resolve, relative } from "node:path";
import { gzipSync } from "node:zlib";

const scanner = new Bun.Transpiler({ loader: "js" });

/** Traverse emitted JavaScript, not source modules or catalog URL strings. */
export function graph(root: string, entries: string[], dynamic = false): Set<string> {
  const seen = new Set<string>();
  function visit(name: string) {
    const path = resolve(root, name);
    const key = relative(root, path);
    if (key.startsWith("..") || key.startsWith("/")) throw new Error(`asset outside dist: ${name}`);
    if (seen.has(key)) return;
    seen.add(key);
    for (const imported of scanner.scanImports(readFileSync(path, "utf8"))) {
      if (!dynamic && imported.kind === "dynamic-import") continue;
      if (!imported.path.startsWith(".")) throw new Error(`unbundled dependency: ${imported.path}`);
      visit(relative(root, resolve(path, "..", imported.path)));
    }
  }
  entries.forEach(visit);
  return seen;
}

export function measure(root: string, startupEntries: string[], optionalEntries: string[]) {
  const startup = graph(root, startupEntries);
  const reachable = graph(root, [...startupEntries, ...optionalEntries], true);
  const lazy = new Set([...reachable].filter(name => !startup.has(name)));
  const bytes = (names: Set<string>) => [...names].reduce((sum, name) =>
    sum + gzipSync(readFileSync(resolve(root, name))).length, 0);
  return {
    startup: [...startup].sort(), startup_gzip_bytes: bytes(startup),
    lazy: [...lazy].sort(), performance_gzip_bytes: bytes(lazy),
  };
}
