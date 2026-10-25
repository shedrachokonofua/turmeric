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

export function measure(root: string, startupEntries: string[], optionalEntries: string[], recorderEntries: string[] = [], workerEntries: string[] = []) {
  const startup = graph(root, startupEntries);
  for (const name of recorderEntries) if (startup.has(name)) throw new Error(`recorder in core graph: ${name}`);
  const recorder = new Set([...graph(root, [...recorderEntries, ...workerEntries])].filter(name => !startup.has(name)));
  for (const name of startup) {
    if (readFileSync(resolve(root, name), "utf8").includes("takeFullSnapshot")) throw new Error(`rrweb in core graph: ${name}`);
  }
  const performance = graph(root, [...startupEntries, ...optionalEntries], true);
  const bytes = (names: Set<string>, gzip = true) => [...names].reduce((sum, name) => {
    const raw = readFileSync(resolve(root, name));
    return sum + (gzip ? gzipSync(raw).length : raw.length);
  }, 0);
  return {
    startup: [...startup].sort(), startup_gzip_bytes: bytes(startup),
    lazy: [...performance].filter(name => !startup.has(name) && !recorder.has(name)).sort(),
    performance_gzip_bytes: bytes(new Set([...performance].filter(name => !startup.has(name) && !recorder.has(name)))),
    recorder: [...recorder].sort(),
    recorder_raw_bytes: bytes(recorder, false), recorder_gzip_bytes: bytes(recorder),
  };
}
