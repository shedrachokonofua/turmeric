import { expect, test } from "bun:test";
import { cp, mkdtemp, readFile, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createHash } from "node:crypto";

test("repeated and changed graphs leave only current manifest assets in embed directory", async () => {
  const root = await mkdtemp(join(tmpdir(), "turmeric-build-"));
  const sdk = resolve(import.meta.dir, "..");
  try {
    await cp(join(sdk, "src"), join(root, "src"), { recursive: true });
    await cp(join(sdk, "scripts"), join(root, "scripts"), { recursive: true });
    await symlink(join(sdk, "node_modules"), join(root, "node_modules"));
    const run = async () => {
      const child = Bun.spawn([process.execPath, "run", "scripts/build.ts"], { cwd: root, stdout: "pipe", stderr: "pipe" });
      const code = await child.exited;
      if (code !== 0) throw new Error(await new Response(child.stderr).text());
      const manifest = JSON.parse(await readFile(join(root, "dist/manifest.json"), "utf8"));
      expect((await readdir(join(root, "dist/classic"))).sort()).toEqual([...manifest.outputs, "manifest.json"].sort());
      for (const name of manifest.outputs) {
        const bytes = await readFile(join(root, "dist/classic", name));
        expect(`${createHash("sha256").update(bytes).digest("hex").slice(0, 16)}.js`).toBe(name);
      }
      return manifest;
    };
    const before = await run();
    await writeFile(join(root, "dist/stale.js"), "stale");
    await writeFile(join(root, "dist/classic/stale.js"), "stale");
    expect(await run()).toEqual(before);
    expect(await readdir(join(root, "dist"))).not.toContain("stale.js");
    // Change both static ESM topology and the classic leaf address.
    await writeFile(join(root, "src/build-extra.ts"), 'console.info("changed-graph");');
    const leaf = join(root, "src/vitals/entry.ts");
    await writeFile(leaf, `import "../build-extra.ts";\n${await readFile(leaf, "utf8")}`);
    const after = await run();
    expect(after.entry).not.toBe(before.entry);
    expect(after.assets.vitals).not.toBe(before.assets.vitals);
    const files = await readdir(join(root, "dist"));
    expect(files).not.toContain(before.entry);
    expect(files).not.toContain(before.assets.vitals);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30000);
