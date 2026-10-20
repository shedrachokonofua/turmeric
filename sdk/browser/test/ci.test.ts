import { describe, expect, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const SDK_COMMAND =
  "cd sdk/browser && bun install --frozen-lockfile && bunx tsc --noEmit && bun test && bun run build && bun run wire:check && bun run size";

async function parseRepoYaml(relative: string): Promise<unknown> {
  const text = await readFile(fileURLToPath(new URL(`../../../${relative}`, import.meta.url)), "utf8");
  return Bun.YAML.parse(text);
}

function commandsOf(script: unknown): string[] {
  return Array.isArray(script) ? script.map(String) : [String(script)];
}

describe("CI runs the SDK checks", () => {
  test("the sdk job's script contains the full SDK command with a frozen lockfile", async () => {
    const ci = (await parseRepoYaml(".gitlab-ci.yml")) as Record<string, { script?: unknown; stage?: string }>;
    const job = ci.sdk;
    expect(job).toBeDefined();
    expect(job!.stage).toBe("test");
    expect(commandsOf(job!.script)).toContain(SDK_COMMAND);
  });

  test("the merge gate runs the same SDK command", async () => {
    const gate = (await parseRepoYaml("colony.gate.yaml")) as { commands: string[] };
    expect(gate.commands).toContain(SDK_COMMAND);
  });
});
