import { writeFile } from "node:fs/promises";
import { OUTPUT_PATH, generateWireTypes } from "./wire-codegen.ts";

await writeFile(OUTPUT_PATH, await generateWireTypes());
