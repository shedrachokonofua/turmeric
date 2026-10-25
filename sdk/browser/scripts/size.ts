import { resolve } from "node:path";
import { sdkBudget } from "./budget.ts";

const report = sdkBudget(resolve(import.meta.dir, "../dist"));
console.log(JSON.stringify(report, null, 2));
if (report.violations.length) throw new Error(report.violations.join("\n"));
