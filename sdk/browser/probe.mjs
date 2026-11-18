import { redactText } from "./src/redact.ts";
const body = "a".repeat(150 * 1024);
const rules: Array<[string, RegExp]> = [
  ["email", /(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g],
  ["encoded", /[A-Za-z0-9._%+-]+%40[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g],
  ["jwt", /eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g],
  ["card", /\b\d{13,}\b/g],
  ["digits", /\d{9,}/g],
  ["json", /("(?:[^"\\]|\\.)*")(\s*:\s*)"(?:[^"\\]|\\.)*"/g],
];
for (const [name, re] of rules) {
  const started = Date.now();
  body.replace(re, "x");
  console.log(name, Date.now() - started, "ms");
}
const started = Date.now();
redactText(body);
console.log("all", Date.now() - started, "ms");
