import { redactText } from "./src/redact.ts";
const samples = ["4111 1111 1111 1111", "4111 1111 1111 1111 12/25", "123 4111 1111 1111 1111"];
for (const sample of samples) console.log(JSON.stringify(sample), "->", JSON.stringify(redactText(sample)));
