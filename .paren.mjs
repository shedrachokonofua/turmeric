import { readFileSync } from "node:fs";

const text = readFileSync("/tmp/g.out", "utf8");
const marker = 'left: "';
const start = text.indexOf(marker);
if (start < 0) {
  console.log(text.slice(0, 400));
  throw new Error("no left");
}
let i = start + marker.length;
let sql = "";
while (i < text.length) {
  const c = text[i];
  if (c === "\\") {
    const n = text[i + 1];
    sql += n === "n" ? "\n" : n;
    i += 2;
    continue;
  }
  if (c === '"') break;
  sql += c;
  i += 1;
}
let depth = 0;
let min = 0;
for (const c of sql) {
  if (c === "(") depth += 1;
  else if (c === ")") {
    depth -= 1;
    if (depth < min) min = depth;
  }
}
console.log("depth", depth, "min", min, "len", sql.length);
const idx = sql.indexOf("WHERE step_seq");
console.log(JSON.stringify(sql.slice(idx - 40, idx + 30)));
