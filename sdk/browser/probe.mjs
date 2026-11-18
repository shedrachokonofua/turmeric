const samples = ["4111 1111", "11 11 1", "1 1 1 1"];
const patterns = [
  "\\d(?: \\d){2}",
  "\\d(?:[ ]\\d){2}",
  "(?:\\d ){2}\\d",
  "\\d(?: [0-9]){2}",
  "\\d(?: \\d){1,2}",
];
for (const source of patterns) {
  const re = new RegExp(source, "g");
  console.log(source, samples.map(s => JSON.stringify([...s.matchAll(re)].map(m => m[0]))).join(" | "));
}
