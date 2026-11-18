console.log("bun", Bun.version);
const sample = "4111 1111";
console.log("sticky", /\d(?: \d){2}/y.test("1 1 1"));
const re = new RegExp("\\d(?: \\d){2}", "g");
console.log("ctor", JSON.stringify([...sample.matchAll(re)].map(m => m[0])));
console.log("exec", JSON.stringify(re.exec(sample)));
