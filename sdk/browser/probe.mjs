const sample = "4111 1111";
console.log("codes", [...sample].map(c => c.codePointAt(0)));
console.log("space", / /.test(sample), "digitspace", /\d \d/.test(sample), "boundary", /\b\d/.test(sample));
const trials = [
  [/\b\d(?: \d){3}\b/g, "4111 1111"],
  [/\d(?: \d){3}/g, "4111 1111"],
  [/\d(?:[ ]\d){3}/g, "4111 1111"],
  [/\d(?:[ \t+-]\d){3}/g, "4111 1111"],
  [/\d(?:[ +\t-]\d){3}/g, "4111+1111"],
];
for (const [re, s] of trials) console.log(String(re), JSON.stringify([...s.matchAll(re)].map(m => m[0])));
