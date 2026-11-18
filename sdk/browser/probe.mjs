const re = () => new RegExp("\\d(?: \\d){2}", "g");
for (const sample of ["1 1 1", "11 1 1", "11 11 1", "111 1 1", "1111 1 1", "1111 1111", "1 1 11", "1 1 111"]) {
  console.log(JSON.stringify(sample), JSON.stringify([...sample.matchAll(re())].map(m => m[0])));
}
