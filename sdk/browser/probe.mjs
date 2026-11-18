const sample = "4111 1111";
const patterns = [/\d \d/g, /\d(?: \d)/g, /\d(?: \d){1}/g, /\d(?: \d){2}/g, /\d(?: \d){3}/g, /(?:\d ){3}\d/g];
for (const re of patterns) console.log(String(re), JSON.stringify([...sample.matchAll(re)].map(m => m[0])));
