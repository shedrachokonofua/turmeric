import { execFileSync } from "node:child_process";
import { IDBFactory } from "fake-indexeddb";
import { createReplayDelivery } from "../src/replay-delivery.ts";
import { openReplayOutbox } from "../src/replay-outbox.ts";
import { createTokens } from "../src/token.ts";
import { strict as assert } from "node:assert";

// Requires the e2e ingest/API fixture and its real NATS/object storage services.
const binary = process.env.TURMERIC_BIN!;
const session = crypto.randomUUID();
const token = execFileSync(binary, ["--config", "../../e2e/turmeric.e2e.toml", "token", "mint",
  "--origin", "http://127.0.0.1:4173", "--session-id", session], { encoding: "utf8" }).trim();
const outbox = await openReplayOutbox("live-e2e", new IDBFactory());
const retries: Array<() => Promise<void>> = [];
const identities: Array<{ chunk_id: string; seq: number }> = [];
const statuses: number[] = [];
let loseAck = true;
const delivery = createReplayDelivery({ outbox, tokens: createTokens({ initial: token, schedule: () => {} }),
  ingestUrl: "http://127.0.0.1:8081", origin: "http://127.0.0.1:4173", worker: () => null,
  schedule: run => { retries.push(run); },
  fetch: async (url, init) => {
    const json = typeof init.body === "string" ? init.body : await new Response(new Blob([init.body as ArrayBuffer]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
    const chunk = JSON.parse(json);
    identities.push({ chunk_id: chunk.chunk_id, seq: chunk.seq });
    const response = await fetch(url, { ...init, headers: { ...init.headers, Origin: "http://127.0.0.1:4173" } });
    statuses.push(response.status);
    if (loseAck && response.status === 200) { loseAck = false; return new Response(null, { status: 503 }); }
    return response;
  } });
await delivery.beginSession(session);
await delivery.append({ type: 2, timestamp: Date.now(), data: { text: "live smoke" } });
await delivery.flush();
assert.equal((await outbox.pending()).length, 1);
await retries.shift()!();
assert.deepEqual(identities[0], identities[1]);
assert.equal((await outbox.pending()).length, 0);
const shredded = await fetch(`http://127.0.0.1:8082/api/v1/projects/e2e/sessions/${session}/replay`, {
  method: "DELETE", headers: { Authorization: "Bearer e2e-api-token" },
});
assert.equal(shredded.status, 204);
await delivery.append({ type: 2, timestamp: Date.now(), data: { text: "late" } });
await delivery.flush();
assert.equal(statuses.at(-1), 410);
assert.equal((await outbox.pending()).length, 0);
assert.equal(await outbox.allocate(session), null);
console.log(JSON.stringify({ statuses, identities, pending: 0, terminal: "shredded" }));
