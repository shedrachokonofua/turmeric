import { describe, expect, test } from "bun:test";
import { IDBFactory } from "fake-indexeddb";
import { MAX_AGE_MS, MAX_BATCHES, openOutbox } from "../src/outbox.ts";
import type { Batch } from "../src/wire.gen.ts";

const T0 = Date.UTC(2026, 9, 20, 12, 0, 0);
const HOUR = 60 * 60 * 1000;

function batch(id: string, attempt = 1): Batch {
  return {
    batch_id: id,
    sent_at: new Date(T0).toISOString(),
    attempt,
    sdk: { name: "@turmeric/browser", version: "0.1.0" },
    events: [],
  };
}

describe("outbox persistence", () => {
  test("a saved batch is still pending after the database is reopened", async () => {
    const factory = new IDBFactory();
    const first = await openOutbox(factory);
    await first.save(batch("b1"), T0);

    const reopened = await openOutbox(factory);
    expect(await reopened.pending(T0 + 1)).toEqual([batch("b1")]);
  });

  test("pending returns batches oldest first", async () => {
    const outbox = await openOutbox(new IDBFactory());
    await outbox.save(batch("second"), T0 + 1);
    await outbox.save(batch("first"), T0);
    expect((await outbox.pending(T0 + 2)).map((b) => b.batch_id)).toEqual(["first", "second"]);
  });

  test("remove deletes the batch so it is no longer pending", async () => {
    const outbox = await openOutbox(new IDBFactory());
    await outbox.save(batch("b1"), T0);
    await outbox.remove("b1");
    expect(await outbox.pending(T0)).toEqual([]);
  });

  test("saving the same batch_id again stores the new attempt and keeps its creation time", async () => {
    const outbox = await openOutbox(new IDBFactory());
    await outbox.save(batch("b1", 1), T0);
    await outbox.save(batch("b1", 2), T0 + 23 * HOUR);

    const pending = await outbox.pending(T0 + 23 * HOUR + 1);
    expect(pending).toEqual([batch("b1", 2)]);
    expect(await outbox.pending(T0 + 25 * HOUR)).toEqual([]);
  });
});

describe("scoped outbox", () => {
  test("a scoped outbox sees only the batches saved under its own key", async () => {
    const root = await openOutbox(new IDBFactory());
    await root.scoped("alpha").save(batch("a1"), T0);
    await root.scoped("beta").save(batch("b1"), T0);
    expect((await root.scoped("alpha").pending(T0)).map((b) => b.batch_id)).toEqual(["a1"]);
    expect((await root.scoped("beta").pending(T0)).map((b) => b.batch_id)).toEqual(["b1"]);
  });
});

describe("outbox expiry", () => {
  test("a batch exactly 24 hours old is kept and one older is dropped", async () => {
    const outbox = await openOutbox(new IDBFactory());
    await outbox.save(batch("kept"), T0);
    await outbox.save(batch("expired"), T0 - 1);

    const pending = await outbox.pending(T0 + MAX_AGE_MS);
    expect(pending.map((b) => b.batch_id)).toEqual(["kept"]);
  });
});

describe("outbox bound", () => {
  test("keeps exactly 200 batches and evicts the oldest first", async () => {
    const outbox = await openOutbox(new IDBFactory());
    for (let i = 0; i < 201; i++) {
      await outbox.save(batch(`b${i}`), T0 + i);
    }

    const ids = (await outbox.pending(T0 + 201)).map((b) => b.batch_id);
    expect(ids).toHaveLength(200);
    expect(ids).not.toContain("b0");
    expect(ids).toContain("b200");
  });
});
