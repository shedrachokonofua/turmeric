import { expect, test } from "bun:test";
import { createTokens, decodeClaims } from "../src/token.ts";

function token(session_id: string, iat = 0, exp = 100): string {
  return `tmt1.${btoa(JSON.stringify({ kid: "k", project: "p", origin: "https://app.test", session_id, iat, exp })).replace(/=/g, "").replace(/\+/g, "-").replace(/\//g, "_")}.signature`;
}

function fixture(initial = token("a")) {
  let now = 0;
  const jobs: { run: () => Promise<void>; ms: number }[] = [];
  const requests: string[] = [];
  let fail = false;
  const tokens = createTokens({ initial, renewUrl: "/renew", clock: () => now,
    schedule: (run, ms) => { jobs.push({ run, ms }); },
    fetch: async (_url, init) => {
      expect(init.credentials).toBe("same-origin");
      const session = JSON.parse(init.body as string).session_id;
      requests.push(session);
      if (fail) throw new Error("offline");
      return Response.json({ token: token(session, now / 1000, now / 1000 + 100), session_id: session, exp: now / 1000 + 100 });
    },
  });
  return { tokens, jobs, requests, time: (value: number) => { now = value; }, fail: () => { fail = true; } };
}

test("decodes claims without verification and rejects unreadable tokens", () => {
  expect(decodeClaims(token("a"))?.session_id).toBe("a");
  expect(decodeClaims("opaque")).toBeNull();
});

test("current returns session ID and proactive renewal runs at 80 percent", async () => {
  const f = fixture();
  expect(f.tokens.current()).toBe("a");
  expect(f.jobs[0]!.ms).toBe(80_000);
  f.time(80_000);
  await f.jobs.shift()!.run();
  expect(f.requests).toEqual(["a"]);
  expect(f.jobs[0]!.ms).toBe(80_000);
});

test("renewal is singleflight per session", async () => {
  const f = fixture();
  const [a, b] = await Promise.all([f.tokens.forSession("b"), f.tokens.forSession("b")]);
  expect(a).toBe(b);
  expect(f.requests).toEqual(["b"]);
});

test("cache holds at most four valid tokens and rejects expired tokens", async () => {
  const f = fixture();
  for (const id of ["b", "c", "d", "e"]) await f.tokens.forSession(id);
  expect(f.tokens.cachedFor("a")).toBeNull();
  for (const id of ["b", "c", "d", "e"]) expect(f.tokens.cachedFor(id)).not.toBeNull();
  f.time(100_000);
  expect(f.tokens.cachedFor("e")).toBeNull();
});

test("invalidation forces renewal and failed proactive renewal backs off", async () => {
  const f = fixture();
  f.tokens.invalidate("a");
  await f.tokens.forSession("a");
  expect(f.requests).toEqual(["a"]);
  await f.jobs.shift()!.run();
  f.fail();
  f.time(80_000);
  for (const ms of [1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]) {
    await f.jobs.shift()!.run();
    expect(f.jobs.at(-1)!.ms).toBe(ms);
  }
});

test("unreadable no-renew token remains compatible for any session", async () => {
  const tokens = createTokens({ initial: "opaque" });
  expect(tokens.current()).toBeNull();
  expect(tokens.cachedFor("any")).toBe("opaque");
  expect(await tokens.forSession("any")).toBe("opaque");
});

test("old-session replay leaves the explicitly selected session timer active", async () => {
  const f = fixture();
  f.tokens.setSession("b");
  await f.tokens.forSession("b");
  await f.tokens.forSession("a");
  expect(f.tokens.current()).toBe("b");
  f.time(80_000);
  const jobs = f.jobs.splice(0);
  for (const job of jobs) await job.run();
  expect(f.requests).toEqual(["b", "b"]);
});

test("long-lived tokens clamp setTimeout delays to 32-bit signed max without spinning", async () => {
  const MAX_TIMEOUT_MS = 2_147_483_647;
  const f = fixture(token("a", 0, 5_000_000));
  // 80% of 5_000_000 s = 4_000_000_000 ms (> MAX_TIMEOUT_MS)
  expect(f.jobs[0]!.ms).toBe(MAX_TIMEOUT_MS);
  await f.jobs.shift()!.run();
  expect(f.requests).toEqual([]);
  expect(f.jobs[0]!.ms).toBe(4_000_000_000 - MAX_TIMEOUT_MS);
  await f.jobs.shift()!.run();
  expect(f.requests).toEqual(["a"]);
});
