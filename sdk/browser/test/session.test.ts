import { beforeEach, describe, expect, test } from "bun:test";
import { anonymousDistinctId, clearStoredDistinctId, DISTINCT_ID_KEY, normalizeIdentifyId, uuidv7 } from "../src/identity.ts";
import { endSession, SESSION_KEY, touchSession } from "../src/session.ts";

const UUID_V7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const T0 = Date.UTC(2026, 9, 20, 12, 0, 0);

beforeEach(() => {
  localStorage.clear();
});

describe("uuidv7", () => {
  test("encodes the millisecond timestamp in its first 48 bits", () => {
    const id = uuidv7(T0);
    expect(id).toMatch(UUID_V7);
    expect(parseInt(id.slice(0, 8) + id.slice(9, 13), 16)).toBe(T0);
  });

  test("two ids generated at the same instant differ", () => {
    expect(uuidv7(T0)).not.toBe(uuidv7(T0));
  });
});

describe("touchSession rollover", () => {
  test("first touch starts a session with a UUIDv7 id and persists it", () => {
    const session = touchSession(T0);
    expect(session).toEqual({ id: session.id, startedAt: T0, lastActivityAt: T0 });
    expect(session.id).toMatch(UUID_V7);
    expect(JSON.parse(localStorage.getItem(SESSION_KEY) ?? "null")).toEqual(session);
  });

  test("keeps the session id and advances lastActivityAt while idle is exactly 30 minutes", () => {
    const first = touchSession(T0);
    const second = touchSession(T0 + 30 * MINUTE);
    expect(second.id).toBe(first.id);
    expect(second.lastActivityAt).toBe(T0 + 30 * MINUTE);
  });

  test("starts a new session once idle exceeds 30 minutes", () => {
    const first = touchSession(T0);
    const second = touchSession(T0 + 30 * MINUTE + 1);
    expect(second.id).not.toBe(first.id);
    expect(second.startedAt).toBe(T0 + 30 * MINUTE + 1);
  });

  test("starts a new session once the session is older than 24 hours, even without idle gaps", () => {
    const first = touchSession(T0);
    for (let t = T0 + 20 * MINUTE; t <= T0 + 24 * HOUR; t += 20 * MINUTE) {
      expect(touchSession(t).id).toBe(first.id);
    }
    expect(touchSession(T0 + 24 * HOUR + 1).id).not.toBe(first.id);
  });

  test("replaces a stored record that is not valid JSON", () => {
    localStorage.setItem(SESSION_KEY, "{not json");
    expect(touchSession(T0).startedAt).toBe(T0);
  });

  test("replaces a stored record that is missing its id", () => {
    localStorage.setItem(SESSION_KEY, JSON.stringify({ startedAt: T0, lastActivityAt: T0 }));
    expect(touchSession(T0 + 1).startedAt).toBe(T0 + 1);
  });

  test("endSession makes the next touch start a new session", () => {
    const first = touchSession(T0);
    endSession();
    expect(touchSession(T0 + 1).id).not.toBe(first.id);
  });
});

describe("identify and anonymous distinct id", () => {
  test("the anonymous distinct id is a UUIDv7 kept in localStorage across calls", () => {
    const id = anonymousDistinctId(T0);
    expect(id).toMatch(UUID_V7);
    expect(anonymousDistinctId(T0 + 5 * MINUTE)).toBe(id);
    expect(localStorage.getItem(DISTINCT_ID_KEY)).toBe(id);
  });

  test("the anonymous id stays stable across calls when localStorage throws", () => {
    const original = Object.getOwnPropertyDescriptor(globalThis, "localStorage")!;
    Object.defineProperty(globalThis, "localStorage", {
      configurable: true,
      get: () => { throw new DOMException("blocked", "SecurityError"); },
    });
    try {
      const id = anonymousDistinctId(T0);
      expect(id).toMatch(UUID_V7);
      expect(anonymousDistinctId(T0)).toBe(id);
      expect(anonymousDistinctId(T0 + 5 * MINUTE)).toBe(id);
    } finally {
      Object.defineProperty(globalThis, "localStorage", original);
      clearStoredDistinctId();
    }
  });

  test("placeholder ids are rejected", () => {
    for (const placeholder of [null, undefined, "", 0, "guest"]) {
      expect(normalizeIdentifyId(placeholder)).toBeNull();
    }
  });

  test("real ids are accepted, numbers as their decimal string", () => {
    expect(normalizeIdentifyId("user-42")).toBe("user-42");
    expect(normalizeIdentifyId(42)).toBe("42");
  });
});
