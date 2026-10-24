import { uuidv7, uuidv7Timestamp } from "./identity.ts";

export const SESSION_KEY = "turmeric_session";
export const SID_COOKIE = "turmeric_sid";

export interface Session {
  id: string;
  startedAt: number;
  lastActivityAt: number;
}

const IDLE_LIMIT_MS = 30 * 60 * 1000;
const MAX_AGE_MS = 24 * 60 * 60 * 1000;

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Sessions rotate after 30 minutes idle or 24 hours of total age, in every mode
// including cookieless. Rollover mints a UUIDv7 so ids stay time-ordered.
export function sessionActive(current: Session | null, now: number): boolean {
  if (current === null) return false;
  return !(now - current.lastActivityAt > IDLE_LIMIT_MS || now - current.startedAt > MAX_AGE_MS);
}

export function sessionExpiresAt(current: Session): number {
  return Math.min(current.lastActivityAt + IDLE_LIMIT_MS, current.startedAt + MAX_AGE_MS);
}

export function advanceSession(current: Session | null, now: number): Session {
  if (sessionActive(current, now)) {
    return { ...current!, lastActivityAt: now };
  }
  return { id: uuidv7(now), startedAt: now, lastActivityAt: now };
}

// The sid cookie carries the same session continuity as the stored record, so a
// page whose localStorage was wiped (or that runs in another tab's view) keeps
// the active session. Max-Age=1800 mirrors the 30-minute idle window.
export function readSidCookie(): string | null {
  if (typeof document === "undefined") return null;
  try {
    const raw = document.cookie;
    if (!raw) return null;
    for (const part of raw.split(";")) {
      const [name, value] = part.trim().split("=");
      if (name === SID_COOKIE && value !== undefined && UUID_REGEX.test(value)) {
        return value.toLowerCase();
      }
    }
  } catch {
    return null;
  }
  return null;
}

export function writeSidCookie(id: string): void {
  if (typeof document === "undefined") return;
  try {
    document.cookie = document.location.protocol === "https:"
      ? `${SID_COOKIE}=${id}; Path=/; Secure; SameSite=Lax; Max-Age=1800`
      : `${SID_COOKIE}=${id}; Path=/; SameSite=Lax; Max-Age=1800`;
  } catch {
    // Cookie writes may be blocked; continuity then falls back to the store.
  }
}

function clearSidCookie(): void {
  if (typeof document === "undefined") return;
  try {
    document.cookie = `${SID_COOKIE}=; Path=/; SameSite=Lax; Max-Age=0`;
  } catch {
    // Nothing to clear if writes are blocked.
  }
}

// Returns the active session without recording activity. A valid stored record
// wins; otherwise a still-fresh sid cookie re-seeds the store so the same
// session continues. Re-seeding keeps the session's birth time, taken from the
// stored record or the UUIDv7 timestamp; an id with no known birth time is not
// continued, because adopting it would restart its 24-hour clock.
export function activeStoredSession(now: number = Date.now()): Session | null {
  const current = readStored();
  if (current !== null && sessionActive(current, now)) {
    return current;
  }
  const sid = readSidCookie();
  if (sid === null) {
    return null;
  }
  const startedAt = current !== null && current.id === sid ? current.startedAt : uuidv7Timestamp(sid);
  if (startedAt === null) {
    return null;
  }
  const session: Session = { id: sid, startedAt, lastActivityAt: now };
  if (!sessionActive(session, now)) {
    return null;
  }
  try {
    localStorage.setItem(SESSION_KEY, JSON.stringify(session));
  } catch {
    // Continuity works in memory even if the store is unavailable.
  }
  return session;
}

// Returns the active session and records activity at `now`. A new session starts
// when the stored one is missing or malformed, idle longer than 30 minutes, or
// older than 24 hours. Callers pass the clock so rollover is testable.
export function touchSession(now: number = Date.now()): Session {
  const session = advanceSession(readStored(), now);
  persist(session);
  writeSidCookie(session.id);
  return session;
}

// Returns the active session id without recording activity, so reading it cannot
// keep an idle session alive. Only when no session is active does it start one,
// because a session id must always exist.
export function currentSessionId(now: number = Date.now()): string {
  const current = readStored();
  if (current !== null && sessionActive(current, now)) {
    return current.id;
  }
  return touchSession(now).id;
}

// Clears the stored session so the next touch starts a new one. Used by reset().
export function endSession(): void {
  try {
    localStorage.removeItem(SESSION_KEY);
  } catch {
    // An unavailable store means there is nothing to clear.
  }
  clearSidCookie();
}

function persist(session: Session): void {
  localStorage.setItem(SESSION_KEY, JSON.stringify(session));
}

function readStored(): Session | null {
  let raw: string | null;
  try {
    raw = localStorage.getItem(SESSION_KEY);
  } catch {
    return null;
  }
  if (raw === null) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!isSession(parsed)) {
    return null;
  }
  return parsed;
}

function isSession(value: unknown): value is Session {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const v = value as Record<string, unknown>;
  return (
    typeof v.id === "string" &&
    typeof v.startedAt === "number" &&
    typeof v.lastActivityAt === "number"
  );
}
