import { uuidv7 } from "./identity.ts";

export const SESSION_KEY = "turmeric_session";

export interface Session {
  id: string;
  startedAt: number;
  lastActivityAt: number;
}

const IDLE_LIMIT_MS = 30 * 60 * 1000;
const MAX_AGE_MS = 24 * 60 * 60 * 1000;

// Returns the active session and records activity at `now`. A new session starts
// when the stored one is missing or malformed, idle longer than 30 minutes, or
// older than 24 hours. Callers pass the clock so rollover is testable.
export function touchSession(now: number = Date.now()): Session {
  const current = readStored();
  const expired =
    current === null ||
    now - current.lastActivityAt > IDLE_LIMIT_MS ||
    now - current.startedAt > MAX_AGE_MS;
  const session: Session = expired
    ? { id: uuidv7(now), startedAt: now, lastActivityAt: now }
    : { ...current, lastActivityAt: now };
  localStorage.setItem(SESSION_KEY, JSON.stringify(session));
  return session;
}

// Clears the stored session so the next touch starts a new one. Used by reset().
export function endSession(): void {
  localStorage.removeItem(SESSION_KEY);
}

function readStored(): Session | null {
  const raw = localStorage.getItem(SESSION_KEY);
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
