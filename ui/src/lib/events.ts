import type { EventPage, EventRecord } from './api';

export function mergeEvents(existing: EventRecord[], incoming: EventRecord[]): EventRecord[] {
  const events = new Map(existing.map((event) => [event.uuid, event]));
  for (const event of incoming) events.set(event.uuid, event);
  return [...events.values()].sort((a, b) => {
    const time = Date.parse(b.ts) - Date.parse(a.ts);
    if (time !== 0) return time;
    return a.uuid < b.uuid ? 1 : a.uuid > b.uuid ? -1 : 0;
  });
}

export function appendPage(existing: EventPage, incoming: EventPage): EventPage {
  return {
    events: mergeEvents(existing.events, incoming.events),
    next_cursor: incoming.next_cursor,
  };
}
