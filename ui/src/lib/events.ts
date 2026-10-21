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

export async function pollEvents(existing: EventPage, fetchPage: (cursor?: string) => Promise<EventPage>): Promise<EventPage> {
  const head = await fetchPage();
  const existingIds = new Set(existing.events.map((event) => event.uuid));
  const incoming = [...head.events];
  let page = head;
  while (existingIds.size && page.next_cursor && !page.events.some((event) => existingIds.has(event.uuid))) {
    page = await fetchPage(page.next_cursor);
    incoming.push(...page.events);
  }
  return {
    events: mergeEvents(existing.events, incoming),
    next_cursor: existing.events.length ? existing.next_cursor : head.next_cursor,
  };
}

export function appendPage(existing: EventPage, incoming: EventPage): EventPage {
  return {
    events: mergeEvents(existing.events, incoming.events),
    next_cursor: incoming.next_cursor,
  };
}
