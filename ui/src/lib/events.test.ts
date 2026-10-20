import { expect, test } from 'bun:test';
import type { EventRecord } from './api';
import { appendPage, mergeEvents } from './events';

function event(uuid: string, ts: string, name = 'view'): EventRecord {
  return { uuid, ts, event: name, distinct_id: 'person', session_id: 'session', client_ts: ts, received_at: ts, properties: {}, groups: {}, release: '', trace_id: '', span_id: '' };
}

const older = event('a', '2026-10-20T00:00:00Z');
const newer = event('b', '2026-10-20T01:00:00Z');

test('merges newest first, deduplicates UUIDs, and leaves inputs unchanged', () => {
  const existing = [older, newer];
  const updated = { ...newer, event: 'updated' };
  const incoming = [updated, older];
  expect(mergeEvents(existing, incoming)).toEqual([updated, older]);
  expect(existing).toEqual([older, newer]);
  expect(incoming).toEqual([updated, older]);
});

test('matches backend descending UUID ordering at equal timestamps', () => {
  expect(mergeEvents([event('a', newer.ts)], [event('c', newer.ts), event('b', newer.ts)]).map((item) => item.uuid)).toEqual(['c', 'b', 'a']);
});

test('compares timestamps as instants rather than formatted strings', () => {
  expect(mergeEvents([older], [event('c', '2026-10-20T01:30:00+02:00')])).toEqual([older, event('c', '2026-10-20T01:30:00+02:00')]);
});

test('appendPage preserves the incoming cursor including the terminal null', () => {
  const first = { events: [newer], next_cursor: 'first' };
  const second = appendPage(first, { events: [older, newer], next_cursor: 'second' });
  expect(second).toEqual({ events: [newer, older], next_cursor: 'second' });
  expect(appendPage(second, { events: [], next_cursor: null })).toEqual({ events: [newer, older], next_cursor: null });
  expect(first.next_cursor).toBe('first');
});

test('empty merges return an empty array', () => {
  expect(mergeEvents([], [])).toEqual([]);
});
