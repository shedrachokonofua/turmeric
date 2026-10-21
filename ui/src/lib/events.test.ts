import { expect, mock, test } from 'bun:test';
import type { EventRecord } from './api';
import { appendPage, mergeEvents, pollEvents } from './events';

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

test('pollEvents catches bursts larger than 100 and stops at existing UUIDs', async () => {
  const burst = Array.from({ length: 205 }, (_, index) => event(`burst-${index}`, new Date(Date.parse(newer.ts) + (205 - index) * 1000).toISOString()));
  const fetchPage = mock(async (cursor?: string) => {
    if (cursor === undefined) return { events: burst.slice(0, 100), next_cursor: 'second' };
    if (cursor === 'second') return { events: burst.slice(100, 200), next_cursor: 'third' };
    if (cursor === 'third') return { events: [...burst.slice(200), newer], next_cursor: 'history' };
    throw new Error(`Unexpected cursor: ${cursor}`);
  });
  const existing = { events: [newer, older], next_cursor: 'saved-history' };
  expect(await pollEvents(existing, fetchPage)).toEqual({ events: [...burst, newer, older], next_cursor: 'saved-history' });
  expect(fetchPage.mock.calls).toEqual([[], ['second'], ['third']]);
  expect(existing).toEqual({ events: [newer, older], next_cursor: 'saved-history' });
});

test('pollEvents stops at a terminal cursor without overlap and preserves exhausted history', async () => {
  const fetchPage = mock(async (cursor?: string) => cursor === undefined
    ? { events: [newer], next_cursor: 'last' }
    : { events: [event('c', older.ts)], next_cursor: null });
  expect(await pollEvents({ events: [older], next_cursor: null }, fetchPage)).toEqual({
    events: [newer, event('c', older.ts), older], next_cursor: null,
  });
  expect(fetchPage.mock.calls).toEqual([[], ['last']]);
});

test('pollEvents only fetches the head for empty existing events', async () => {
  const head = { events: [newer], next_cursor: 'history' };
  const fetchPage = mock(async () => head);
  expect(await pollEvents({ events: [], next_cursor: null }, fetchPage)).toEqual(head);
  expect(fetchPage).toHaveBeenCalledTimes(1);
});

test('pollEvents merges overlapping head updates without fetching history', async () => {
  const updated = { ...newer, event: 'updated' };
  const fetchPage = mock(async () => ({ events: [updated], next_cursor: 'head-history' }));
  expect(await pollEvents({ events: [newer, older], next_cursor: 'saved' }, fetchPage)).toEqual({
    events: [updated, older], next_cursor: 'saved',
  });
  expect(fetchPage).toHaveBeenCalledTimes(1);
});

test('empty merges return an empty array', () => {
  expect(mergeEvents([], [])).toEqual([]);
});
