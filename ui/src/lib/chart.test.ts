import { expect, test } from 'bun:test';
import type { Counts } from './api';
import { chartOption } from './chart';

test('renders one named time-series line per event without changing counts', () => {
  const counts: Counts = {
    interval: 'hour',
    series: [
      { event: 'view', points: [{ t: '2026-10-20T00:00:00Z', count: 4 }, { t: '2026-10-20T01:00:00Z', count: 0 }] },
      { event: 'purchase', points: [{ t: '2026-10-20T00:00:00Z', count: 2 }] },
    ],
  };
  const original = structuredClone(counts);
  const option = chartOption(counts);
  expect(option.xAxis).toEqual({ type: 'time' });
  expect(option.yAxis).toEqual({ type: 'value', minInterval: 1 });
  expect(option.series).toEqual([
    { name: 'view', type: 'line', showSymbol: false, data: [['2026-10-20T00:00:00Z', 4], ['2026-10-20T01:00:00Z', 0]] },
    { name: 'purchase', type: 'line', showSymbol: false, data: [['2026-10-20T00:00:00Z', 2]] },
  ]);
  expect(counts).toEqual(original);
});

test('supports empty counts and events without points', () => {
  expect(chartOption({ interval: 'minute', series: [] }).series).toEqual([]);
  expect(chartOption({ interval: 'day', series: [{ event: 'view', points: [] }] }).series).toEqual([
    { name: 'view', type: 'line', showSymbol: false, data: [] },
  ]);
});
