import { describe, expect, mock, test } from 'bun:test';
import { createApi } from './api';

function fixture(response: Response) {
  const calls: { url: string; init?: RequestInit }[] = [];
  const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), init });
    return response;
  });
  const unauthorized = mock(() => {});
  return { api: createApi('secret', unauthorized, fetcher), calls, unauthorized };
}

describe('API client', () => {
  test('sends encoded filters, authorization and abort signal', async () => {
    const page = { events: [], next_cursor: 'next' };
    const { api, calls } = fixture(Response.json(page));
    const signal = new AbortController().signal;
    expect(await api.events({ limit: 20, cursor: 'a+b=', event: 'page view', session_id: 's/1', since: '2026-10-20T00:00:00Z' }, signal)).toEqual(page);
    const url = new URL(calls[0].url, 'https://example.test');
    expect(url.pathname).toBe('/api/v1/events');
    expect(Object.fromEntries(url.searchParams)).toEqual({ limit: '20', cursor: 'a+b=', event: 'page view', session_id: 's/1', since: '2026-10-20T00:00:00Z' });
    expect(new Headers(calls[0].init?.headers).get('Authorization')).toBe('Bearer secret');
    expect(calls[0].init?.signal).toBe(signal);
    expect(calls[0].init?.credentials).toBe('same-origin');
  });

  test('omits absent filters and empty query delimiter', async () => {
    const { api, calls } = fixture(Response.json({ events: [], next_cursor: null }));
    await api.events({ cursor: undefined });
    expect(calls[0].url).toBe('/api/v1/events');
  });

  test('requests counts with interval and time bounds', async () => {
    const counts = { interval: 'hour' as const, series: [] };
    const { api, calls } = fixture(Response.json(counts));
    const signal = new AbortController().signal;
    expect(await api.counts('hour', '2026-10-19T00:00:00Z', '2026-10-20T00:00:00Z', signal)).toEqual(counts);
    const url = new URL(calls[0].url, 'https://example.test');
    expect(url.pathname).toBe('/api/v1/events/counts');
    expect(Object.fromEntries(url.searchParams)).toEqual({ interval: 'hour', from: '2026-10-19T00:00:00Z', to: '2026-10-20T00:00:00Z' });
    expect(calls[0].init?.signal).toBe(signal);
  });

  test('notifies on unauthorized and exposes problem detail', async () => {
    const { api, unauthorized } = fixture(Response.json({ title: 'Unauthorized', detail: 'Token expired' }, { status: 401 }));
    await expect(api.events()).rejects.toThrow('API request failed (401): Token expired');
    expect(unauthorized).toHaveBeenCalledTimes(1);
  });

  test('an aborted request cannot invalidate replacement credentials', async () => {
    const { api, unauthorized } = fixture(Response.json({ title: 'Unauthorized' }, { status: 401 }));
    const controller = new AbortController();
    controller.abort();
    await expect(api.events({}, controller.signal)).rejects.toThrow('401');
    expect(unauthorized).not.toHaveBeenCalled();
  });

  test('reports non-JSON failures without invalidating credentials', async () => {
    const { api, unauthorized } = fixture(new Response('upstream unavailable', { status: 502 }));
    await expect(api.events()).rejects.toThrow('502): upstream unavailable');
    expect(unauthorized).not.toHaveBeenCalled();
  });

  test('falls back to problem title or HTTP status text', async () => {
    await expect(fixture(Response.json({ title: 'Bad cursor' }, { status: 400 })).api.events()).rejects.toThrow('Bad cursor');
    await expect(fixture(new Response(null, { status: 503, statusText: 'Unavailable' })).api.events()).rejects.toThrow('503): Unavailable');
  });

  test('propagates transport failures', async () => {
    const unauthorized = mock(() => {});
    const fetcher = async () => { throw new Error('network offline'); };
    await expect(createApi('token', unauthorized, fetcher).events()).rejects.toThrow('network offline');
    expect(unauthorized).not.toHaveBeenCalled();
  });
});
