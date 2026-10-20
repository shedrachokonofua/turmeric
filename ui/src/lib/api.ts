export type EventRecord = {
  uuid: string;
  event: string;
  distinct_id: string;
  session_id: string;
  ts: string;
  client_ts: string;
  received_at: string;
  properties: Record<string, unknown>;
  groups: Record<string, string>;
  release: string;
  trace_id: string;
  span_id: string;
};

export type EventPage = { events: EventRecord[]; next_cursor: string | null };
export type Interval = 'minute' | 'hour' | 'day';
export type Counts = {
  interval: Interval;
  series: { event: string; points: { t: string; count: number }[] }[];
};

type EventFilters = {
  limit?: number;
  cursor?: string;
  event?: string;
  session_id?: string;
  since?: string;
};

export function createApi(
  token: string,
  onUnauthorized: () => void,
  fetcher: (input: string, init?: RequestInit) => Promise<Response> = fetch,
) {
  async function request<T>(path: string, params: URLSearchParams, signal?: AbortSignal): Promise<T> {
    const query = params.toString();
    const response = await fetcher(`/api/v1/${path}${query ? `?${query}` : ''}`, {
      headers: { Authorization: `Bearer ${token}` },
      credentials: 'same-origin',
      signal,
    });
    if (response.status === 401 && !signal?.aborted) onUnauthorized();
    if (!response.ok) {
      const body = await response.text();
      let detail = body;
      try {
        const problem = JSON.parse(body);
        detail = problem.detail || problem.title || body;
      } catch {
        // Proxies may return a plain-text error instead of a problem document.
      }
      throw new Error(`API request failed (${response.status}): ${detail || response.statusText}`);
    }
    return response.json() as Promise<T>;
  }

  return {
    events(filters: EventFilters = {}, signal?: AbortSignal): Promise<EventPage> {
      const params = new URLSearchParams();
      for (const [key, value] of Object.entries(filters)) {
        if (value !== undefined) params.set(key, String(value));
      }
      return request('events', params, signal);
    },
    counts(interval: Interval, from: string, to: string, signal?: AbortSignal): Promise<Counts> {
      return request('events/counts', new URLSearchParams({ interval, from, to }), signal);
    },
  };
}
