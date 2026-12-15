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

export type ProjectSummary = {
  id: string;
  org_id: string;
  slug: string;
  name: string;
  ch_project_id: string;
};

export type MeResponse = {
  org_id: string;
  actor: string;
  role: string;
  projects: ProjectSummary[];
};

export type SessionSummary = {
  session_id: string;
  distinct_id: string;
  start: string;
  end: string;
  duration_ms: number;
  event_count: number;
  pageview_count: number;
  autocapture_count: number;
  error_count: number;
  console_error_count: number;
  network_count: number;
  network_error_count: number;
  frustration_score: number;
  notability: number;
  rageclick_count: number;
  dead_click_count: number;
  slow_click_count: number;
  error_click_count: number;
  api_error_click_count: number;
  worst_lcp: number;
  worst_inp: number;
  worst_cls: number;
  replay_chunks: number;
  replay_bytes: number;
  entry_url: string;
  exit_url: string;
  in_progress: boolean;
};

export type DebugNetwork = {
  uuid: string;
  ts: string;
  method: string;
  url: string;
  host: string;
  path: string;
  status: number | null;
  initiator: string;
  duration_ms: number;
  request_headers: Record<string, string>;
  response_headers: Record<string, string>;
  request_body: string;
  response_body: string;
  trace_id: string;
  span_id: string;
  error: string;
};

export type DebugError = {
  uuid: string;
  ts: string;
  kind: string;
  level: string;
  error_type: string;
  message: string;
  raw_stack: string;
  symbolicated_stack: string;
  fingerprint: string;
  args: string;
  release: string;
  url: string;
  trace_id: string;
};

export type DebugVital = {
  uuid: string;
  ts: string;
  name: string;
  value: number;
  rating: string;
  navigation_type: string;
  attribution: string;
  loaf_scripts: string;
  url: string;
  release: string;
};

export type DebugTraceSpan = {
  timestamp: string;
  trace_id: string;
  span_id: string;
  parent_span_id: string;
  service_name: string;
  span_name: string;
  span_kind: string;
  duration_ms: number;
  status_code: string;
  status_message: string;
  attributes: Record<string, string>;
};

export type SessionDetail = { dossier: SessionDossier; root_cause: RootCauseReport;
  summary: SessionSummary;
  events: Array<{
    uuid: string;
    event: string;
    distinct_id: string;
    session_id: string;
    ts: string;
    properties: Record<string, unknown>;
    release: string;
    trace_id: string;
    span_id: string;
  }>;
  network: DebugNetwork[];
  errors: DebugError[];
  vitals: DebugVital[];
  traces: DebugTraceSpan[];
};

export type SessionDossier = {
  project_slug: string;
  session_id: string;
  summary: SessionSummary;
  key_moments: Array<{ cite: string; offset_ms: number; category: string; summary: string }>;
  entries: Array<{
    cite: string;
    offset_ms: number;
    ts: string;
    channel: string;
    severity: string;
    headline: string;
    detail?: string;
    trace_id?: string;
  }>;
  truncated: boolean;
  total_entries: number;
  markdown: string;
};

export type RootCauseReport = {
  session_id: string;
  findings: Array<{
    category: string;
    provenance: string;
    summary: string;
    chain: Array<{
      layer: string;
      ts: string;
      description: string;
      trace_id?: string | null;
      fingerprint?: string | null;
      duration_ms?: number | null;
    }>;
  }>;
};

export type ErrorGroup = {
  fingerprint: string;
  kind: string;
  level: string;
  error_type: string;
  message: string;
  count: number;
  sessions_affected: number;
  users_affected: number;
  first_seen: string;
  last_seen: string;
  releases: string[];
  sample_session_id: string;
  sample_url: string;
};

export type ErrorIssueDetail = {
  issue: ErrorGroup;
  occurrences: Array<{
    uuid: string;
    session_id: string;
    distinct_id: string;
    ts: string;
    kind: string;
    level: string;
    error_type: string;
    message: string;
    raw_stack: string;
    symbolicated_stack: string;
    release: string;
    url: string;
    trace_id: string;
    count: number;
  }>;
};

export type PatternCluster = {
  template: string;
  count: number;
  sessions_affected: number;
  sample: string;
};

export type PersonSummary = {
  distinct_id: string;
  properties: Record<string, unknown>;
  event_count: number;
  session_count: number;
  first_seen: string;
  last_seen: string;
};

export type WebAnalyticsResponse = {
  window: { since: string; until: string };
  overview: {
    pageviews: number;
    visitors: number;
    sessions: number;
    bounces: number;
    bot_events: number;
  };
  top_pages: Array<{ key: string; count: number; visitors: number }>;
  referrers: Array<{ key: string; count: number; visitors: number }>;
  browsers: Array<{ key: string; count: number; visitors: number }>;
  devices: Array<{ key: string; count: number; visitors: number }>;
  vitals: Array<{ name: string; p75: number; p95: number; samples: number; poor: number }>;
};

export type HeatmapResponse = {
  pathname: string;
  window: { since: string; until: string };
  hotspots: Array<{
    selector: string;
    el_text: string;
    event: string;
    clicks: number;
    sessions: number;
    avg_x: number;
    avg_y: number;
  }>;
  scroll_depth: Array<{ bucket: number; sessions: number }>;
};

export type SavedInsight = {
  id: string;
  project_id: string;
  name: string;
  description: string;
  kind: string;
  query: Record<string, unknown>;
  created_by: string;
  created_at: string;
  updated_at: string;
};

export type DashboardItem = {
  id: string;
  project_id: string;
  name: string;
  description: string;
  layout: unknown[];
  created_by: string;
  created_at: string;
  updated_at: string;
};

export type AnnotationItem = {
  id: string;
  project_id: string;
  dashboard_id: string | null;
  ts: string;
  title: string;
  body: string;
  kind: string;
  created_by: string;
  created_at: string;
};

export type AlertRule = {
  id: string;
  project_id: string;
  name: string;
  kind: string;
  config: Record<string, unknown>;
  webhook_url: string;
  enabled: boolean;
  last_fired_at: string | null;
  created_at: string;
  updated_at: string;
};

import type { ScannerKind, ScannerRating } from './scanner.gen';
export type AiScanner = {
  id: string;
  project_id: string;
  name: string;
  kind: ScannerKind;
  prompt: string;
  executor: string;
  model: string;
  enabled: boolean;
  sample_rate: number;
  max_budget_cents: number;
  created_at: string;
  updated_at: string;
};

export type AiScannerResult = {
  id: string;
  scanner_id: string;
  project_id: string;
  session_id: string;
  score: number;
  severity: string;
  title: string;
  summary: string;
  evidence: Record<string, unknown>;
  pii_redacted: boolean;
  cost_cents: number;
  calibration_rating: string | null;
  created_at: string;
};

type EventFilters = {
  project?: string;
  limit?: number;
  cursor?: string;
  event?: string;
  session_id?: string;
  since?: string;
};

export type TurmericApi = ReturnType<typeof createApi>;

export function createApi(
  token: string,
  onUnauthorized: () => void,
  fetcher: (input: string, init?: RequestInit) => Promise<Response> = fetch,
) {
  function authHeaders(extra?: Record<string, string>): Record<string, string> {
    const h: Record<string, string> = { ...(extra ?? {}) };
    if (token) h.Authorization = `Bearer ${token}`;
    return h;
  }

  async function request<T>(
    path: string,
    params: URLSearchParams = new URLSearchParams(),
    signal?: AbortSignal,
    method: 'GET' | 'POST' | 'PUT' | 'DELETE' = 'GET',
    body?: unknown,
  ): Promise<T> {
    const query = params.toString();
    const init: RequestInit = {
      method,
      headers: authHeaders(body !== undefined ? { 'Content-Type': 'application/json' } : undefined),
      credentials: 'same-origin',
      signal,
    };
    if (body !== undefined) {
      init.body = JSON.stringify(body);
    }
    const response = await fetcher(`/api/v1/${path}${query ? `?${query}` : ''}`, init);
    if (response.status === 401 && !signal?.aborted) onUnauthorized();
    if (!response.ok) {
      const text = await response.text();
      let detail = text;
      try {
        const problem = JSON.parse(text);
        detail = problem.detail || problem.title || text;
      } catch {
        // Proxies may return plain text instead of problem+json.
      }
      throw new Error(`API request failed (${response.status}): ${detail || response.statusText}`);
    }
    if (response.status === 204) return undefined as T;
    return response.json() as Promise<T>;
  }

  function toParams(obj: Record<string, unknown> = {}): URLSearchParams {
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(obj)) {
      if (value !== undefined && value !== null && value !== '') {
        params.set(key, String(value));
      }
    }
    return params;
  }

  return {
    me(signal?: AbortSignal): Promise<MeResponse> {
      return request('me', new URLSearchParams(), signal);
    },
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
    sessions(
      projectId: string,
      filters: Record<string, unknown> = {},
      signal?: AbortSignal,
    ): Promise<{ sessions: SessionSummary[] }> {
      return request(`projects/${projectId}/sessions`, toParams(filters), signal);
    },
    sessionDetail(projectId: string, sessionId: string, signal?: AbortSignal): Promise<SessionDetail> {
      return request(`projects/${projectId}/sessions/${encodeURIComponent(sessionId)}`, new URLSearchParams(), signal);
    },
    sessionDossier(projectId: string, sessionId: string, signal?: AbortSignal): Promise<SessionDossier> {
      return request(
        `projects/${projectId}/sessions/${encodeURIComponent(sessionId)}/dossier`,
        new URLSearchParams(),
        signal,
      );
    },
    sessionRootCause(projectId: string, sessionId: string, signal?: AbortSignal): Promise<RootCauseReport> {
      return request(
        `projects/${projectId}/sessions/${encodeURIComponent(sessionId)}/root-cause`,
        new URLSearchParams(),
        signal,
      );
    },
    sessionRepro(projectId: string, sessionId: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
      return request(
        `projects/${projectId}/sessions/${encodeURIComponent(sessionId)}/repro-bundle`,
        new URLSearchParams(),
        signal,
      );
    },
    async sessionReplayNdjson(projectId: string, sessionId: string, signal?: AbortSignal): Promise<unknown[]> {
      const response = await fetcher(
        `/api/v1/projects/${projectId}/sessions/${encodeURIComponent(sessionId)}/replay`,
        { headers: authHeaders(), credentials: 'same-origin', signal },
      );
      if (response.status === 404) return [];
      if (!response.ok) throw new Error(`Replay fetch failed (${response.status})`);
      const text = await response.text();
      const out: unknown[] = [];
      for (const line of text.split('\n')) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        try {
          out.push(JSON.parse(trimmed));
        } catch {
          // ignore malformed trailing line
        }
      }
      return out;
    },
    errors(
      projectId: string,
      filters: Record<string, unknown> = {},
      signal?: AbortSignal,
    ): Promise<{ errors: ErrorGroup[] }> {
      return request(`projects/${projectId}/errors`, toParams(filters), signal);
    },
    errorDetail(projectId: string, fingerprint: string, signal?: AbortSignal): Promise<ErrorIssueDetail> {
      return request(`projects/${projectId}/errors/${encodeURIComponent(fingerprint)}`, new URLSearchParams(), signal);
    },
    trace(
      projectId: string,
      traceId: string,
      signal?: AbortSignal,
    ): Promise<{ trace_id: string; sessions: string[]; spans: DebugTraceSpan[] }> {
      return request(`projects/${projectId}/traces/${encodeURIComponent(traceId)}`, new URLSearchParams(), signal);
    },
    patterns(
      projectId: string,
      source: 'errors' | 'console' | 'network' = 'errors',
      since?: string,
      signal?: AbortSignal,
    ): Promise<{ patterns: PatternCluster[] }> {
      return request(`projects/${projectId}/patterns`, toParams({ source, since }), signal);
    },
    releaseCompare(
      projectId: string,
      params: Record<string, unknown> = {},
      signal?: AbortSignal,
    ): Promise<Record<string, unknown>> {
      return request(`projects/${projectId}/releases/compare`, toParams(params), signal);
    },
    runSql(
      projectId: string,
      sql: string,
      signal?: AbortSignal,
    ): Promise<{ columns: Array<{ name: string }>; rows: Array<Record<string, unknown>> }> {
      return request(`projects/${projectId}/sql`, new URLSearchParams(), signal, 'POST', { sql });
    },
    submitQuery(projectId: string, insight: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
      return request(`projects/${projectId}/queries`, new URLSearchParams(), signal, 'POST', insight);
    },
    getQuery(projectId: string, jobId: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
      return request(`projects/${projectId}/queries/${jobId}`, new URLSearchParams(), signal);
    },
    people(projectId: string, search = '', signal?: AbortSignal): Promise<{ people: PersonSummary[] }> {
      return request(`projects/${projectId}/people`, toParams({ search }), signal);
    },
    personDetail(
      projectId: string,
      distinctId: string,
      signal?: AbortSignal,
    ): Promise<{ person: PersonSummary; sessions: SessionSummary[] }> {
      return request(`projects/${projectId}/people/${encodeURIComponent(distinctId)}`, new URLSearchParams(), signal);
    },
    webAnalytics(
      projectId: string,
      params: Record<string, unknown> = {},
      signal?: AbortSignal,
    ): Promise<WebAnalyticsResponse> {
      return request(`projects/${projectId}/web-analytics`, toParams(params), signal);
    },
    heatmaps(
      projectId: string,
      params: Record<string, unknown> = {},
      signal?: AbortSignal,
    ): Promise<HeatmapResponse> {
      return request(`projects/${projectId}/heatmaps`, toParams(params), signal);
    },
    warnings(
      projectId: string,
      signal?: AbortSignal,
    ): Promise<{ warnings: Array<{ channel: string; reason: string; count: number; last_seen: string }> }> {
      return request(`projects/${projectId}/warnings`, new URLSearchParams(), signal);
    },
    listInsights(projectId: string): Promise<{ insights: SavedInsight[] }> {
      return request(`projects/${projectId}/insights`);
    },
    createInsight(projectId: string, body: { name: string; description: string; kind: string; query: Record<string, unknown> }): Promise<SavedInsight> {
      return request(`projects/${projectId}/insights`, new URLSearchParams(), undefined, 'POST', body);
    },
    deleteInsight(projectId: string, id: string): Promise<void> {
      return request(`projects/${projectId}/insights/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    listDashboards(projectId: string): Promise<{ dashboards: DashboardItem[] }> {
      return request(`projects/${projectId}/dashboards`);
    },
    createDashboard(projectId: string, body: { name: string; description: string; layout: unknown[] }): Promise<DashboardItem> {
      return request(`projects/${projectId}/dashboards`, new URLSearchParams(), undefined, 'POST', body);
    },
    deleteDashboard(projectId: string, id: string): Promise<void> {
      return request(`projects/${projectId}/dashboards/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    listAnnotations(projectId: string): Promise<{ annotations: AnnotationItem[] }> {
      return request(`projects/${projectId}/annotations`);
    },
    createAnnotation(projectId: string, body: { title: string; body: string; kind: string }): Promise<AnnotationItem> {
      return request(`projects/${projectId}/annotations`, new URLSearchParams(), undefined, 'POST', body);
    },
    deleteAnnotation(projectId: string, id: string): Promise<void> {
      return request(`projects/${projectId}/annotations/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    listAlerts(projectId: string): Promise<{ alerts: AlertRule[] }> {
      return request(`projects/${projectId}/alerts`);
    },
    createAlert(
      projectId: string,
      body: { name: string; kind: string; config: Record<string, unknown>; webhook_url: string; enabled: boolean },
    ): Promise<AlertRule> {
      return request(`projects/${projectId}/alerts`, new URLSearchParams(), undefined, 'POST', body);
    },
    deleteAlert(projectId: string, id: string): Promise<void> {
      return request(`projects/${projectId}/alerts/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    simulateAlert(projectId: string, id: string): Promise<Record<string, unknown>> {
      return request(`projects/${projectId}/alerts/${id}/simulate`, new URLSearchParams(), undefined, 'POST');
    },
    listScanners(projectId: string): Promise<{ scanners: AiScanner[] }> {
      return request(`projects/${projectId}/scanners`);
    },
    createScanner(
      projectId: string,
      body: { name: string; kind: ScannerKind; prompt: string; executor: "deterministic"; sample_rate: number },
    ): Promise<AiScanner> {
      return request(`projects/${projectId}/scanners`, new URLSearchParams(), undefined, 'POST', body);
    },
    deleteScanner(projectId: string, id: string): Promise<void> {
      return request(`projects/${projectId}/scanners/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    runScanner(projectId: string, id: string, sessionId?: string): Promise<{ results: AiScannerResult[]; spent_cents: number }> {
      return request(
        `projects/${projectId}/scanners/${id}/run`,
        new URLSearchParams(),
        undefined,
        'POST',
        sessionId ? { session_id: sessionId } : { limit: 5 },
      );
    },
    listScannerResults(projectId: string): Promise<{ results: AiScannerResult[] }> {
      return request(`projects/${projectId}/scanners/results`);
    },
    rateScannerResult(projectId: string, id: string, rating: ScannerRating): Promise<AiScannerResult> {
      return request(`projects/${projectId}/scanners/results/${id}/rate`, new URLSearchParams(), undefined, 'POST', { rating });
    },
    uxDiagnostics(projectId: string, since?: string, until?: string): Promise<{
      forms: Array<{ form_selector: string; path: string; sessions_started: number; sessions_submitted: number; completion_rate: number; field_interactions: number; abandonment_count: number; error_count: number }>;
      third_party_tax: Array<{ host: string; request_count: number; error_count: number; error_rate: number; avg_duration_ms: number; p95_duration_ms: number; total_duration_ms: number }>;
      dead_or_frustrating_elements: Array<{ selector: string; path: string; total_clicks: number; frustrated_clicks: number; frustration_rate: number; affected_sessions: number }>;
      hydration_mismatches: Array<{ route: string; occurrence_count: number; sample_message: string; sample_fingerprint: string }>;
      responsive_issues?: Array<{ issue_kind: string; path: string; selector: string; occurrence_count: number; affected_sessions: number; min_viewport_width: number; max_viewport_width: number; worst_metric: number; metric_unit: string; summary: string }>;
    }> {
      return request(`projects/${projectId}/ux-diagnostics`, toParams({ since, until }));
    },
    getQueryJob(projectId: string, jobId: string): Promise<Record<string, unknown>> {
      return request(`projects/${projectId}/queries/${encodeURIComponent(jobId)}`);
    },
    aiWatch(projectId: string): Promise<{
      notable_sessions: SessionSummary[];
      top_errors: ErrorGroup[];
      scanner_findings: AiScannerResult[];
    }> {
      return request(`projects/${projectId}/ai/watch`);
    },
    dismissFinding(projectId: string, id: string): Promise<unknown> {
      return request(`projects/${projectId}/findings/${id}`, new URLSearchParams(), undefined, 'DELETE');
    },
    findings(projectId:string):Promise<{capabilities:{runtime:string;enabled:boolean};findings:Array<{id:string;session_id:string|null;category:string;release:string;status:string;impact:{baseline?:string;expected_sessions?:number;p75_ms?:number;median_ms?:number;previous_release?:string;affected:number;exposed:number;baseline_affected:number;baseline_exposed:number;at_ms?:number}}>}> {
      return request(`projects/${projectId}/findings`,new URLSearchParams());
    },
    investigation(projectId:string,id:string):Promise<{status:string;verified:boolean;report_json?:{report?:{summary?:string;limitations?:string;reproduction?:string;citations?:{uuid:string;channel:string}[]};unsupported_citations?:unknown[]}}> {
      return request(`projects/${projectId}/investigations/${id}`,new URLSearchParams());
    },
    aiInvestigate(
      projectId: string,
      question: string,
      sessionId?: string,
    findingId?:string,mode:"explain"|"investigate"|"reproduce"="investigate"): Promise<{id:string;status:string;runtime:string}> {
      return request(`projects/${projectId}/ai/investigate`, new URLSearchParams(), undefined, 'POST', {
        question,mode,finding_id:findingId,
        session_id: sessionId || undefined,
      });
    },
  };
}
