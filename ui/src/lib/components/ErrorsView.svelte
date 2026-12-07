<script lang="ts">
  import type { TurmericApi, ErrorGroup, ErrorIssueDetail, PatternCluster } from '../api';

  let {
    api,
    projectId,
    since,
    initialFingerprint = '',
    onSelectFingerprint,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    since: string;
    initialFingerprint?: string;
    onSelectFingerprint?: (fp: string, replace?: boolean) => void;
    onOpenSession: (sid: string) => void;
  } = $props();

  let subTab = $state<'errors' | 'patterns' | 'ux'>('errors');
  let errors = $state<ErrorGroup[]>([]);
  let selectedFp = $state('');
  let detail = $state<ErrorIssueDetail | null>(null);
  let patternSource = $state<'errors' | 'console' | 'network'>('errors');
  let patterns = $state<PatternCluster[]>([]);
  let ux = $state<{
    forms: Array<{ form_selector: string; path: string; sessions_started: number; sessions_submitted: number; completion_rate: number; abandonment_count: number; error_count: number }>;
    third_party_tax: Array<{ host: string; request_count: number; error_count: number; error_rate: number; avg_duration_ms: number; p95_duration_ms: number }>;
    dead_or_frustrating_elements: Array<{ selector: string; path: string; total_clicks: number; frustrated_clicks: number; frustration_rate: number; affected_sessions: number }>;
    hydration_mismatches: Array<{ route: string; occurrence_count: number; sample_message: string; sample_fingerprint: string }>;
    responsive_issues?: Array<{ issue_kind: string; path: string; selector: string; occurrence_count: number; affected_sessions: number; min_viewport_width: number; max_viewport_width: number; worst_metric: number; metric_unit: string; summary: string }>;
  } | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function loadAll() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [errRes, patRes, uxRes] = await Promise.all([
        api.errors(projectId, { since, limit: 50 }),
        api.patterns(projectId, patternSource, since),
        api.uxDiagnostics(projectId, since),
      ]);
      errors = errRes.errors;
      patterns = patRes.patterns;
      ux = uxRes;
      if (initialFingerprint) {
        await selectError(initialFingerprint, true, true);
      } else if (errRes.errors.length > 0) {
        const keep = errRes.errors.find((e) => e.fingerprint === selectedFp);
        await selectError(keep ? keep.fingerprint : errRes.errors[0].fingerprint, true, true);
      } else {
        selectedFp = '';
        detail = null;
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function selectError(fp: string, syncUrl = true, replace = false) {
    selectedFp = fp;
    if (syncUrl) {
      onSelectFingerprint?.(fp, replace);
    }
    try {
      detail = await api.errorDetail(projectId, fp);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    void since;
    void patternSource;
    void loadAll();
  });

  $effect(() => {
    if (initialFingerprint && initialFingerprint !== selectedFp && projectId) {
      void selectError(initialFingerprint, false);
    }
  });
</script>

<div class="space-y-4">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <div class="seg-group">
      {#each [
        { id: 'errors', label: `Errors (${errors.length})` },
        { id: 'patterns', label: `Patterns (${patterns.length})` },
        { id: 'ux', label: 'UX Diagnostics' },
      ] as t}
        <button
          type="button"
          onclick={() => (subTab = t.id as typeof subTab)}
          class="px-3 py-1.5 rounded-md text-xs font-medium cursor-pointer border-0 transition-colors {subTab === t.id
            ? 'bg-accent-soft text-accent font-medium'
            : 'bg-transparent text-muted hover-ink'}"
        >
          {t.label}
        </button>
      {/each}
    </div>
    <button class="btn text-xs" onclick={loadAll} disabled={loading}>
      {loading ? 'Refreshing…' : 'Refresh'}
    </button>
  </div>

  {#if errMsg}
    <div class="alert-danger">{errMsg}</div>
  {/if}

  {#if subTab === 'errors'}
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
      <div class="lg:col-span-5 card divide-theme max-h-[75vh] overflow-y-auto">
        {#if errors.length === 0}
          <div class="p-10 text-center text-sm text-muted">
            No frontend errors captured in this window.
          </div>
        {:else}
          {#each errors as err (err.fingerprint)}
            <button
              type="button"
              onclick={() => selectError(err.fingerprint)}
              class="w-full text-left p-4 border-0 cursor-pointer block transition-colors {selectedFp === err.fingerprint
                ? 'list-row-danger border-l-2'
                : 'bg-transparent hover-surface'}"
            >
              <div class="flex items-start justify-between gap-2">
                <span class="text-xs font-semibold text-danger font-mono">
                  {err.error_type || err.kind}
                </span>
                <span class="badge badge-danger font-mono">{err.count}× · {err.sessions_affected}s</span>
              </div>
              <div class="text-sm text-ink mt-1 line-clamp-2">{err.message}</div>
              <div class="text-[11px] font-mono text-muted mt-1.5 truncate">
                {err.sample_url} · {new Date(err.last_seen).toLocaleString()}
              </div>
            </button>
          {/each}
        {/if}
      </div>

      <div class="lg:col-span-7">
        {#if detail}
          <div class="card p-5 space-y-4">
            <div class="space-y-1">
              <div class="flex items-center gap-2 flex-wrap">
                <span class="badge badge-danger font-mono">{detail.issue.error_type || detail.issue.kind}</span>
                <span class="badge font-mono">{detail.issue.count} occurrences · {detail.issue.sessions_affected} sessions</span>
              </div>
              <h2 class="text-base font-semibold text-ink m-0 pt-1">{detail.issue.message}</h2>
              <div class="text-xs font-mono text-muted">Fingerprint: {detail.issue.fingerprint}</div>
            </div>

            {#if detail.occurrences[0]?.symbolicated_stack || detail.occurrences[0]?.raw_stack}
              <div class="space-y-1.5">
                <div class="eyebrow">Stack Trace</div>
                <pre class="code-block max-h-64">{detail.occurrences[0].symbolicated_stack || detail.occurrences[0].raw_stack}</pre>
              </div>
            {/if}

            <div class="space-y-2">
              <div class="eyebrow">Recent Occurrences</div>
              <div class="divide-theme border border-theme rounded-lg overflow-hidden">
                {#each detail.occurrences.slice(0, 10) as occ}
                  <div class="p-3 flex items-center justify-between gap-3 text-xs bg-surface-2">
                    <div class="min-w-0">
                      <div class="font-mono text-ink truncate">{occ.url}</div>
                      <div class="text-muted font-mono mt-0.5">
                        {new Date(occ.ts).toLocaleString()} · {occ.release || 'unversioned'}
                      </div>
                    </div>
                    <button
                      class="btn text-xs shrink-0"
                      onclick={() => onOpenSession(occ.session_id)}
                    >
                      Open session
                    </button>
                  </div>
                {/each}
              </div>
            </div>
          </div>
        {:else}
          <div class="card p-12 text-center text-sm text-muted">
            Select an error on the left to inspect its stack trace and affected sessions.
          </div>
        {/if}
      </div>
    </div>
  {:else if subTab === 'patterns'}
    <div class="card p-5 space-y-4">
      <div class="flex items-center justify-between gap-3">
        <div class="eyebrow">Drain3 Clustered Templates</div>
        <select class="select text-xs" bind:value={patternSource}>
          <option value="errors">Errors</option>
          <option value="console">Console</option>
          <option value="network">Failed Network</option>
        </select>
      </div>
      {#if patterns.length === 0}
        <div class="py-10 text-center text-sm text-muted">No clustered patterns in this window.</div>
      {:else}
        <table class="data-table">
          <thead>
            <tr>
              <th>Template</th>
              <th>Count</th>
              <th>Sessions</th>
            </tr>
          </thead>
          <tbody>
            {#each patterns as p}
              <tr>
                <td class="font-mono text-xs text-ink">{p.template}</td>
                <td class="font-mono text-xs">{p.count}</td>
                <td class="font-mono text-xs">{p.sessions_affected}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}
    </div>
  {:else if ux}
    <div class="grid grid-cols-1 lg:grid-cols-2 gap-5">
      <div class="card p-5 space-y-3 lg:col-span-2">
        <div class="eyebrow">Responsive Ergonomics</div>
        {#if !ux.responsive_issues || ux.responsive_issues.length === 0}
          <div class="py-6 text-xs text-muted">No responsive layout or touch-ergonomic issues detected.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Issue</th><th>Path</th><th>Element</th><th>Detail</th><th>Sessions</th></tr></thead>
            <tbody>
              {#each ux.responsive_issues as r}
                <tr>
                  <td class="font-mono text-xs text-accent">{r.issue_kind}</td>
                  <td class="font-mono text-xs text-muted">{r.path}</td>
                  <td class="font-mono text-xs text-ink">{r.selector}</td>
                  <td class="text-xs text-ink-2">{r.summary}</td>
                  <td class="font-mono text-xs">{r.affected_sessions} ({r.occurrence_count}x)</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>
      <div class="card p-5 space-y-3">
        <div class="eyebrow">Frustrating / Dead Elements</div>
        {#if ux.dead_or_frustrating_elements.length === 0}
          <div class="py-6 text-xs text-muted">No dead or rage-clicked elements detected.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Selector</th><th>Path</th><th>Frustrated</th></tr></thead>
            <tbody>
              {#each ux.dead_or_frustrating_elements as el}
                <tr>
                  <td class="font-mono text-xs text-accent">{el.selector}</td>
                  <td class="font-mono text-xs text-muted">{el.path}</td>
                  <td class="font-mono text-xs">{el.frustrated_clicks}/{el.total_clicks} ({Math.round(el.frustration_rate * 100)}%)</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">Third-Party Script / API Tax</div>
        {#if ux.third_party_tax.length === 0}
          <div class="py-6 text-xs text-muted">No third-party host requests recorded.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Host</th><th>Requests</th><th>P95</th><th>Errors</th></tr></thead>
            <tbody>
              {#each ux.third_party_tax as h}
                <tr>
                  <td class="font-mono text-xs text-ink">{h.host}</td>
                  <td class="font-mono text-xs">{h.request_count}</td>
                  <td class="font-mono text-xs">{h.p95_duration_ms}ms</td>
                  <td class="font-mono text-xs">{h.error_count}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">SSR Hydration Mismatches</div>
        {#if ux.hydration_mismatches.length === 0}
          <div class="py-6 text-xs text-muted">No React/Svelte hydration mismatches detected.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Route</th><th>Count</th><th>Sample</th></tr></thead>
            <tbody>
              {#each ux.hydration_mismatches as h}
                <tr>
                  <td class="font-mono text-xs text-danger">{h.route}</td>
                  <td class="font-mono text-xs">{h.occurrence_count}</td>
                  <td class="text-xs text-ink-2">{h.sample_message}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">Form Completion & Abandonment</div>
        {#if ux.forms.length === 0}
          <div class="py-6 text-xs text-muted">No form sessions recorded in this window.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Form</th><th>Path</th><th>Completion</th></tr></thead>
            <tbody>
              {#each ux.forms as f}
                <tr>
                  <td class="font-mono text-xs text-ink">{f.form_selector}</td>
                  <td class="font-mono text-xs text-muted">{f.path}</td>
                  <td class="font-mono text-xs">{Math.round(f.completion_rate * 100)}% ({f.sessions_submitted}/{f.sessions_started})</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>
    </div>
  {/if}
</div>
