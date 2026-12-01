<script lang="ts">
  import type { TurmericApi, ErrorGroup, ErrorIssueDetail, PatternCluster } from '../api';

  let {
    api,
    projectId,
    since,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    since: string;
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
      if (errRes.errors.length > 0) {
        const keep = errRes.errors.find((e) => e.fingerprint === selectedFp);
        await selectError(keep ? keep.fingerprint : errRes.errors[0].fingerprint);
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

  async function selectError(fp: string) {
    selectedFp = fp;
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
</script>

<div class="space-y-4">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <div class="inline-flex rounded-lg border border-[#27272e] bg-[#111115] p-1 gap-1">
      {#each [
        { id: 'errors', label: `Errors (${errors.length})` },
        { id: 'patterns', label: `Patterns (${patterns.length})` },
        { id: 'ux', label: 'UX Diagnostics' },
      ] as t}
        <button
          type="button"
          onclick={() => (subTab = t.id as typeof subTab)}
          class="px-3 py-1.5 rounded-md text-xs font-medium cursor-pointer border-0 transition-colors {subTab === t.id
            ? 'bg-amber-500/15 text-amber-300'
            : 'bg-transparent text-zinc-400 hover:text-zinc-200'}"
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
    <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3 text-xs text-red-300">{errMsg}</div>
  {/if}

  {#if subTab === 'errors'}
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
      <div class="lg:col-span-5 card divide-y divide-[#27272e] max-h-[75vh] overflow-y-auto">
        {#if errors.length === 0}
          <div class="p-10 text-center text-sm text-zinc-400">
            No frontend errors captured in this window.
          </div>
        {:else}
          {#each errors as err (err.fingerprint)}
            <button
              type="button"
              onclick={() => selectError(err.fingerprint)}
              class="w-full text-left p-4 border-0 cursor-pointer block transition-colors {selectedFp === err.fingerprint
                ? 'bg-red-500/10 border-l-2 border-l-red-400'
                : 'bg-transparent hover:bg-zinc-900/70'}"
            >
              <div class="flex items-start justify-between gap-2">
                <span class="text-xs font-semibold text-red-300 font-mono">
                  {err.error_type || err.kind}
                </span>
                <span class="badge badge-danger font-mono">{err.count}× · {err.sessions_affected}s</span>
              </div>
              <div class="text-sm text-zinc-100 mt-1 line-clamp-2">{err.message}</div>
              <div class="text-[11px] font-mono text-zinc-500 mt-1.5 truncate">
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
              <h2 class="text-base font-semibold text-zinc-100 m-0 pt-1">{detail.issue.message}</h2>
              <div class="text-xs font-mono text-zinc-500">Fingerprint: {detail.issue.fingerprint}</div>
            </div>

            {#if detail.occurrences[0]?.symbolicated_stack || detail.occurrences[0]?.raw_stack}
              <div class="space-y-1.5">
                <div class="eyebrow">Stack Trace</div>
                <pre class="code-block max-h-64">{detail.occurrences[0].symbolicated_stack || detail.occurrences[0].raw_stack}</pre>
              </div>
            {/if}

            <div class="space-y-2">
              <div class="eyebrow">Recent Occurrences</div>
              <div class="divide-y divide-[#27272e] border border-[#27272e] rounded-lg overflow-hidden">
                {#each detail.occurrences.slice(0, 10) as occ}
                  <div class="p-3 flex items-center justify-between gap-3 text-xs bg-[#0c0c0f]">
                    <div class="min-w-0">
                      <div class="font-mono text-zinc-200 truncate">{occ.url}</div>
                      <div class="text-zinc-500 font-mono mt-0.5">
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
          <div class="card p-12 text-center text-sm text-zinc-400">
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
        <div class="py-10 text-center text-sm text-zinc-400">No clustered patterns in this window.</div>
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
                <td class="font-mono text-xs text-zinc-200">{p.template}</td>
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
      <div class="card p-5 space-y-3">
        <div class="eyebrow">Frustrating / Dead Elements</div>
        {#if ux.dead_or_frustrating_elements.length === 0}
          <div class="py-6 text-xs text-zinc-500">No dead or rage-clicked elements detected.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Selector</th><th>Path</th><th>Frustrated</th></tr></thead>
            <tbody>
              {#each ux.dead_or_frustrating_elements as el}
                <tr>
                  <td class="font-mono text-xs text-amber-300">{el.selector}</td>
                  <td class="font-mono text-xs text-zinc-400">{el.path}</td>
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
          <div class="py-6 text-xs text-zinc-500">No third-party host requests recorded.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Host</th><th>Requests</th><th>P95</th><th>Errors</th></tr></thead>
            <tbody>
              {#each ux.third_party_tax as h}
                <tr>
                  <td class="font-mono text-xs text-zinc-200">{h.host}</td>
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
          <div class="py-6 text-xs text-zinc-500">No React/Svelte hydration mismatches detected.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Route</th><th>Count</th><th>Sample</th></tr></thead>
            <tbody>
              {#each ux.hydration_mismatches as h}
                <tr>
                  <td class="font-mono text-xs text-red-300">{h.route}</td>
                  <td class="font-mono text-xs">{h.occurrence_count}</td>
                  <td class="text-xs text-zinc-300">{h.sample_message}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">Form Completion & Abandonment</div>
        {#if ux.forms.length === 0}
          <div class="py-6 text-xs text-zinc-500">No form sessions recorded in this window.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Form</th><th>Path</th><th>Completion</th></tr></thead>
            <tbody>
              {#each ux.forms as f}
                <tr>
                  <td class="font-mono text-xs text-zinc-200">{f.form_selector}</td>
                  <td class="font-mono text-xs text-zinc-400">{f.path}</td>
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
