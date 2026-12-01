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
    onOpenSession: (sessionId: string) => void;
  } = $props();

  let mode = $state<'issues' | 'patterns'>('issues');
  let patternSource = $state<'errors' | 'console' | 'network'>('errors');
  let search = $state('');
  let release = $state('');
  let errors = $state<ErrorGroup[]>([]);
  let patterns = $state<PatternCluster[]>([]);
  let detail = $state<ErrorIssueDetail | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function load() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      if (mode === 'issues') {
        const res = await api.errors(projectId, {
          since,
          search: search.trim() || undefined,
          release: release.trim() || undefined,
          limit: 50,
        });
        errors = res.errors;
        if (errors.length > 0 && !detail) {
          await openIssue(errors[0].fingerprint);
        }
      } else {
        const res = await api.patterns(projectId, patternSource, since);
        patterns = res.patterns;
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function openIssue(fp: string) {
    try {
      detail = await api.errorDetail(projectId, fp);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    void since;
    void mode;
    void patternSource;
    detail = null;
    void load();
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 flex flex-wrap items-center gap-3">
    <div class="flex gap-1">
      <button onclick={() => (mode = 'issues')} class={mode === 'issues' ? '' : 'quiet'}>
        Fingerprinted Issues
      </button>
      <button onclick={() => (mode = 'patterns')} class={mode === 'patterns' ? '' : 'quiet'}>
        Drain3 Patterns
      </button>
    </div>
    {#if mode === 'issues'}
      <input
        type="text"
        bind:value={search}
        placeholder="Search error message/type…"
        class="w-60 text-sm"
        onkeydown={(e) => e.key === 'Enter' && load()}
      />
      <input
        type="text"
        bind:value={release}
        placeholder="Release…"
        class="w-36 text-sm"
        onkeydown={(e) => e.key === 'Enter' && load()}
      />
    {:else}
      <select bind:value={patternSource} onchange={load}>
        <option value="errors">JS Exceptions</option>
        <option value="console">Console Logs</option>
        <option value="network">Failed Network Calls</option>
      </select>
    {/if}
    <button onclick={load} disabled={loading}>{loading ? 'Loading…' : 'Refresh'}</button>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  {#if mode === 'issues'}
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">
      <div class="lg:col-span-5 panel overflow-hidden">
        <div class="p-3 border-b border-[var(--line)] font-bold text-sm">Issues ({errors.length})</div>
        {#if errors.length === 0}
          <div class="empty">Zero errors in this window!</div>
        {:else}
          <div class="divide-y divide-[var(--line)] max-h-[640px] overflow-y-auto">
            {#each errors as g}
              <button
                type="button"
                onclick={() => openIssue(g.fingerprint)}
                class="w-full text-left p-3 border-0 rounded-none {detail?.issue.fingerprint === g.fingerprint
                  ? 'bg-[#e9eddf] text-[var(--ink)]'
                  : 'bg-transparent text-[var(--ink)] hover:bg-[#f7f7ee]'}"
              >
                <div class="flex items-center justify-between gap-2">
                  <span class="font-bold text-xs text-[#a23723] truncate">{g.error_type || g.kind}</span>
                  <span class="font-mono text-xs px-2 py-0.5 rounded bg-[#f2e2dc] text-[#a23723]">{g.count}×</span>
                </div>
                <div class="text-xs mt-1 line-clamp-2">{g.message}</div>
                <div class="flex gap-3 text-[11px] font-mono text-[var(--muted)] mt-1">
                  <span>{g.sessions_affected} sessions</span>
                  <span>{g.users_affected} users</span>
                  {#if g.releases.length > 0}<span>rel: {g.releases[0]}</span>{/if}
                </div>
              </button>
            {/each}
          </div>
        {/if}
      </div>

      <div class="lg:col-span-7 panel p-4 space-y-4">
        {#if !detail}
          <div class="empty">Select an error issue to inspect symbolicated stack traces and occurrences.</div>
        {:else}
          <div>
            <div class="eyebrow">FINGERPRINT {detail.issue.fingerprint}</div>
            <h2 class="text-xl font-bold text-[#a23723]">{detail.issue.error_type}: {detail.issue.message}</h2>
            <div class="text-xs font-mono text-[var(--muted)] mt-1">
              {detail.issue.count} occurrences · {detail.issue.sessions_affected} sessions · {detail.issue.users_affected} users
            </div>
          </div>

          {#if detail.occurrences[0]?.symbolicated_stack || detail.occurrences[0]?.raw_stack}
            <div>
              <div class="eyebrow">STACK TRACE ({detail.occurrences[0].symbolicated_stack ? 'SYMBOLICATED' : 'RAW'})</div>
              <pre class="max-w-full max-h-60 text-xs font-mono">{detail.occurrences[0].symbolicated_stack || detail.occurrences[0].raw_stack}</pre>
            </div>
          {/if}

          <div>
            <div class="eyebrow">RECENT OCCURRENCES ({detail.occurrences.length})</div>
            <div class="table-scroll">
              <table>
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Release</th>
                    <th>URL</th>
                    <th>Session</th>
                  </tr>
                </thead>
                <tbody>
                  {#each detail.occurrences.slice(0, 20) as o}
                    <tr>
                      <td class="time">{new Date(o.ts).toLocaleString()}</td>
                      <td class="font-mono text-xs">{o.release || '—'}</td>
                      <td class="text-xs">{o.url || '—'}</td>
                      <td>
                        {#if o.session_id}
                          <button type="button" onclick={() => onOpenSession(o.session_id)} class="py-1 px-2 text-xs">
                            Inspect {o.session_id.slice(0, 8)}
                          </button>
                        {/if}
                      </td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          </div>
        {/if}
      </div>
    </div>
  {:else}
    <div class="panel overflow-hidden">
      <div class="p-3 border-b border-[var(--line)] font-bold text-sm">
        Clustered {patternSource} Templates ({patterns.length})
      </div>
      {#if patterns.length === 0}
        <div class="empty">No patterns found in this window.</div>
      {:else}
        <div class="table-scroll">
          <table>
            <thead>
              <tr>
                <th>Template</th>
                <th>Count</th>
                <th>Sessions</th>
                <th>Sample</th>
              </tr>
            </thead>
            <tbody>
              {#each patterns as p}
                <tr>
                  <td class="font-mono text-xs font-bold">{p.template}</td>
                  <td class="font-mono">{p.count}</td>
                  <td class="font-mono">{p.sessions_affected}</td>
                  <td class="text-xs text-[var(--muted)]">{p.sample}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
    </div>
  {/if}
</div>
