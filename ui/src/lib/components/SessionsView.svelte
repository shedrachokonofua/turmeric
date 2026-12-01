<script lang="ts">
  import { Tabs, Collapsible } from 'bits-ui';
  import { Check, ChevronRight, Copy, Download, RefreshCw } from '@lucide/svelte';
  import type {
    TurmericApi,
    SessionSummary,
    SessionDetail,
    SessionDossier,
    RootCauseReport,
  } from '../api';

  let {
    api,
    projectId,
    since,
    initialSessionId = '',
  }: {
    api: TurmericApi;
    projectId: string;
    since: string;
    initialSessionId?: string;
  } = $props();

  let sessions = $state<SessionSummary[]>([]);
  let loadingList = $state(false);
  let filterMode = $state<'all' | 'errors' | 'frustrated' | 'replay'>('all');
  let urlFilter = $state('');

  let selectedId = $state('');
  let detail = $state<SessionDetail | null>(null);
  let dossier = $state<SessionDossier | null>(null);
  let rootCause = $state<RootCauseReport | null>(null);
  let replayEvents = $state<unknown[]>([]);
  let replayIndex = $state(0);
  let loadingDetail = $state(false);
  let errMsg = $state('');
  let copiedDossier = $state(false);
  let subTab = $state('timeline');

  function shortPath(raw: string): string {
    if (!raw) return '/';
    try {
      const u = new URL(raw);
      return u.pathname + (u.search ? u.search : '');
    } catch {
      return raw;
    }
  }

  function relTime(iso: string): string {
    const diffSec = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
    if (diffSec < 60) return `${diffSec}s ago`;
    if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
    if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
    return `${Math.floor(diffSec / 86400)}d ago`;
  }

  function fmtDuration(ms: number): string {
    if (ms < 1000) return `${ms}ms`;
    if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
    const m = Math.floor(ms / 60_000);
    const s = Math.round((ms % 60_000) / 1000);
    return `${m}m ${s}s`;
  }

  function shortUser(s: SessionSummary): { label: string; cookieless: boolean } {
    if (!s.distinct_id || s.distinct_id === s.session_id) {
      return { label: `Visitor ${s.session_id.slice(0, 8)}`, cookieless: true };
    }
    if (s.distinct_id.length > 24) {
      return { label: s.distinct_id.slice(0, 12) + '…', cookieless: false };
    }
    return { label: s.distinct_id, cookieless: false };
  }

  async function loadSessions() {
    if (!projectId) return;
    loadingList = true;
    errMsg = '';
    try {
      const res = await api.sessions(projectId, {
        since,
        has_errors: filterMode === 'errors' ? true : undefined,
        min_frustration: filterMode === 'frustrated' ? 1 : undefined,
        has_replay: filterMode === 'replay' ? true : undefined,
        url_contains: urlFilter.trim() || undefined,
        limit: 50,
      });
      sessions = res.sessions;
      if (initialSessionId && res.sessions.some((s) => s.session_id === initialSessionId)) {
        await selectSession(initialSessionId);
      } else if (res.sessions.length > 0) {
        const keep = res.sessions.find((s) => s.session_id === selectedId);
        await selectSession(keep ? keep.session_id : res.sessions[0].session_id);
      } else {
        selectedId = '';
        detail = null;
        dossier = null;
        rootCause = null;
        replayEvents = [];
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loadingList = false;
    }
  }

  async function selectSession(sid: string) {
    selectedId = sid;
    loadingDetail = true;
    errMsg = '';
    const summaryHint = sessions.find((s) => s.session_id === sid);
    try {
      const [d, dos, rc] = await Promise.all([
        api.sessionDetail(projectId, sid),
        api.sessionDossier(projectId, sid),
        api.sessionRootCause(projectId, sid),
      ]);
      detail = d;
      dossier = dos;
      rootCause = rc;
      replayIndex = 0;
      if ((summaryHint?.replay_chunks ?? d.summary.replay_chunks) > 0) {
        replayEvents = await api.sessionReplayNdjson(projectId, sid).catch(() => []);
      } else {
        replayEvents = [];
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loadingDetail = false;
    }
  }

  async function copyDossier() {
    if (!dossier) return;
    try {
      await navigator.clipboard.writeText(dossier.markdown);
      copiedDossier = true;
      setTimeout(() => (copiedDossier = false), 2000);
    } catch {
      // ignore
    }
  }

  async function downloadRepro() {
    if (!selectedId) return;
    const bundle = await api.sessionRepro(projectId, selectedId);
    const blob = new Blob([JSON.stringify(bundle, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `turmeric-repro-${selectedId.slice(0, 12)}.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  function channelBadge(channel: string, severity: string): string {
    if (severity === 'error' || channel === 'error') return 'badge-danger';
    if (severity === 'warn') return 'badge-warn';
    if (channel === 'network') return 'badge-purple';
    if (channel === 'trace') return 'badge-info';
    return '';
  }

  function rawEventForCite(cite: string): unknown | null {
    if (!detail) return null;
    if (cite.startsWith('E') && !cite.startsWith('ERR')) {
      const idx = Number(cite.slice(1)) - 1;
      return detail.events[idx] ?? null;
    }
    if (cite.startsWith('N')) {
      const idx = Number(cite.slice(1)) - 1;
      return detail.network[idx] ?? null;
    }
    if (cite.startsWith('ERR')) {
      const idx = Number(cite.slice(3)) - 1;
      return detail.errors[idx] ?? null;
    }
    return null;
  }

  $effect(() => {
    void projectId;
    void since;
    void filterMode;
    void loadSessions();
  });
</script>

<div class="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
  <!-- Left Rail: Session Queue -->
  <div class="lg:col-span-4 space-y-3">
    <div class="card p-3 space-y-2.5">
      <div class="flex gap-2">
        <input
          class="input flex-1 text-xs"
          placeholder="Filter by route (e.g. /tables)..."
          bind:value={urlFilter}
          onkeydown={(e) => e.key === 'Enter' && loadSessions()}
        />
        <button class="btn text-xs" onclick={loadSessions} disabled={loadingList}>
          <RefreshCw class="w-3.5 h-3.5 {loadingList ? 'animate-spin' : ''}" />
        </button>
      </div>
      <div class="flex flex-wrap gap-1.5">
        {#each [
          { id: 'all', label: 'All' },
          { id: 'errors', label: 'Errors' },
          { id: 'frustrated', label: 'Frustrated' },
          { id: 'replay', label: 'Replay' },
        ] as f}
          <button
            type="button"
            onclick={() => (filterMode = f.id as typeof filterMode)}
            class="px-2.5 py-1 rounded-md text-xs cursor-pointer border transition-colors {filterMode === f.id
              ? 'bg-amber-500/15 border-amber-500/40 text-amber-300 font-medium'
              : 'bg-transparent border-[#27272e] text-zinc-400 hover:text-zinc-200'}"
          >
            {f.label}
          </button>
        {/each}
        <span class="ml-auto text-[11px] font-mono text-zinc-500 self-center">
          {sessions.length}
        </span>
      </div>
    </div>

    <div class="card divide-y divide-[#27272e] max-h-[75vh] overflow-y-auto">
      {#if loadingList && sessions.length === 0}
        <div class="p-8 text-center text-xs text-zinc-500">Loading sessions…</div>
      {:else if sessions.length === 0}
        <div class="p-8 text-center text-xs text-zinc-500">
          No sessions match this filter in the selected time range.
        </div>
      {:else}
        {#each sessions as s (s.session_id)}
          {@const entry = shortPath(s.entry_url)}
          {@const exit = shortPath(s.exit_url)}
          {@const user = shortUser(s)}
          <button
            type="button"
            onclick={() => selectSession(s.session_id)}
            class="w-full text-left p-3.5 transition-colors cursor-pointer border-0 block {selectedId === s.session_id
              ? 'bg-amber-500/10 border-l-2 border-l-amber-400'
              : 'bg-transparent hover:bg-zinc-900/70'}"
          >
            <div class="flex items-start justify-between gap-2">
              <div class="font-mono text-xs font-medium text-zinc-100 truncate">
                {entry}{exit && exit !== entry ? ` → ${exit}` : ''}
              </div>
              <span class="text-[11px] font-mono text-zinc-500 shrink-0">
                {relTime(s.end)}
              </span>
            </div>

            <div class="mt-1.5 flex items-center gap-2 text-[11px] text-zinc-400">
              <span>{user.label}</span>
              {#if user.cookieless}
                <span class="text-[10px] text-zinc-500">(cookieless)</span>
              {/if}
              <span>·</span>
              <span class="font-mono">{fmtDuration(s.duration_ms)}</span>
            </div>

            <div class="mt-2 flex flex-wrap gap-1.5">
              <span class="badge">{s.pageview_count}p · {s.event_count} ev</span>
              {#if s.error_count + s.console_error_count > 0}
                <span class="badge badge-danger">
                  {s.error_count + s.console_error_count} err
                </span>
              {/if}
              {#if s.network_error_count > 0}
                <span class="badge badge-danger">{s.network_error_count} api err</span>
              {:else if s.network_count > 0}
                <span class="badge badge-purple">{s.network_count} req</span>
              {/if}
              {#if s.frustration_score > 0}
                <span class="badge badge-warn">frustration {s.frustration_score}</span>
              {/if}
              {#if s.replay_chunks > 0}
                <span class="badge badge-info">replay</span>
              {/if}
            </div>
          </button>
        {/each}
      {/if}
    </div>
  </div>

  <!-- Right Main Pane -->
  <div class="lg:col-span-8 space-y-4 min-w-0">
    {#if errMsg}
      <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3.5 text-xs text-red-300">
        {errMsg}
      </div>
    {/if}

    {#if loadingDetail && !detail}
      <div class="card p-12 text-center text-sm text-zinc-400">Loading session…</div>
    {:else if detail && dossier}
      {@const s = detail.summary}
      {@const entry = shortPath(s.entry_url)}
      {@const exit = shortPath(s.exit_url)}

      <div class="card p-5 space-y-4">
        <div class="flex flex-wrap items-start justify-between gap-4">
          <div class="space-y-1 min-w-0">
            <div class="flex items-center gap-2 flex-wrap">
              <span class="font-mono text-sm font-semibold text-zinc-100">
                {entry}{exit && exit !== entry ? ` → ${exit}` : ''}
              </span>
              {#if s.error_count > 0 || s.network_error_count > 0}
                <span class="badge badge-danger">Needs attention</span>
              {:else}
                <span class="badge badge-success">Clean session</span>
              {/if}
            </div>
            <div class="text-xs text-zinc-400 flex flex-wrap items-center gap-2 font-mono">
              <span>{s.session_id}</span>
              <span>·</span>
              <span>{new Date(s.start).toLocaleString()}</span>
              <span>·</span>
              <span>{fmtDuration(s.duration_ms)}</span>
            </div>
          </div>

          <div class="flex items-center gap-2 shrink-0">
            <button class="btn text-xs" onclick={copyDossier}>
              {#if copiedDossier}
                <Check class="w-3.5 h-3.5 text-emerald-400" />
                <span>Copied</span>
              {:else}
                <Copy class="w-3.5 h-3.5" />
                <span>Copy AI Dossier</span>
              {/if}
            </button>
            <button class="btn btn-primary text-xs" onclick={downloadRepro}>
              <Download class="w-3.5 h-3.5" />
              <span>Export Repro</span>
            </button>
          </div>
        </div>

        <div class="grid grid-cols-3 sm:grid-cols-6 gap-2.5">
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Events</div>
            <div class="text-lg font-semibold font-mono text-zinc-100">{detail.events.length}</div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Pageviews</div>
            <div class="text-lg font-semibold font-mono text-zinc-100">{s.pageview_count}</div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Network</div>
            <div class="text-lg font-semibold font-mono {s.network_error_count > 0 ? 'text-red-400' : 'text-zinc-100'}">
              {detail.network.length}{s.network_error_count > 0 ? ` (${s.network_error_count} err)` : ''}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Errors</div>
            <div class="text-lg font-semibold font-mono {detail.errors.length > 0 ? 'text-red-400' : 'text-zinc-100'}">
              {detail.errors.length}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Frustration</div>
            <div class="text-lg font-semibold font-mono {s.frustration_score > 0 ? 'text-amber-400' : 'text-zinc-100'}">
              {s.frustration_score}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Replay</div>
            <div class="text-lg font-semibold font-mono text-zinc-100">
              {s.replay_chunks > 0 ? `${s.replay_chunks} ch` : '—'}
            </div>
          </div>
        </div>

        {#if dossier.key_moments.length > 0}
          <div class="rounded-lg border border-amber-500/30 bg-amber-500/8 p-3.5 space-y-1.5">
            <div class="eyebrow text-amber-400">Key Moments</div>
            {#each dossier.key_moments as m}
              <div class="text-xs flex items-center gap-2">
                <span class="font-mono text-amber-300">[{m.cite}]</span>
                <span class="font-mono text-zinc-400">+{fmtDuration(m.offset_ms)}</span>
                <span class="text-zinc-100">{m.summary}</span>
              </div>
            {/each}
          </div>
        {/if}

        <!-- Radix (Bits UI) Accessible Tabs -->
        <Tabs.Root bind:value={subTab}>
          <Tabs.List class="flex flex-wrap gap-1 border-b border-[#27272e] -mx-5 px-5 mb-4">
            {#each [
              { id: 'timeline', label: `Timeline (${dossier.entries.length})` },
              { id: 'root-cause', label: `Root Cause (${rootCause?.findings.length ?? 0})` },
              { id: 'network', label: `Network (${detail.network.length})` },
              { id: 'errors', label: `Errors (${detail.errors.length})` },
              { id: 'replay', label: `Replay (${replayEvents.length})` },
              { id: 'dossier', label: 'AI Dossier (MD)' },
            ] as t}
              <Tabs.Trigger
                value={t.id}
                class="px-3.5 py-2 text-xs font-medium cursor-pointer border-0 border-b-2 transition-colors bg-transparent border-b-transparent text-zinc-400 hover:text-zinc-200 data-[state=active]:border-b-amber-400 data-[state=active]:text-amber-300"
              >
                {t.label}
              </Tabs.Trigger>
            {/each}
          </Tabs.List>

          <Tabs.Content value="timeline" class="divide-y divide-[#27272e]">
            {#each dossier.entries as entry (entry.cite)}
              {@const raw = rawEventForCite(entry.cite)}
              <Collapsible.Root class="py-2.5">
                <Collapsible.Trigger class="w-full text-left flex items-start gap-3 bg-transparent border-0 p-0 cursor-pointer group">
                  <span class="font-mono text-[11px] text-zinc-500 w-16 shrink-0 pt-0.5">
                    +{fmtDuration(entry.offset_ms)}
                  </span>
                  <span class="badge shrink-0 {channelBadge(entry.channel, entry.severity)}">
                    {entry.channel}
                  </span>
                  <div class="flex-1 min-w-0">
                    <div class="text-sm text-zinc-100 group-hover:text-amber-300 transition-colors">
                      {entry.headline}
                    </div>
                    {#if entry.detail && !entry.detail.startsWith('url=')}
                      <div class="text-xs font-mono text-zinc-400 mt-0.5 truncate">
                        {entry.detail}
                      </div>
                    {/if}
                  </div>
                  {#if entry.trace_id}
                    <span class="badge badge-info font-mono shrink-0">
                      trace:{entry.trace_id.slice(0, 8)}
                    </span>
                  {/if}
                  <ChevronRight class="w-4 h-4 text-zinc-500 shrink-0 mt-0.5 group-data-[state=open]:rotate-90 transition-transform" />
                </Collapsible.Trigger>
                {#if raw}
                  <Collapsible.Content>
                    <pre class="code-block mt-2.5 max-h-72">{JSON.stringify(raw, null, 2)}</pre>
                  </Collapsible.Content>
                {/if}
              </Collapsible.Root>
            {/each}
          </Tabs.Content>

          <Tabs.Content value="root-cause">
            {#if !rootCause || rootCause.findings.length === 0}
              <div class="py-10 text-center text-sm text-zinc-400">
                No frustrated clicks, failing network requests, or uncaught exceptions detected in this session.
              </div>
            {:else}
              <div class="space-y-3">
                {#each rootCause.findings as f}
                  <div class="card-subtle p-4 space-y-2.5">
                    <div class="flex items-center justify-between gap-2">
                      <span class="font-semibold text-sm text-zinc-100">{f.summary}</span>
                      <span class="badge badge-warn font-mono shrink-0">
                        {f.category} · {Math.round(f.confidence * 100)}%
                      </span>
                    </div>
                    <div class="space-y-1.5 pt-1">
                      {#each f.chain as step, i}
                        <div class="flex items-center gap-2.5 text-xs font-mono">
                          <span class="text-zinc-500">{i + 1}.</span>
                          <span class="badge">{step.layer}</span>
                          <span class="text-zinc-200">{step.description}</span>
                          {#if step.trace_id}
                            <span class="badge badge-info">trace:{step.trace_id.slice(0, 8)}</span>
                          {/if}
                        </div>
                      {/each}
                    </div>
                  </div>
                {/each}
              </div>
            {/if}
          </Tabs.Content>

          <Tabs.Content value="network">
            {#if detail.network.length === 0}
              <div class="py-10 text-center text-sm text-zinc-400">
                No network requests recorded in this session.
              </div>
            {:else}
              <div class="overflow-x-auto">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>Method</th>
                      <th>Status</th>
                      <th>Endpoint</th>
                      <th>Duration</th>
                      <th>Trace</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.network as n}
                      <tr>
                        <td class="font-mono font-semibold text-xs">{n.method}</td>
                        <td>
                          <span class="badge font-mono {(n.status ?? 0) >= 400 || n.error ? 'badge-danger' : 'badge-success'}">
                            {n.status ?? 'ERR'}
                          </span>
                        </td>
                        <td class="font-mono text-xs text-zinc-200 break-all">{n.path || n.url}</td>
                        <td class="font-mono text-xs text-zinc-400">{Math.round(n.duration_ms)}ms</td>
                        <td class="font-mono text-xs text-blue-300">{n.trace_id ? n.trace_id.slice(0, 10) : '—'}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}
          </Tabs.Content>

          <Tabs.Content value="errors">
            {#if detail.errors.length === 0}
              <div class="py-10 text-center text-sm text-zinc-400">
                No errors or console failures in this session.
              </div>
            {:else}
              <div class="space-y-3">
                {#each detail.errors as err}
                  <div class="card-subtle p-4 space-y-2">
                    <div class="flex items-center justify-between gap-2">
                      <span class="font-semibold text-sm text-red-300">
                        {err.error_type || err.kind}: {err.message}
                      </span>
                      <span class="text-xs font-mono text-zinc-500">{err.release || ''}</span>
                    </div>
                    {#if err.symbolicated_stack || err.raw_stack}
                      <pre class="code-block max-h-64">{err.symbolicated_stack || err.raw_stack}</pre>
                    {/if}
                  </div>
                {/each}
              </div>
            {/if}
          </Tabs.Content>

          <Tabs.Content value="replay">
            {#if replayEvents.length === 0}
              <div class="py-10 text-center space-y-1.5">
                <div class="text-sm text-zinc-300">No session replay chunks recorded for this session.</div>
                <div class="text-xs text-zinc-500">
                  Reload Orion or Cicada to pick up the new full first-party capture cookie and record encrypted rrweb DOM snapshots.
                </div>
              </div>
            {:else}
              <div class="space-y-3">
                <div class="flex items-center gap-3">
                  <input
                    type="range"
                    min="0"
                    max={Math.max(0, replayEvents.length - 1)}
                    bind:value={replayIndex}
                    class="flex-1 accent-amber-500"
                  />
                  <span class="font-mono text-xs text-zinc-400">
                    Event {replayIndex + 1} / {replayEvents.length}
                  </span>
                </div>
                <pre class="code-block max-h-[420px]">{JSON.stringify(replayEvents[replayIndex], null, 2)}</pre>
              </div>
            {/if}
          </Tabs.Content>

          <Tabs.Content value="dossier">
            <pre class="code-block max-h-[560px]">{dossier.markdown}</pre>
          </Tabs.Content>
        </Tabs.Root>
      </div>
    {:else}
      <div class="card p-12 text-center text-sm text-zinc-400">
        Select a session on the left to inspect its full timeline, errors, network calls, and AI dossier.
      </div>
    {/if}
  </div>
</div>
EOF'