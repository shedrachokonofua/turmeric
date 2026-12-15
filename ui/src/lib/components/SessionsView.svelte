<script lang="ts">
  import { Tabs, Collapsible } from 'bits-ui';
  import ReplayPlayer from './ReplayPlayer.svelte';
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
    onSelectSession,
  }: {
    api: TurmericApi;
    projectId: string;
    since: string;
    initialSessionId?: string;
    onSelectSession?: (sid: string, replace?: boolean) => void;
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
  let replayLoadedFor = $state('');
  let replayLoading = $state(false);
  let replayError = $state('');
  let loadingDetail = $state(false);
  let errMsg = $state('');
  let copiedDossier = $state(false);
  let seekAt=$state(0);
  let subTab = $state('timeline');
  let networkFilter = $state<'all' | 'errors'>('all');
  let groupPolls = $state(true);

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
      if (initialSessionId) {
        if (initialSessionId !== selectedId || (!detail && !loadingDetail)) await selectSession(initialSessionId, false);
      } else if (res.sessions.length > 0) {
        const keep = res.sessions.find((s) => s.session_id === selectedId);
        await selectSession(keep ? keep.session_id : res.sessions[0].session_id, true, true);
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

  async function selectSession(sid: string, syncUrl = true, replace = false) {
    if (selectedId !== sid) {detail = null; replayLoading = false;}
    selectedId = sid;
    seekAt=sid===initialSessionId?Number(new URLSearchParams(window.location.search).get('at_ms')):0;
    if(seekAt) subTab='replay';
    networkFilter = 'all';
    if (syncUrl) {
      onSelectSession?.(sid, replace);
    }
    loadingDetail = true;
    errMsg = '';
    const summaryHint = sessions.find((s) => s.session_id === sid);
    try {
      const d=await api.sessionDetail(projectId,sid);
      if(selectedId!==sid)return;
      detail=d;
      dossier=d.dossier;
      rootCause=d.root_cause;
      replayEvents = [];
      replayLoadedFor = '';
      replayError = '';
      if (subTab === 'replay' && (summaryHint?.replay_chunks ?? d.summary.replay_chunks) > 0) {
        void loadReplay(sid);
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      if (selectedId === sid) loadingDetail = false;
    }
  }

  async function loadReplay(sid: string) {
    if (!projectId || !sid || replayLoadedFor === sid) return;
    replayLoading = true;
    replayError = '';
    try {
      const evs = await api.sessionReplayNdjson(projectId, sid);
      if (selectedId === sid) {
        replayEvents = evs;
        replayLoadedFor = sid;
      }
    } catch (e) {
      if (selectedId === sid) {
        replayError = e instanceof Error ? e.message : String(e);
      }
    } finally {
      if (selectedId === sid) {
        replayLoading = false;
      }
    }
  }

  $effect(() => {
    if (
      subTab === 'replay' &&
      selectedId &&
      detail &&
      detail.summary.replay_chunks > 0 &&
      replayLoadedFor !== selectedId &&
      !replayLoading &&
      !replayError
    ) {
      void loadReplay(selectedId);
    }
  });

  type GroupedNetworkRow = {
    method: string;
    status: number | null;
    initiator: string;
    path: string;
    url: string;
    error: string;
    trace_id: string;
    count: number;
    avg_ms: number;
    max_ms: number;
    is_err: boolean;
  };

  function groupNetworkRows(
    rows: SessionDetail['network'],
    collapsePolls: boolean,
  ): GroupedNetworkRow[] {
    const out: GroupedNetworkRow[] = [];
    for (const n of rows) {
      const isErr = (n.status ?? 0) >= 400 || Boolean(n.error);
      const endpoint = n.path || n.url;
      const prev = out[out.length - 1];
      if (
        collapsePolls &&
        !isErr &&
        prev &&
        !prev.is_err &&
        prev.method === n.method &&
        prev.status === n.status &&
        prev.path === endpoint
      ) {
        const nextCount = prev.count + 1;
        prev.avg_ms = (prev.avg_ms * prev.count + n.duration_ms) / nextCount;
        prev.max_ms = Math.max(prev.max_ms, n.duration_ms);
        prev.count = nextCount;
        if (!prev.trace_id && n.trace_id) prev.trace_id = n.trace_id;
      } else {
        out.push({
          method: n.method,
          status: n.status,
          initiator: n.initiator,
          path: endpoint,
          url: n.url,
          error: n.error,
          trace_id: n.trace_id,
          count: 1,
          avg_ms: n.duration_ms,
          max_ms: n.duration_ms,
          is_err: isErr,
        });
      }
    }
    return out;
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

  $effect(() => {
    if (!loadingList && initialSessionId && initialSessionId !== selectedId && projectId) {
      void selectSession(initialSessionId, false);
    }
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
              ? 'pill-active'
              : 'bg-transparent border-theme text-muted hover-ink'}"
          >
            {f.label}
          </button>
        {/each}
        <span class="ml-auto text-[11px] font-mono text-muted self-center">
          {sessions.length}
        </span>
      </div>
    </div>

    <div class="card divide-theme max-h-[75vh] overflow-y-auto">
      {#if loadingList && sessions.length === 0}
        <div class="p-8 text-center text-xs text-muted">Loading sessions…</div>
      {:else if sessions.length === 0}
        <div class="p-8 text-center text-xs text-muted">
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
              ? 'list-row-active border-l-2'
              : 'bg-transparent hover-surface'}"
          >
            <div class="flex items-start justify-between gap-2">
              <div class="font-mono text-xs font-medium text-ink truncate">
                {entry}{exit && exit !== entry ? ` → ${exit}` : ''}
              </div>
              <span class="text-[11px] font-mono text-muted shrink-0">
                {relTime(s.end)}
              </span>
            </div>

            <div class="mt-1.5 flex items-center gap-2 text-[11px] text-muted">
              <span>{user.label}</span>
              {#if user.cookieless}
                <span class="text-[10px] text-muted">(cookieless)</span>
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
      <div class="alert-danger">
        {errMsg}
      </div>
    {/if}

    {#if loadingDetail && !detail}
      <div class="card p-12 text-center text-sm text-muted">Loading session…</div>
    {:else if detail && dossier}
      {@const s = detail.summary}
      {@const entry = shortPath(s.entry_url)}
      {@const exit = shortPath(s.exit_url)}

      <div class="card p-5 space-y-4">
        <div class="flex flex-wrap items-start justify-between gap-4">
          <div class="space-y-1 min-w-0">
            <div class="flex items-center gap-2 flex-wrap">
              <span class="font-mono text-sm font-semibold text-ink">
                {entry}{exit && exit !== entry ? ` → ${exit}` : ''}
              </span>
              {#if s.error_count > 0 || s.network_error_count > 0}
                <span class="badge badge-danger">Needs attention</span>
              {:else}
                <span class="badge badge-success">Clean session</span>
              {/if}
            </div>
            <div class="text-xs text-muted flex flex-wrap items-center gap-2 font-mono">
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
                <Check class="w-3.5 h-3.5 text-success" />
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
            <div class="text-lg font-semibold font-mono text-ink">
              {Math.max(s.event_count, detail.events.length).toLocaleString()}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Pageviews</div>
            <div class="text-lg font-semibold font-mono text-ink">
              {s.pageview_count.toLocaleString()}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Network</div>
            <div class="text-lg font-semibold font-mono {s.network_error_count > 0 ? 'text-danger' : 'text-ink'}">
              {Math.max(s.network_count, detail.network.length).toLocaleString()}{s.network_error_count > 0 ? ` (${s.network_error_count} failed)` : ''}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">JS Errors</div>
            <div class="text-lg font-semibold font-mono {s.error_count + s.console_error_count > 0 || detail.errors.length > 0 ? 'text-danger' : 'text-ink'}">
              {Math.max(s.error_count + s.console_error_count, detail.errors.length).toLocaleString()}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Frustration</div>
            <div class="text-lg font-semibold font-mono {s.frustration_score > 0 ? 'text-accent' : 'text-ink'}">
              {s.frustration_score}
            </div>
          </div>
          <div class="card-subtle p-2.5">
            <div class="eyebrow text-[10px]">Replay</div>
            <div class="text-lg font-semibold font-mono text-ink">
              {s.replay_chunks > 0 ? `${s.replay_chunks} ch` : '—'}
            </div>
          </div>
        </div>

        {#if dossier.key_moments.length > 0}
          <div class="alert-warn space-y-1.5">
            <div class="eyebrow text-accent">Key Moments</div>
            {#each dossier.key_moments as m}
              <div class="text-xs flex items-center gap-2">
                <span class="font-mono text-accent">[{m.cite}]</span>
                <button class="font-mono text-accent underline" disabled={!s.replay_chunks} onclick={()=>{seekAt=Date.parse(s.start)+m.offset_ms;subTab='replay'}}>+{fmtDuration(m.offset_ms)}</button>
                <span class="text-ink">{m.summary}</span>
              </div>
            {/each}
          </div>
        {/if}

        <!-- Radix (Bits UI) Accessible Tabs -->
        <Tabs.Root bind:value={subTab}>
          <Tabs.List class="flex flex-wrap gap-1 border-b border-theme -mx-5 px-5 mb-4">
            {#each [
              { id: 'timeline', label: `Timeline (${dossier.entries.length})` },
              { id: 'root-cause', label: `Root Cause (${rootCause?.findings.length ?? 0})` },
              { id: 'network', label: `Network (${Math.max(s.network_count, detail.network.length).toLocaleString()})` },
              { id: 'errors', label: `JS Errors (${detail.errors.length})` },
              { id: 'replay', label: `Replay (${s.replay_chunks > 0 ? `${s.replay_chunks} ch` : '0'})` },
              { id: 'dossier', label: 'AI Dossier (MD)' },
            ] as t}
              <Tabs.Trigger
                value={t.id}
                class="tab-trigger"
              >
                {t.label}
              </Tabs.Trigger>
            {/each}
          </Tabs.List>

          <Tabs.Content value="timeline" class="divide-theme">
            {#each dossier.entries as entry (entry.cite)}
              {@const raw = rawEventForCite(entry.cite)}
              <Collapsible.Root class="py-2.5">
                <Collapsible.Trigger class="w-full text-left flex items-start gap-3 bg-transparent border-0 p-0 cursor-pointer group">
                  <span class="font-mono text-[11px] text-muted w-16 shrink-0 pt-0.5">
                    +{fmtDuration(entry.offset_ms)}
                  </span>
                  <span class="badge shrink-0 {channelBadge(entry.channel, entry.severity)}">
                    {entry.channel}
                  </span>
                  <div class="flex-1 min-w-0">
                    <div class="text-sm text-ink group-hover:text-amber-600 transition-colors">
                      {entry.headline}
                    </div>
                    {#if entry.detail && !entry.detail.startsWith('url=')}
                      <div class="text-xs font-mono text-muted mt-0.5 truncate">
                        {entry.detail}
                      </div>
                    {/if}
                  </div>
                  {#if entry.trace_id}
                    <span class="badge badge-info font-mono shrink-0">
                      trace:{entry.trace_id.slice(0, 8)}
                    </span>
                  {/if}
                  <ChevronRight class="w-4 h-4 text-muted shrink-0 mt-0.5 group-data-[state=open]:rotate-90 transition-transform" />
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
              <div class="py-10 text-center text-sm text-muted">
                No frustrated clicks, failing network requests, or uncaught exceptions detected in this session.
              </div>
            {:else}
              <div class="space-y-3">
                {#each rootCause.findings as f}
                  <div class="card-subtle p-4 space-y-2.5">
                    <div class="flex items-center justify-between gap-2">
                      <span class="font-semibold text-sm text-ink">{f.summary}</span>
                      <span class="badge badge-warn font-mono shrink-0">
                        {f.category} · {f.provenance}
                      </span>
                    </div>
                    <div class="space-y-1.5 pt-1">
                      {#each f.chain as step, i}
                        <div class="flex items-center gap-2.5 text-xs font-mono">
                          <span class="text-muted">{i + 1}.</span>
                          <span class="badge">{step.layer}</span>
                          <span class="text-ink">{step.description}</span>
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

          <Tabs.Content value="network" class="space-y-3">
            {@const failedNet = detail.network.filter((n) => (n.status ?? 0) >= 400 || Boolean(n.error))}
            {@const baseNet = networkFilter === 'errors' ? failedNet : detail.network}
            {@const groupedNet = groupNetworkRows(baseNet, groupPolls && networkFilter === 'all')}
            {@const totalNet = Math.max(s.network_count, detail.network.length)}
            {#if detail.network.length === 0}
              <div class="py-10 text-center text-sm text-muted">
                No network requests recorded in this session.
              </div>
            {:else}
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex items-center gap-2 flex-wrap">
                  <div class="seg-group">
                    <button
                      type="button"
                      onclick={() => (networkFilter = 'all')}
                      class="seg-btn {networkFilter === 'all' ? 'seg-btn-active' : ''}"
                    >
                      All ({detail.network.length})
                    </button>
                    <button
                      type="button"
                      onclick={() => (networkFilter = 'errors')}
                      class="seg-btn {networkFilter === 'errors' ? 'seg-btn-active' : ''}"
                    >
                      Failed ({failedNet.length})
                    </button>
                  </div>
                  {#if networkFilter === 'all'}
                    <button
                      type="button"
                      onclick={() => (groupPolls = !groupPolls)}
                      class="pill {groupPolls ? 'pill-active' : ''}"
                      title="Collapse consecutive identical 200 OK polling calls into one row"
                    >
                      {groupPolls ? `Polls grouped (${groupedNet.length} rows)` : 'Group polls'}
                    </button>
                  {/if}
                </div>
                {#if totalNet > detail.network.length}
                  <div class="text-xs text-muted">
                    Showing {detail.network.length.toLocaleString()} of {totalNet.toLocaleString()} requests (all failed requests prioritized)
                  </div>
                {/if}
              </div>

              {#if groupedNet.length === 0}
                <div class="py-8 text-center text-sm text-muted">
                  No failed network requests in this session.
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
                      {#each groupedNet as n}
                        <tr>
                          <td class="font-mono font-semibold text-xs">{n.method}</td>
                          <td>
                            {#if n.is_err}
                              <span class="badge font-mono badge-danger">{n.status ?? 'ERR'}</span>
                            {:else if n.status != null}
                              <span class="badge font-mono badge-success">{n.status}</span>
                            {:else}
                              <span class="badge font-mono">{n.initiator || 'asset'}</span>
                            {/if}
                          </td>
                          <td class="font-mono text-xs text-ink break-all">
                            <div class="flex items-center gap-2 flex-wrap">
                              <span>{n.path}</span>
                              {#if n.count > 1}
                                <span class="badge badge-info font-mono">×{n.count}</span>
                              {/if}
                            </div>
                            {#if n.error}
                              <div class="text-[11px] text-danger mt-0.5">{n.error}</div>
                            {/if}
                          </td>
                          <td class="font-mono text-xs text-muted whitespace-nowrap">
                            {#if n.count > 1}
                              avg {Math.round(n.avg_ms)}ms · max {Math.round(n.max_ms)}ms
                            {:else}
                              {Math.round(n.avg_ms)}ms
                            {/if}
                          </td>
                          <td class="font-mono text-xs text-info">{n.trace_id ? n.trace_id.slice(0, 10) : '—'}</td>
                        </tr>
                      {/each}
                    </tbody>
                  </table>
                </div>
              {/if}
            {/if}
          </Tabs.Content>

          <Tabs.Content value="errors">
            {#if detail.errors.length === 0}
              <div class="py-10 text-center text-sm text-muted">
                No errors or console failures in this session.
              </div>
            {:else}
              <div class="space-y-3">
                {#each detail.errors as err}
                  <div class="card-subtle p-4 space-y-2">
                    <div class="flex items-center justify-between gap-2">
                      <span class="font-semibold text-sm text-danger">
                        {err.error_type || err.kind}: {err.message}
                      </span>
                      <span class="text-xs font-mono text-muted">{err.release || ''}</span>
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
            {#if s.replay_chunks === 0}
              <div class="py-10 text-center space-y-1.5">
                <div class="text-sm text-ink-2">No session replay chunks recorded for this session.</div>
                <div class="text-xs text-muted">
                  Reload the instrumented app to pick up full first-party consent and capture encrypted rrweb DOM snapshots.
                </div>
              </div>
            {:else if replayLoading}
              <div class="py-12 text-center text-sm text-muted">
                Decrypting and streaming {s.replay_chunks.toLocaleString()} replay chunks…
              </div>
            {:else if replayError}
              <div class="alert-danger flex items-center justify-between gap-3">
                <span>Failed to load session replay: {replayError}</span>
                <button
                  type="button"
                  class="btn text-xs py-1 px-2.5 shrink-0"
                  onclick={() => {
                    replayError = '';
                    replayLoadedFor = '';
                    void loadReplay(selectedId);
                  }}
                >
                  Retry
                </button>
              </div>
            {:else if replayEvents.length === 0}
              <div class="py-10 text-center text-sm text-muted">
                Replay chunks were indexed ({s.replay_chunks}), but no playable frames were returned.
              </div>
            {:else}
              <ReplayPlayer {seekAt} events={replayEvents} />
            {/if}
          </Tabs.Content>

          <Tabs.Content value="dossier">
            <pre class="code-block max-h-[560px]">{dossier.markdown}</pre>
          </Tabs.Content>
        </Tabs.Root>
      </div>
    {:else}
      <div class="card p-12 text-center text-sm text-muted">
        Select a session on the left to inspect its full timeline, errors, network calls, and AI dossier.
      </div>
    {/if}
  </div>
</div>
EOF'