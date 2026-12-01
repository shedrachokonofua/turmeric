<script lang="ts">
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
  let loading = $state(false);
  let error = $state('');

  // Filters
  let hasErrors = $state(false);
  let hasReplay = $state(false);
  let minFrustration = $state(0);
  let urlContains = $state('');

  // Active session inspection
  let selectedId = $state('');
  let detail = $state<SessionDetail | null>(null);
  let dossier = $state<SessionDossier | null>(null);
  let rootCause = $state<RootCauseReport | null>(null);
  let replayEvents = $state<unknown[]>([]);
  let replayIndex = $state(0);
  let detailLoading = $state(false);
  let subTab = $state<'dossier' | 'root_cause' | 'replay' | 'network' | 'errors' | 'traces'>('dossier');
  let copied = $state(false);

  async function loadList() {
    if (!projectId) return;
    loading = true;
    error = '';
    try {
      const res = await api.sessions(projectId, {
        since,
        has_errors: hasErrors || undefined,
        has_replay: hasReplay || undefined,
        min_frustration: minFrustration > 0 ? minFrustration : undefined,
        url_contains: urlContains.trim() || undefined,
        limit: 50,
      });
      sessions = res.sessions;
      if (initialSessionId && !selectedId) {
        await inspectSession(initialSessionId);
      } else if (!selectedId && sessions.length > 0) {
        await inspectSession(sessions[0].session_id);
      }
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function inspectSession(sid: string) {
    selectedId = sid;
    detailLoading = true;
    detail = null;
    dossier = null;
    rootCause = null;
    replayEvents = [];
    replayIndex = 0;
    try {
      const [d, dos, rc] = await Promise.all([
        api.sessionDetail(projectId, sid),
        api.sessionDossier(projectId, sid),
        api.sessionRootCause(projectId, sid),
      ]);
      detail = d;
      dossier = dos;
      rootCause = rc;
      if (d.summary.replay_chunks > 0) {
        replayEvents = await api.sessionReplayNdjson(projectId, sid);
      }
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
    } finally {
      detailLoading = false;
    }
  }

  async function downloadRepro() {
    if (!selectedId) return;
    const bundle = await api.sessionRepro(projectId, selectedId);
    const blob = new Blob([JSON.stringify(bundle, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `turmeric-repro-${selectedId}.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  async function copyMarkdown() {
    if (!dossier) return;
    await navigator.clipboard.writeText(dossier.markdown);
    copied = true;
    setTimeout(() => (copied = false), 1800);
  }

  function fmtMs(ms: number): string {
    if (ms < 1000) return `${Math.round(ms)}ms`;
    return `${(ms / 1000).toFixed(1)}s`;
  }

  $effect(() => {
    void projectId;
    void since;
    selectedId = '';
    void loadList();
  });

  $effect(() => {
    if (initialSessionId && initialSessionId !== selectedId && projectId) {
      void inspectSession(initialSessionId);
    }
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 flex flex-wrap items-center gap-3">
    <input
      type="text"
      bind:value={urlContains}
      placeholder="Filter URL substring..."
      class="w-56 text-sm"
      onkeydown={(e) => e.key === 'Enter' && loadList()}
    />
    <label class="flex items-center gap-1.5 text-xs cursor-pointer">
      <input type="checkbox" bind:checked={hasErrors} onchange={loadList} class="w-auto" />
      Has errors
    </label>
    <label class="flex items-center gap-1.5 text-xs cursor-pointer">
      <input type="checkbox" bind:checked={hasReplay} onchange={loadList} class="w-auto" />
      Has replay
    </label>
    <label class="flex items-center gap-1.5 text-xs">
      Min frustration
      <input type="number" min="0" max="100" bind:value={minFrustration} class="w-16 text-xs py-1 px-2" />
    </label>
    <button onclick={loadList} disabled={loading}>{loading ? 'Loading...' : 'Refresh'}</button>
    <span class="text-xs font-mono text-[var(--muted)] ml-auto">{sessions.length} sessions</span>
  </div>

  {#if error}
    <div class="panel error">{error}</div>
  {/if}

  <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">
    <!-- Left: Session List -->
    <div class="lg:col-span-5 panel overflow-hidden">
      <div class="p-3 border-b border-[var(--line)] flex items-center justify-between">
        <strong class="text-sm">Sessions</strong>
        <span class="text-xs font-mono text-[var(--muted)]">Ranked by latest activity</span>
      </div>
      {#if sessions.length === 0}
        <div class="empty">No sessions captured in this window yet. Browse Orion or Cicada to stream telemetry!</div>
      {:else}
        <div class="divide-y divide-[var(--line)] max-h-[680px] overflow-y-auto">
          {#each sessions as s}
            <button
              type="button"
              onclick={() => inspectSession(s.session_id)}
              class="w-full text-left p-3 border-0 rounded-none transition-colors {selectedId === s.session_id
                ? 'bg-[#e9eddf] text-[var(--ink)]'
                : 'bg-transparent text-[var(--ink)] hover:bg-[#f7f7ee]'}"
            >
              <div class="flex items-center justify-between gap-2">
                <span class="font-mono text-xs font-bold truncate">{s.session_id.slice(0, 14)}…</span>
                <div class="flex items-center gap-1.5 shrink-0">
                  {#if s.in_progress}
                    <span class="px-1.5 py-0.5 text-[10px] font-mono rounded bg-[#57935a] text-white">LIVE</span>
                  {/if}
                  {#if s.replay_chunks > 0}
                    <span class="px-1.5 py-0.5 text-[10px] font-mono rounded bg-[#263b32] text-white">REPLAY</span>
                  {/if}
                  <span
                    class="px-1.5 py-0.5 text-[10px] font-mono rounded {s.notability >= 50
                      ? 'bg-[#c66924] text-white'
                      : 'bg-[#e9eddf] text-[var(--ink)]'}"
                  >
                    score {s.notability}
                  </span>
                </div>
              </div>
              <div class="text-xs text-[var(--muted)] truncate mt-1">{s.exit_url || s.entry_url || '(no url)'}</div>
              <div class="flex flex-wrap gap-3 text-[11px] font-mono text-[var(--muted)] mt-1.5">
                <span>{fmtMs(s.duration_ms)}</span>
                <span>{s.event_count} ev</span>
                {#if s.error_count > 0}
                  <span class="text-[#a23723] font-bold">{s.error_count} err</span>
                {/if}
                {#if s.network_error_count > 0}
                  <span class="text-[#c66924] font-bold">{s.network_error_count} net err</span>
                {/if}
                {#if s.frustration_score > 0}
                  <span class="text-[#a7551b]">frust {s.frustration_score}</span>
                {/if}
              </div>
            </button>
          {/each}
        </div>
      {/if}
    </div>

    <!-- Right: Session Inspector -->
    <div class="lg:col-span-7 panel overflow-hidden">
      {#if !selectedId}
        <div class="empty">Select a session to inspect its AI Dossier, Root Cause chain, Replay, Network, and OTel traces.</div>
      {:else if detailLoading}
        <div class="empty">Loading session intelligence…</div>
      {:else if detail}
        <div class="p-4 border-b border-[var(--line)] flex flex-wrap items-center justify-between gap-2">
          <div>
            <div class="font-mono text-xs text-[var(--muted)]">SESSION {detail.summary.session_id}</div>
            <div class="text-sm font-bold mt-0.5">
              {detail.summary.distinct_id || 'anonymous'} · {fmtMs(detail.summary.duration_ms)} ·
              {detail.events.length} events · {detail.network.length} requests · {detail.traces.length} OTel spans
            </div>
          </div>
          <div class="flex gap-2">
            <button onclick={copyMarkdown}>{copied ? 'Copied!' : 'Copy AI Dossier'}</button>
            <button onclick={downloadRepro}>Export Repro Bundle</button>
          </div>
        </div>

        <div class="flex flex-wrap gap-1 px-4 pt-3 border-b border-[var(--line)] bg-[#f8f8f0]">
          {#each [
            ['dossier', 'AI Dossier'],
            ['root_cause', `Root Cause (${rootCause?.findings.length ?? 0})`],
            ['replay', `Replay (${replayEvents.length})`],
            ['network', `Network (${detail.network.length})`],
            ['errors', `Errors (${detail.errors.length})`],
            ['traces', `OTel Traces (${detail.traces.length})`],
          ] as [id, label]}
            <button
              type="button"
              onclick={() => (subTab = id as typeof subTab)}
              class="px-3 py-1.5 text-xs font-mono border-0 rounded-t {subTab === id
                ? 'bg-[#fffef8] text-[var(--ink)] font-bold border-t-2 border-[var(--accent)]'
                : 'bg-transparent text-[var(--muted)] hover:text-[var(--ink)]'}"
            >
              {label}
            </button>
          {/each}
        </div>

        <div class="p-4 max-h-[580px] overflow-y-auto space-y-3">
          {#if subTab === 'dossier' && dossier}
            {#if dossier.key_moments.length > 0}
              <div class="space-y-1.5">
                <div class="eyebrow">KEY MOMENTS</div>
                {#each dossier.key_moments as m}
                  <div class="p-2.5 rounded border border-[var(--line)] bg-[#f8f8f0] text-xs flex justify-between gap-2">
                    <span><strong>[{m.kind}]</strong> {m.summary}</span>
                    <span class="font-mono text-[var(--muted)]">+{fmtMs(m.offset_ms)}</span>
                  </div>
                {/each}
              </div>
            {/if}
            <div>
              <div class="eyebrow">MARKDOWN DOSSIER (READY FOR AI AGENTS)</div>
              <pre class="max-w-full max-h-[420px] whitespace-pre-wrap text-xs font-mono p-3 rounded border border-[var(--line)]">{dossier.markdown}</pre>
            </div>

          {:else if subTab === 'root_cause' && rootCause}
            {#if rootCause.findings.length === 0}
              <div class="empty">No click-to-error root cause chains detected in this session.</div>
            {:else}
              {#each rootCause.findings as f}
                <div class="p-3 rounded border border-[var(--line)] bg-[#fffdf5] space-y-2">
                  <div class="flex items-center justify-between">
                    <span class="font-bold text-sm text-[#a23723]">{f.summary}</span>
                    <span class="font-mono text-xs px-2 py-0.5 rounded bg-[#e9eddf]">
                      {Math.round(f.confidence * 100)}% conf · {f.category}
                    </span>
                  </div>
                  <div class="space-y-1 pl-3 border-l-2 border-[var(--accent)]">
                    {#each f.chain as link}
                      <div class="text-xs font-mono">
                        <span class="uppercase text-[10px] px-1.5 py-0.5 rounded bg-[#e9eddf] mr-1.5">{link.layer}</span>
                        <span>{link.description}</span>
                        {#if link.trace_id}
                          <span class="text-[var(--muted)] ml-1">trace={link.trace_id.slice(0, 12)}</span>
                        {/if}
                      </div>
                    {/each}
                  </div>
                </div>
              {/each}
            {/if}

          {:else if subTab === 'replay'}
            {#if replayEvents.length === 0}
              <div class="empty">
                No rrweb replay chunks stored for this session yet.
                (In opt-in mode, set cookie <code>turmeric_consent=analytics,replay,network</code> to enable DOM replay.)
              </div>
            {:else}
              <div class="space-y-3">
                <div class="flex items-center gap-3">
                  <input
                    type="range"
                    min="0"
                    max={Math.max(0, replayEvents.length - 1)}
                    bind:value={replayIndex}
                    class="flex-1"
                  />
                  <span class="font-mono text-xs">{replayIndex + 1} / {replayEvents.length} rrweb frames</span>
                </div>
                <pre class="max-w-full max-h-[380px] text-[11px] font-mono p-3 rounded border border-[var(--line)]">{JSON.stringify(replayEvents[replayIndex], null, 2)}</pre>
              </div>
            {/if}

          {:else if subTab === 'network'}
            {#if detail.network.length === 0}
              <div class="empty">No network requests captured in this session.</div>
            {:else}
              <div class="table-scroll">
                <table>
                  <thead>
                    <tr>
                      <th>Method</th>
                      <th>Status</th>
                      <th>Path</th>
                      <th>Duration</th>
                      <th>Trace</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.network as n}
                      <tr>
                        <td class="font-mono font-bold">{n.method}</td>
                        <td class="font-mono {(n.status ?? 0) >= 400 || n.error ? 'text-[#a23723] font-bold' : ''}">
                          {n.status ?? n.error ?? 'ERR'}
                        </td>
                        <td class="font-mono text-xs">{n.path || n.url}</td>
                        <td class="font-mono">{fmtMs(n.duration_ms)}</td>
                        <td class="font-mono text-[11px]">{n.trace_id ? n.trace_id.slice(0, 12) : '—'}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}

          {:else if subTab === 'errors'}
            {#if detail.errors.length === 0}
              <div class="empty">No JS errors or console errors in this session.</div>
            {:else}
              {#each detail.errors as err}
                <div class="p-3 rounded border border-[var(--line)] bg-[#fff9f7] space-y-1.5">
                  <div class="flex justify-between gap-2 text-xs">
                    <strong class="text-[#a23723]">{err.error_type || err.kind}: {err.message}</strong>
                    <span class="font-mono text-[var(--muted)]">{err.release || 'no release'}</span>
                  </div>
                  {#if err.symbolicated_stack || err.raw_stack}
                    <pre class="max-w-full max-h-48 text-[11px] font-mono">{err.symbolicated_stack || err.raw_stack}</pre>
                  {/if}
                </div>
              {/each}
            {/if}

          {:else if subTab === 'traces'}
            {#if detail.traces.length === 0}
              <div class="empty">No joined backend OpenTelemetry spans found in <code>otel.otel_traces</code> for this session.</div>
            {:else}
              <div class="table-scroll">
                <table>
                  <thead>
                    <tr>
                      <th>Service</th>
                      <th>Span</th>
                      <th>Duration</th>
                      <th>Status</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.traces as sp}
                      <tr>
                        <td class="font-mono font-bold">{sp.service_name}</td>
                        <td class="font-mono text-xs">{sp.span_name}</td>
                        <td class="font-mono">{fmtMs(sp.duration_ms)}</td>
                        <td class="font-mono {sp.status_code.includes('ERROR') ? 'text-[#a23723] font-bold' : ''}">
                          {sp.status_code} {sp.status_message}
                        </td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}
          {/if}
        </div>
      {/if}
    </div>
  </div>
</div>
