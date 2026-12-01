<script lang="ts">
  import type { TurmericApi, EventRecord } from '../api';

  let {
    api,
    projectId,
    projectSlug,
  }: {
    api: TurmericApi;
    projectId: string;
    projectSlug: string;
  } = $props();

  let events = $state<EventRecord[]>([]);
  let warnings = $state<Array<{ channel: string; reason: string; count: number; last_seen: string }>>([]);
  let releaseCmp = $state<Record<string, unknown> | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function loadAll() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [ev, warn, cmp] = await Promise.all([
        api.events({ limit: 50 }).catch(() => ({ events: [], next_cursor: null })),
        api.warnings(projectId).catch(() => ({ warnings: [] })),
        api.releaseCompare(projectId).catch(() => null),
      ]);
      events = ev.events;
      warnings = warn.warnings;
      releaseCmp = cmp;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    void projectId;
    void projectSlug;
    void loadAll();
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 flex items-center justify-between">
    <div>
      <div class="eyebrow">LIVE EVENTS, RELEASE GUARD & DATA QUALITY</div>
      <div class="text-sm font-bold">Project: {projectSlug} ({projectId})</div>
    </div>
    <button onclick={loadAll} disabled={loading}>{loading ? 'Refreshing…' : 'Refresh'}</button>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  {#if releaseCmp}
    <div class="panel p-4 space-y-2">
      <div class="eyebrow">RELEASE GUARD (LAST 24H VS PRIOR 24H)</div>
      <div class="flex flex-wrap gap-6 text-sm font-mono">
        <span>Regressed: <strong class={releaseCmp.regressed ? 'text-[#a23723]' : 'text-[#57935a]'}>{String(releaseCmp.regressed)}</strong></span>
        <span>Crash-free: {((Number(releaseCmp.crash_free_before ?? 1)) * 100).toFixed(1)}% → {((Number(releaseCmp.crash_free_after ?? 1)) * 100).toFixed(1)}%</span>
      </div>
    </div>
  {/if}

  <div class="panel p-4 space-y-2">
    <div class="eyebrow">INGESTION WARNINGS ({warnings.length})</div>
    {#if warnings.length === 0}
      <div class="text-xs text-[var(--muted)]">Zero ingestion warnings — all payloads accepted cleanly.</div>
    {:else}
      <table>
        <thead><tr><th>Channel</th><th>Reason</th><th>Count</th><th>Last Seen</th></tr></thead>
        <tbody>
          {#each warnings as w}
            <tr>
              <td class="font-mono text-xs">{w.channel}</td>
              <td class="font-mono text-xs">{w.reason}</td>
              <td class="font-mono">{w.count}</td>
              <td class="time">{new Date(w.last_seen).toLocaleString()}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    {/if}
  </div>

  <div class="panel overflow-hidden">
    <div class="p-3 border-b border-[var(--line)] font-bold text-sm">Live Event Stream ({events.length})</div>
    {#if events.length === 0}
      <div class="empty">No events in stream yet.</div>
    {:else}
      <div class="table-scroll max-h-[480px]">
        <table>
          <thead>
            <tr>
              <th>Time</th>
              <th>Event</th>
              <th>Session</th>
              <th>Release</th>
              <th>Properties</th>
            </tr>
          </thead>
          <tbody>
            {#each events as ev}
              <tr>
                <td class="time">{new Date(ev.ts).toLocaleTimeString()}</td>
                <td class="event-name font-mono text-xs">{ev.event}</td>
                <td class="font-mono text-xs">{ev.session_id ? ev.session_id.slice(0, 12) : '—'}</td>
                <td class="font-mono text-xs">{ev.release || '—'}</td>
                <td class="font-mono text-[11px]">{JSON.stringify(ev.properties).slice(0, 140)}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {/if}
  </div>
</div>
