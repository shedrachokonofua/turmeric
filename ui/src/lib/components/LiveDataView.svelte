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

  function describeEvent(ev: EventRecord): string {
    const p = ev.properties as Record<string, unknown>;
    const path = typeof p.$pathname === 'string' ? p.$pathname : '';
    const elName = typeof p.$el_name === 'string' ? p.$el_name : typeof p.$el_text === 'string' ? p.$el_text : '';
    if (ev.event === '$pageview') return `Viewed ${path || String(p.$current_url ?? '/')}`;
    if (ev.event === '$pageleave') return `Left ${path || '/'}`;
    if (ev.event === '$autocapture') return elName ? `Clicked "${elName}" on ${path}` : `Clicked on ${path}`;
    return `${ev.event} ${path}`;
  }

  async function loadAll() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [ev, warn, cmp] = await Promise.all([
        api.events({ project: projectSlug, limit: 50 }),
        api.warnings(projectId),
        api.releaseCompare(projectId),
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

<div class="space-y-5">
  <div class="flex items-center justify-between gap-3">
    <div class="text-xs text-muted font-mono">
      {projectSlug} · {projectId}
    </div>
    <button class="btn text-xs" onclick={loadAll} disabled={loading}>
      {loading ? 'Refreshing…' : 'Refresh'}
    </button>
  </div>

  {#if errMsg}
    <div class="alert-danger">{errMsg}</div>
  {/if}

  {#if releaseCmp}
    <div class="card p-5 flex flex-wrap items-center justify-between gap-4">
      <div>
        <div class="eyebrow">Release Guard (Last 24h vs Prior 24h)</div>
        <div class="text-sm text-ink mt-1">
          Crash-free rate:
          <span class="font-mono font-semibold">
            {releaseCmp.insufficient_data ? "Insufficient data" : [releaseCmp.crash_free_before,releaseCmp.crash_free_after].map(x=>(Number(x)*100).toFixed(1)+"%").join(" → ")}
          </span>
        </div>
      </div>
      <span class="badge {releaseCmp.regressed ? 'badge-danger' : 'badge-success'}">
        {releaseCmp.regressed ? 'Regression detected' : 'Healthy'}
      </span>
    </div>
  {/if}

  <div class="card overflow-hidden">
    <div class="px-5 py-3 border-b border-theme flex justify-between items-center">
      <span class="eyebrow">Recent Events ({events.length})</span>
    </div>
    {#if events.length === 0}
      <div class="p-8 text-center text-xs text-muted">No recent events found.</div>
    {:else}
      <div class="overflow-x-auto">
        <table class="data-table">
          <thead>
            <tr>
              <th>Time</th>
              <th>Event</th>
              <th>What happened</th>
              <th>Session</th>
            </tr>
          </thead>
          <tbody>
            {#each events as ev (ev.uuid)}
              <tr>
                <td class="font-mono text-xs text-muted whitespace-nowrap">
                  {new Date(ev.ts).toLocaleTimeString()}
                </td>
                <td><span class="badge font-mono">{ev.event}</span></td>
                <td class="text-xs text-ink">{describeEvent(ev)}</td>
                <td class="font-mono text-xs text-muted">{ev.session_id.slice(0, 12)}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {/if}
  </div>

  <div class="card p-5 space-y-3">
    <div class="eyebrow">Ingestion Warnings ({warnings.length})</div>
    {#if warnings.length === 0}
      <div class="text-xs text-muted">No ingestion warnings — all batches validated cleanly.</div>
    {:else}
      <table class="data-table">
        <thead><tr><th>Channel</th><th>Reason</th><th>Count</th><th>Last Seen</th></tr></thead>
        <tbody>
          {#each warnings as w}
            <tr>
              <td class="font-mono text-xs">{w.channel}</td>
              <td class="text-xs text-accent">{w.reason}</td>
              <td class="font-mono text-xs">{w.count}</td>
              <td class="font-mono text-xs text-muted">{new Date(w.last_seen).toLocaleString()}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    {/if}
  </div>
</div>
