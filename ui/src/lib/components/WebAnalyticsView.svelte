<script lang="ts">
  import type { TurmericApi, WebAnalyticsResponse, HeatmapResponse } from '../api';

  let {
    api,
    projectId,
    since,
  }: {
    api: TurmericApi;
    projectId: string;
    since: string;
  } = $props();

  let data = $state<WebAnalyticsResponse | null>(null);
  let heatmap = $state<HeatmapResponse | null>(null);
  let bots = $state<'exclude' | 'include' | 'only'>('exclude');
  let loading = $state(false);
  let errMsg = $state('');

  async function loadAll() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [wa, hm] = await Promise.all([
        api.webAnalytics(projectId, { since, bots }),
        api.heatmaps(projectId, { since }),
      ]);
      data = wa;
      heatmap = hm;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    void projectId;
    void since;
    void bots;
    void loadAll();
  });
</script>

<div class="space-y-5">
  <div class="flex items-center justify-between gap-3">
    <div class="flex items-center gap-2 text-xs text-zinc-400">
      <span>Bot traffic:</span>
      <select class="select text-xs" bind:value={bots}>
        <option value="exclude">Exclude bots</option>
        <option value="include">Include all</option>
        <option value="only">Bots only</option>
      </select>
    </div>
    <button class="btn text-xs" onclick={loadAll} disabled={loading}>
      {loading ? 'Loading…' : 'Refresh'}
    </button>
  </div>

  {#if errMsg}
    <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3 text-xs text-red-300">{errMsg}</div>
  {/if}

  {#if data}
    <div class="grid grid-cols-2 md:grid-cols-4 gap-4">
      <div class="card p-4">
        <div class="eyebrow">Pageviews</div>
        <div class="text-2xl font-semibold font-mono text-zinc-100 mt-1">{data.overview.pageviews}</div>
      </div>
      <div class="card p-4">
        <div class="eyebrow">Unique Visitors</div>
        <div class="text-2xl font-semibold font-mono text-zinc-100 mt-1">{data.overview.visitors}</div>
      </div>
      <div class="card p-4">
        <div class="eyebrow">Sessions</div>
        <div class="text-2xl font-semibold font-mono text-zinc-100 mt-1">{data.overview.sessions}</div>
      </div>
      <div class="card p-4">
        <div class="eyebrow">Bot Events</div>
        <div class="text-2xl font-semibold font-mono text-zinc-100 mt-1">{data.overview.bot_events}</div>
      </div>
    </div>

    <div class="grid grid-cols-1 lg:grid-cols-2 gap-5">
      <div class="card p-5 space-y-3">
        <div class="eyebrow">Top Pages</div>
        {#if data.top_pages.length === 0}
          <div class="py-6 text-xs text-zinc-500">No pageviews recorded yet.</div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Path</th><th>Views</th><th>Visitors</th></tr></thead>
            <tbody>
              {#each data.top_pages as row}
                <tr>
                  <td class="font-mono text-xs text-zinc-200">{row.key}</td>
                  <td class="font-mono text-xs">{row.count}</td>
                  <td class="font-mono text-xs text-zinc-400">{row.visitors}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">Core Web Vitals (P75 / P95)</div>
        {#if data.vitals.length === 0}
          <div class="py-6 text-xs text-zinc-500">
            No Core Web Vitals samples yet. With full first-party capture enabled, LCP, INP, CLS, and TTFB stream automatically.
          </div>
        {:else}
          <table class="data-table">
            <thead><tr><th>Metric</th><th>P75</th><th>P95</th><th>Samples</th><th>Poor</th></tr></thead>
            <tbody>
              {#each data.vitals as v}
                <tr>
                  <td class="font-mono font-semibold text-xs text-amber-300">{v.name}</td>
                  <td class="font-mono text-xs">{v.p75.toFixed(1)}</td>
                  <td class="font-mono text-xs">{v.p95.toFixed(1)}</td>
                  <td class="font-mono text-xs">{v.samples}</td>
                  <td class="font-mono text-xs {v.poor > 0 ? 'text-red-400' : 'text-zinc-400'}">{v.poor}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card p-5 space-y-3">
        <div class="eyebrow">Referrers & Browsers</div>
        <div class="grid grid-cols-2 gap-4">
          <div>
            <div class="text-xs font-medium text-zinc-400 mb-2">Referrers</div>
            {#each data.referrers.slice(0, 8) as r}
              <div class="flex justify-between text-xs py-1 border-b border-[#27272e]/50">
                <span class="font-mono text-zinc-200 truncate">{r.key}</span>
                <span class="font-mono text-zinc-400">{r.count}</span>
              </div>
            {/each}
          </div>
          <div>
            <div class="text-xs font-medium text-zinc-400 mb-2">Browsers</div>
            {#each data.browsers.slice(0, 8) as b}
              <div class="flex justify-between text-xs py-1 border-b border-[#27272e]/50">
                <span class="font-mono text-zinc-200 truncate">{b.key}</span>
                <span class="font-mono text-zinc-400">{b.count}</span>
              </div>
            {/each}
          </div>
        </div>
      </div>

      {#if heatmap}
        <div class="card p-5 space-y-3">
          <div class="eyebrow">Top Click Targets</div>
          {#if heatmap.hotspots.length === 0}
            <div class="py-6 text-xs text-zinc-500">No autocaptured clicks yet.</div>
          {:else}
            <table class="data-table">
              <thead><tr><th>Element / Selector</th><th>Clicks</th><th>Sessions</th></tr></thead>
              <tbody>
                {#each heatmap.hotspots.slice(0, 12) as h}
                  <tr>
                    <td class="text-xs text-zinc-200">{h.el_text || h.selector}</td>
                    <td class="font-mono text-xs">{h.clicks}</td>
                    <td class="font-mono text-xs text-zinc-400">{h.sessions}</td>
                  </tr>
                {/each}
              </tbody>
            </table>
          {/if}
        </div>
      {/if}
    </div>
  {/if}
</div>
