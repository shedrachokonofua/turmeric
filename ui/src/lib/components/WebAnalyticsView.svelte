<script lang="ts">
  import type { TurmericApi, WebAnalyticsResponse, HeatmapResponse } from '../api';
  import Chart from './Chart.svelte';

  let { api, projectId, since }: { api: TurmericApi; projectId: string; since: string } = $props();

  let bots = $state<'exclude' | 'include' | 'only'>('exclude');
  let pathname = $state('');
  let web = $state<WebAnalyticsResponse | null>(null);
  let heatmap = $state<HeatmapResponse | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function load() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [w, h] = await Promise.all([
        api.webAnalytics(projectId, { since, bots }),
        api.heatmaps(projectId, { since, pathname: pathname.trim() || undefined }),
      ]);
      web = w;
      heatmap = h;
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
    void load();
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 flex flex-wrap items-center gap-3">
    <label class="text-xs">
      Bots
      <select bind:value={bots} onchange={load}>
        <option value="exclude">Exclude bots</option>
        <option value="include">Include bots</option>
        <option value="only">Bots & AI agents only</option>
      </select>
    </label>
    <input
      type="text"
      bind:value={pathname}
      placeholder="Heatmap pathname filter (e.g. /)"
      class="w-60 text-sm"
      onkeydown={(e) => e.key === 'Enter' && load()}
    />
    <button onclick={load} disabled={loading}>{loading ? 'Loading…' : 'Refresh'}</button>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  {#if web}
    <div class="grid grid-cols-2 md:grid-cols-4 gap-3">
      {#each [
        ['Pageviews', web.overview.pageviews],
        ['Unique Visitors', web.overview.visitors],
        ['Sessions', web.overview.sessions],
        ['Bot Events', web.overview.bot_events],
      ] as [label, val]}
        <div class="panel p-4 m-0">
          <div class="eyebrow">{label}</div>
          <div class="text-3xl font-serif">{Number(val).toLocaleString()}</div>
        </div>
      {/each}
    </div>

    {#if web.vitals.length > 0}
      <div class="panel p-4 space-y-2">
        <div class="eyebrow">CORE WEB VITALS (P75 / P95)</div>
        <div class="grid grid-cols-2 md:grid-cols-5 gap-3">
          {#each web.vitals as v}
            <div class="p-3 rounded border border-[var(--line)] bg-[#f8f8f0]">
              <div class="font-mono text-xs uppercase font-bold">{v.name}</div>
              <div class="text-xl font-mono mt-1">{v.p75.toFixed(v.name === 'cls' ? 3 : 0)}</div>
              <div class="text-[11px] font-mono text-[var(--muted)]">
                p95 {v.p95.toFixed(v.name === 'cls' ? 3 : 0)} · {v.poor} poor / {v.samples}
              </div>
            </div>
          {/each}
        </div>
      </div>
    {/if}

    <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
      <div class="panel p-4">
        <div class="eyebrow">TOP PAGES</div>
        {#if web.top_pages.length === 0}
          <div class="empty py-6">No pageviews recorded yet.</div>
        {:else}
          <table>
            <thead><tr><th>Path</th><th>Views</th><th>Visitors</th></tr></thead>
            <tbody>
              {#each web.top_pages as r}
                <tr>
                  <td class="font-mono text-xs">{r.key}</td>
                  <td class="font-mono">{r.count}</td>
                  <td class="font-mono">{r.visitors}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="panel p-4">
        <div class="eyebrow">REFERRERS & BROWSERS</div>
        {#if web.referrers.length === 0 && web.browsers.length === 0}
          <div class="empty py-6">No traffic breakdown yet.</div>
        {:else}
          <table>
            <thead><tr><th>Referrer</th><th>Views</th><th>Visitors</th></tr></thead>
            <tbody>
              {#each web.referrers.slice(0, 8) as r}
                <tr>
                  <td class="font-mono text-xs">{r.key}</td>
                  <td class="font-mono">{r.count}</td>
                  <td class="font-mono">{r.visitors}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>
    </div>
  {/if}

  {#if heatmap}
    <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
      <div class="panel p-4">
        <div class="eyebrow">CLICK & FRUSTRATION HOTSPOTS</div>
        {#if heatmap.hotspots.length === 0}
          <div class="empty py-6">No click hotspot events captured yet.</div>
        {:else}
          <table>
            <thead><tr><th>Element</th><th>Event</th><th>Clicks</th><th>Sessions</th></tr></thead>
            <tbody>
              {#each heatmap.hotspots.slice(0, 15) as h}
                <tr>
                  <td class="font-mono text-xs">{h.el_text || h.selector}</td>
                  <td class="font-mono text-xs">{h.event}</td>
                  <td class="font-mono">{h.clicks}</td>
                  <td class="font-mono">{h.sessions}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="panel p-4">
        <div class="eyebrow">SCROLL DEPTH DISTRIBUTION</div>
        {#if heatmap.scroll_depth.length === 0}
          <div class="empty py-6">No scroll depth events yet.</div>
        {:else}
          <Chart
            height="240px"
            option={{
              tooltip: { trigger: 'axis' },
              xAxis: { type: 'category', data: heatmap.scroll_depth.map((s) => `${s.bucket}%`) },
              yAxis: { type: 'value' },
              series: [{ type: 'bar', itemStyle: { color: '#263b32' }, data: heatmap.scroll_depth.map((s) => s.sessions) }],
            }}
          />
        {/if}
      </div>
    </div>
  {/if}
</div>
