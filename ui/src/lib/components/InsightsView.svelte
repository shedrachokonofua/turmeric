<script lang="ts">
  import type { TurmericApi, SavedInsight } from '../api';
  import Chart from './Chart.svelte';

  let { api, projectId }: { api: TurmericApi; projectId: string } = $props();

  type InsightPreset = 'trends' | 'funnels' | 'retention' | 'stickiness' | 'lifecycle' | 'paths';

  const PRESETS: Record<InsightPreset, Record<string, unknown>> = {
    trends: {
      version: 1,
      date_range: { type: 'relative', count: 7, unit: 'day' },
      interval: 'day',
      filters: [],
      insight: {
        kind: 'trends',
        display: 'line',
        series: [
          { source: 'event', name: '$pageview', math: { type: 'total' } },
          { source: 'event', name: '$autocapture', math: { type: 'total' } },
        ],
      },
    },
    funnels: {
      version: 1,
      date_range: { type: 'relative', count: 7, unit: 'day' },
      interval: 'day',
      filters: [],
      insight: {
        kind: 'funnels',
        order: 'ordered',
        conversion_window: { count: 1, unit: 'hour' },
        steps: [
          { source: 'event', name: '$pageview' },
          { source: 'event', name: '$autocapture' },
        ],
      },
    },
    retention: {
      version: 1,
      date_range: { type: 'relative', count: 14, unit: 'day' },
      interval: 'day',
      filters: [],
      insight: {
        kind: 'retention',
        unit: 'day',
        brackets: [1, 3, 7],
        start: { source: 'event', name: '$pageview' },
        returning: { source: 'event', name: '$pageview' },
        aggregation: { by: 'person' },
      },
    },
    stickiness: {
      version: 1,
      date_range: { type: 'relative', count: 14, unit: 'day' },
      interval: 'day',
      filters: [],
      insight: {
        kind: 'stickiness',
        event: { source: 'event', name: '$pageview' },
        aggregation: { by: 'person' },
      },
    },
    lifecycle: {
      version: 1,
      date_range: { type: 'relative', count: 14, unit: 'day' },
      interval: 'day',
      filters: [],
      insight: {
        kind: 'lifecycle',
        event: { source: 'event', name: '$pageview' },
        aggregation: { by: 'person' },
      },
    },
    paths: {
      version: 1,
      date_range: { type: 'relative', count: 7, unit: 'day' },
      interval: 'day',
      insight: {
        kind: 'paths',
        direction: 'forward',
        start: { source: 'url', path: '/' },
        max_steps: 4,
      },
    },
  };

  let activePreset = $state<InsightPreset>('trends');
  let queryJson = $state(JSON.stringify(PRESETS.trends, null, 2));
  let saveName = $state('');
  let saved = $state<SavedInsight[]>([]);
  let result = $state<Record<string, unknown> | null>(null);
  let chartOption = $state<Record<string, unknown> | null>(null);
  let running = $state(false);
  let errMsg = $state('');

  function selectPreset(kind: InsightPreset) {
    activePreset = kind;
    queryJson = JSON.stringify(PRESETS[kind], null, 2);
  }

  async function loadSaved() {
    if (!projectId) return;
    try {
      const res = await api.listInsights(projectId);
      saved = res.insights;
    } catch {
      // ignore
    }
  }

  function buildChart(payload: Record<string, unknown>): Record<string, unknown> | null {
    const res = (payload.result ?? payload) as Record<string, unknown>;
    const buckets = Array.isArray(res.buckets) ? res.buckets.map(String) : [];
    const seriesList = Array.isArray(res.series)
      ? (res.series as Array<{ label?: string; values?: number[] }>)
      : [];
    if (buckets.length > 0 && seriesList.length > 0) {
      return {
        tooltip: { trigger: 'axis' },
        legend: { bottom: 0, textStyle: { color: '#a1a1aa' } },
        grid: { top: 20, right: 20, bottom: 44, left: 48 },
        xAxis: { type: 'category', data: buckets },
        yAxis: { type: 'value' },
        series: seriesList.map((s) => ({
          name: s.label ?? 'Series',
          type: 'line',
          smooth: true,
          data: s.values ?? [],
        })),
      };
    }
    const steps = Array.isArray(res.steps)
      ? (res.steps as Array<{ label?: string; name?: string; count?: number; persons?: number }>)
      : [];
    if (steps.length > 0) {
      return {
        tooltip: { trigger: 'axis' },
        grid: { top: 20, right: 20, bottom: 36, left: 48 },
        xAxis: { type: 'category', data: steps.map((s, i) => s.label ?? s.name ?? `Step ${i + 1}`) },
        yAxis: { type: 'value' },
        series: [{ type: 'bar', itemStyle: { color: '#f59e0b' }, data: steps.map((s) => s.count ?? s.persons ?? 0) }],
      };
    }
    return null;
  }

  async function runQuery() {
    if (!projectId) return;
    running = true;
    errMsg = '';
    try {
      const parsed = JSON.parse(queryJson) as Record<string, unknown>;
      let res = await api.submitQuery(projectId, parsed);
      // Poll async query job if queued/running
      const jobId = typeof res.id === 'string' ? res.id : typeof res.job_id === 'string' ? res.job_id : '';
      let attempts = 0;
      while (jobId && (res.state === 'queued' || res.state === 'running') && attempts < 30) {
        await new Promise((r) => setTimeout(r, 350));
        res = await api.getQuery(projectId, jobId);
        attempts += 1;
      }
      if (res.state === 'failed') {
        const err = (res.error as { detail?: string } | undefined)?.detail ?? 'Query job failed';
        errMsg = err;
      }
      result = res;
      chartOption = buildChart(res);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      running = false;
    }
  }

  async function saveCurrent() {
    if (!saveName.trim()) return;
    try {
      const parsed = JSON.parse(queryJson) as Record<string, unknown>;
      await api.createInsight(projectId, {
        name: saveName.trim(),
        description: '',
        kind: activePreset,
        query: parsed,
      });
      saveName = '';
      await loadSaved();
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    void loadSaved();
  });
</script>

<div class="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
  <div class="lg:col-span-8 space-y-4">
    <div class="card p-5 space-y-4">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="inline-flex flex-wrap rounded-lg border border-[#27272e] bg-[#09090b] p-1 gap-1">
          {#each Object.keys(PRESETS) as kind}
            <button
              type="button"
              onclick={() => selectPreset(kind as InsightPreset)}
              class="px-3 py-1.5 rounded-md text-xs capitalize cursor-pointer border-0 transition-colors {activePreset === kind
                ? 'bg-amber-500/15 text-amber-300 font-medium'
                : 'bg-transparent text-zinc-400 hover:text-zinc-200'}"
            >
              {kind}
            </button>
          {/each}
        </div>
        <button class="btn btn-primary text-xs" onclick={runQuery} disabled={running}>
          {running ? 'Running…' : 'Run Query'}
        </button>
      </div>

      {#if errMsg}
        <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3 text-xs text-red-300">{errMsg}</div>
      {/if}

      <textarea
        class="textarea w-full font-mono text-xs h-56"
        bind:value={queryJson}
        spellcheck="false"
      ></textarea>

      <div class="flex gap-2">
        <input
          class="input flex-1 text-xs"
          placeholder="Save insight as…"
          bind:value={saveName}
        />
        <button class="btn text-xs" onclick={saveCurrent} disabled={!saveName.trim()}>
          Save
        </button>
      </div>
    </div>

    {#if chartOption}
      <div class="card p-5">
        <Chart option={chartOption} height="300px" />
      </div>
    {/if}

    {#if result}
      <div class="card p-5 space-y-2">
        <div class="eyebrow">Result</div>
        <pre class="code-block max-h-96">{JSON.stringify(result, null, 2)}</pre>
      </div>
    {/if}
  </div>

  <div class="lg:col-span-4 card p-5 space-y-3">
    <div class="eyebrow">Saved Insights ({saved.length})</div>
    {#if saved.length === 0}
      <div class="py-6 text-xs text-zinc-500">No saved insights yet.</div>
    {:else}
      <div class="divide-y divide-[#27272e]">
        {#each saved as item (item.id)}
          <div class="py-2.5 flex items-center justify-between gap-2">
            <button
              type="button"
              onclick={() => {
                activePreset = (item.kind as InsightPreset) || 'trends';
                queryJson = JSON.stringify(item.query, null, 2);
              }}
              class="text-left bg-transparent border-0 p-0 cursor-pointer min-w-0"
            >
              <div class="text-xs font-medium text-zinc-100 truncate">{item.name}</div>
              <div class="text-[11px] font-mono text-zinc-500">{item.kind}</div>
            </button>
            <button
              class="btn-ghost text-xs text-red-400 px-2 py-1 rounded"
              onclick={async () => {
                await api.deleteInsight(projectId, item.id);
                await loadSaved();
              }}
            >
              Delete
            </button>
          </div>
        {/each}
      </div>
    {/if}
  </div>
</div>
