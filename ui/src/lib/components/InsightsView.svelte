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
        series: [
          { source: 'event', name: '$pageview', math: 'total' },
          { source: 'event', name: '$autocapture', math: 'unique_persons' },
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
        window: { count: 1, unit: 'hour' },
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
        periods: 7,
        start: { source: 'event', name: '$pageview' },
        returning: { source: 'event', name: '$pageview' },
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
      },
    },
    paths: {
      version: 1,
      date_range: { type: 'relative', count: 7, unit: 'day' },
      interval: 'day',
      filters: [],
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

  function buildChart(data: Record<string, unknown>): Record<string, unknown> | null {
    // Trends
    if (Array.isArray(data.series)) {
      const seriesList = data.series as Array<{ label?: string; buckets?: Array<{ start: string; value: number }> }>;
      const labels = seriesList[0]?.buckets?.map((b) => b.start.slice(0, 10)) ?? [];
      return {
        tooltip: { trigger: 'axis' },
        legend: { bottom: 0 },
        grid: { top: 20, left: 48, right: 20, bottom: 44 },
        xAxis: { type: 'category', data: labels },
        yAxis: { type: 'value' },
        series: seriesList.map((s) => ({
          name: s.label ?? 'series',
          type: 'line',
          smooth: true,
          data: (s.buckets ?? []).map((b) => b.value),
        })),
      };
    }
    // Funnels
    if (Array.isArray(data.steps)) {
      const steps = data.steps as Array<{ label?: string; count?: number }>;
      return {
        tooltip: { trigger: 'axis' },
        grid: { top: 20, left: 48, right: 20, bottom: 32 },
        xAxis: { type: 'category', data: steps.map((s, i) => s.label ?? `Step ${i + 1}`) },
        yAxis: { type: 'value' },
        series: [{ type: 'bar', itemStyle: { color: '#c66924' }, data: steps.map((s) => s.count ?? 0) }],
      };
    }
    // Stickiness
    if (Array.isArray(data.buckets)) {
      const buckets = data.buckets as Array<{ intervals?: number; persons?: number }>;
      return {
        tooltip: { trigger: 'axis' },
        xAxis: { type: 'category', data: buckets.map((b) => `${b.intervals}d`) },
        yAxis: { type: 'value' },
        series: [{ type: 'bar', itemStyle: { color: '#263b32' }, data: buckets.map((b) => b.persons ?? 0) }],
      };
    }
    // Lifecycle
    if (Array.isArray(data.intervals)) {
      const ints = data.intervals as Array<{ start: string; new: number; returning: number; resurrecting: number; dormant: number }>;
      return {
        tooltip: { trigger: 'axis' },
        legend: { bottom: 0 },
        xAxis: { type: 'category', data: ints.map((i) => i.start.slice(0, 10)) },
        yAxis: { type: 'value' },
        series: [
          { name: 'New', type: 'bar', stack: 'life', data: ints.map((i) => i.new) },
          { name: 'Returning', type: 'bar', stack: 'life', data: ints.map((i) => i.returning) },
          { name: 'Resurrecting', type: 'bar', stack: 'life', data: ints.map((i) => i.resurrecting) },
          { name: 'Dormant', type: 'bar', stack: 'life', data: ints.map((i) => -i.dormant) },
        ],
      };
    }
    return null;
  }

  async function runQuery() {
    if (!projectId) return;
    running = true;
    errMsg = '';
    result = null;
    chartOption = null;
    try {
      const parsed = JSON.parse(queryJson) as Record<string, unknown>;
      const submitted = await api.submitQuery(projectId, parsed);
      // Cache hit returns result directly; async job returns { id, state }
      if (submitted.result) {
        result = submitted.result as Record<string, unknown>;
        chartOption = buildChart(result);
        return;
      }
      const jobId = String(submitted.id ?? '');
      if (!jobId) {
        result = submitted;
        chartOption = buildChart(submitted);
        return;
      }
      for (let i = 0; i < 40; i++) {
        await new Promise((r) => setTimeout(r, 350));
        const job = await api.getQuery(projectId, jobId);
        if (job.state === 'succeeded' || job.status === 'succeeded') {
          const data = (job.result ?? job) as Record<string, unknown>;
          result = data;
          chartOption = buildChart(data);
          return;
        }
        if (job.state === 'failed' || job.status === 'failed' || job.state === 'cancelled') {
          throw new Error(String((job.error as Record<string, unknown> | undefined)?.detail ?? 'Query job failed'));
        }
      }
      throw new Error('Query timed out waiting for worker');
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      running = false;
    }
  }

  async function loadSaved() {
    if (!projectId) return;
    try {
      const res = await api.listInsights(projectId);
      saved = res.insights;
    } catch {
      // ignore if empty
    }
  }

  async function saveCurrent() {
    if (!saveName.trim() || !projectId) return;
    try {
      const parsed = JSON.parse(queryJson) as Record<string, unknown>;
      const kind = String((parsed.insight as Record<string, unknown> | undefined)?.kind ?? activePreset);
      await api.createInsight(projectId, {
        name: saveName.trim(),
        description: '',
        kind,
        query: parsed,
      });
      saveName = '';
      await loadSaved();
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  async function deleteSaved(id: string) {
    await api.deleteInsight(projectId, id);
    await loadSaved();
  }

  $effect(() => {
    void projectId;
    void loadSaved();
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 space-y-3">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-wrap gap-1.5">
        {#each ['trends', 'funnels', 'retention', 'stickiness', 'lifecycle', 'paths'] as kind}
          <button
            type="button"
            onclick={() => selectPreset(kind as InsightPreset)}
            class={activePreset === kind ? '' : 'quiet border border-[var(--line)]'}
          >
            {kind}
          </button>
        {/each}
      </div>
      <div class="flex items-center gap-2">
        <input type="text" bind:value={saveName} placeholder="Save insight as…" class="w-44 text-xs" />
        <button type="button" onclick={saveCurrent} class="quiet border border-[var(--line)]">Save</button>
        <button type="button" onclick={runQuery} disabled={running}>
          {running ? 'Running…' : 'Run Insight'}
        </button>
      </div>
    </div>

    <textarea
      bind:value={queryJson}
      rows="10"
      class="w-full font-mono text-xs p-3 rounded border border-[var(--line)] bg-[#f8f8f0]"
    ></textarea>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  {#if chartOption}
    <div class="panel p-4">
      <Chart option={chartOption} height="300px" />
    </div>
  {/if}

  {#if result}
    <div class="panel p-4">
      <div class="eyebrow">RESULT JSON</div>
      <pre class="max-w-full max-h-96 text-xs font-mono">{JSON.stringify(result, null, 2)}</pre>
    </div>
  {/if}

  {#if saved.length > 0}
    <div class="panel p-4 space-y-2">
      <div class="eyebrow">SAVED INSIGHTS ({saved.length})</div>
      <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
        {#each saved as ins}
          <div class="p-3 rounded border border-[var(--line)] bg-[#f8f8f0] flex items-center justify-between gap-2">
            <div>
              <div class="font-bold text-sm">{ins.name}</div>
              <div class="font-mono text-[11px] text-[var(--muted)]">{ins.kind}</div>
            </div>
            <div class="flex gap-1.5">
              <button
                type="button"
                onclick={() => {
                  queryJson = JSON.stringify(ins.query, null, 2);
                  void runQuery();
                }}
                class="py-1 px-2 text-xs"
              >
                Load
              </button>
              <button type="button" onclick={() => deleteSaved(ins.id)} class="quiet">×</button>
            </div>
          </div>
        {/each}
      </div>
    </div>
  {/if}
</div>
