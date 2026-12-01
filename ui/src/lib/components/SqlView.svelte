<script lang="ts">
  import type { TurmericApi } from '../api';

  let { api, projectId }: { api: TurmericApi; projectId: string } = $props();

  const TEMPLATES = [
    {
      label: 'Event counts (7d)',
      sql: "SELECT event, count() AS total, uniqExact(session_id) AS sessions\nFROM turmeric.events\nWHERE ts >= now() - INTERVAL 7 DAY\nGROUP BY event\nORDER BY total DESC\nLIMIT 25",
    },
    {
      label: 'Top routes',
      sql: "SELECT JSONExtractString(properties, '$pathname') AS path, count() AS views, uniqExact(distinct_id) AS visitors\nFROM turmeric.events\nWHERE event = '$pageview' AND ts >= now() - INTERVAL 7 DAY\nGROUP BY path\nORDER BY views DESC\nLIMIT 25",
    },
    {
      label: 'Recent errors',
      sql: "SELECT ts, kind, type, message, url\nFROM turmeric.errors\nWHERE ts >= now() - INTERVAL 7 DAY\nORDER BY ts DESC\nLIMIT 50",
    },
    {
      label: 'Slow / failing API calls',
      sql: "SELECT method, path, status, round(duration, 1) AS ms, trace_id\nFROM turmeric.network\nWHERE ts >= now() - INTERVAL 7 DAY AND (status >= 400 OR duration > 500)\nORDER BY ts DESC\nLIMIT 50",
    },
  ];

  let sql = $state(TEMPLATES[0].sql);
  let columns = $state<Array<{ name: string }>>([]);
  let rows = $state<Array<Record<string, unknown>>>([]);
  let running = $state(false);
  let errMsg = $state('');

  async function runSql() {
    if (!projectId || !sql.trim()) return;
    running = true;
    errMsg = '';
    try {
      const res = await api.runSql(projectId, sql);
      columns = res.columns;
      rows = res.rows;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      running = false;
    }
  }

  function exportCsv() {
    if (columns.length === 0) return;
    const header = columns.map((c) => c.name).join(',');
    const lines = rows.map((r) =>
      columns.map((c) => JSON.stringify(r[c.name] ?? '')).join(','),
    );
    const blob = new Blob([[header, ...lines].join('\n')], { type: 'text/csv' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'turmeric-query.csv';
    a.click();
    URL.revokeObjectURL(url);
  }
</script>

<div class="space-y-4">
  <div class="card p-5 space-y-3">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-wrap gap-1.5">
        {#each TEMPLATES as t}
          <button type="button" class="btn text-xs" onclick={() => (sql = t.sql)}>
            {t.label}
          </button>
        {/each}
      </div>
      <div class="flex gap-2">
        {#if rows.length > 0}
          <button class="btn text-xs" onclick={exportCsv}>Export CSV</button>
        {/if}
        <button class="btn btn-primary text-xs" onclick={runSql} disabled={running}>
          {running ? 'Running…' : 'Run SQL'}
        </button>
      </div>
    </div>

    <textarea
      class="textarea w-full font-mono text-xs h-36"
      bind:value={sql}
      spellcheck="false"
    ></textarea>

    {#if errMsg}
      <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3 text-xs text-red-300">{errMsg}</div>
    {/if}
  </div>

  {#if columns.length > 0}
    <div class="card overflow-hidden">
      <div class="px-4 py-2.5 border-b border-[#27272e] flex justify-between text-xs text-zinc-400">
        <span class="eyebrow">Results</span>
        <span class="font-mono">{rows.length} rows</span>
      </div>
      <div class="overflow-x-auto max-h-[60vh]">
        <table class="data-table">
          <thead>
            <tr>
              {#each columns as col}
                <th>{col.name}</th>
              {/each}
            </tr>
          </thead>
          <tbody>
            {#each rows as row}
              <tr>
                {#each columns as col}
                  <td class="font-mono text-xs text-zinc-200">{String(row[col.name] ?? '')}</td>
                {/each}
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </div>
  {/if}
</div>
