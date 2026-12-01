<script lang="ts">
  import type { TurmericApi } from '../api';

  let { api, projectId }: { api: TurmericApi; projectId: string } = $props();

  const TEMPLATES = [
    {
      label: 'Recent Events',
      sql: 'SELECT ts, event, distinct_id, session_id, prop_pathname, release\nFROM turmeric.events\nORDER BY ts DESC\nLIMIT 50',
    },
    {
      label: 'Top Failing Endpoints',
      sql: 'SELECT method, path, status, count() AS cnt, round(avg(duration), 1) AS avg_ms\nFROM turmeric.network\nWHERE status >= 400 OR error != \'\'\nGROUP BY method, path, status\nORDER BY cnt DESC\nLIMIT 25',
    },
    {
      label: 'Frustrated Sessions',
      sql: 'SELECT session_id, sumMerge(error_count) AS errs, sumMerge(network_error_count) AS net_errs, least(100, sumMerge(frustration_weight)) AS frustration\nFROM turmeric.sessions\nGROUP BY session_id\nORDER BY frustration DESC, errs DESC\nLIMIT 30',
    },
    {
      label: 'Web Vitals P75',
      sql: 'SELECT name, round(quantile(0.75)(value), 2) AS p75, round(quantile(0.95)(value), 2) AS p95, count() AS samples\nFROM turmeric.vitals\nGROUP BY name\nORDER BY name',
    },
  ];

  let sql = $state(TEMPLATES[0].sql);
  let columns = $state<Array<{ name: string }>>([]);
  let rows = $state<Array<Record<string, unknown>>>([]);
  let running = $state(false);
  let elapsedMs = $state<number | null>(null);
  let errMsg = $state('');

  async function execute() {
    if (!projectId || !sql.trim()) return;
    running = true;
    errMsg = '';
    const t0 = performance.now();
    try {
      const res = await api.runSql(projectId, sql.trim());
      columns = res.columns ?? [];
      rows = res.rows ?? [];
      elapsedMs = Math.round(performance.now() - t0);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      running = false;
    }
  }

  function downloadCsv() {
    if (columns.length === 0) return;
    const header = columns.map((c) => JSON.stringify(c.name)).join(',');
    const body = rows.map((r) => columns.map((c) => JSON.stringify(r[c.name] ?? '')).join(',')).join('\n');
    const blob = new Blob([`${header}\n${body}\n`], { type: 'text/csv' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'turmeric-query.csv';
    a.click();
    URL.revokeObjectURL(url);
  }
</script>

<div class="space-y-4">
  <div class="panel p-4 space-y-3">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-wrap gap-1.5">
        {#each TEMPLATES as tpl}
          <button
            type="button"
            onclick={() => (sql = tpl.sql)}
            class="quiet border border-[var(--line)] text-xs py-1 px-2"
          >
            {tpl.label}
          </button>
        {/each}
      </div>
      <div class="flex items-center gap-2">
        {#if elapsedMs !== null}
          <span class="font-mono text-xs text-[var(--muted)]">{rows.length} rows · {elapsedMs}ms</span>
        {/if}
        {#if rows.length > 0}
          <button type="button" onclick={downloadCsv} class="quiet border border-[var(--line)]">CSV</button>
        {/if}
        <button type="button" onclick={execute} disabled={running}>
          {running ? 'Running…' : 'Run SQL (⌘↵)'}
        </button>
      </div>
    </div>

    <textarea
      bind:value={sql}
      rows="7"
      onkeydown={(e) => {
        if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
          e.preventDefault();
          void execute();
        }
      }}
      class="w-full font-mono text-xs p-3 rounded border border-[var(--line)] bg-[#f8f8f0]"
    ></textarea>
    <div class="text-[11px] font-mono text-[var(--muted)]">
      Executes read-only as the project's tenant-isolated ClickHouse reader (`turmeric_ro`).
    </div>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  {#if columns.length > 0}
    <div class="panel overflow-hidden">
      <div class="table-scroll max-h-[540px]">
        <table>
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
                  <td class="font-mono text-xs">
                    {typeof row[col.name] === 'object' && row[col.name] !== null
                      ? JSON.stringify(row[col.name])
                      : String(row[col.name] ?? '')}
                  </td>
                {/each}
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </div>
  {/if}
</div>
