<script lang="ts">
  import type { TurmericApi, DashboardItem, AnnotationItem, AlertRule } from '../api';

  let { api, projectId }: { api: TurmericApi; projectId: string } = $props();

  let dashboards = $state<DashboardItem[]>([]);
  let annotations = $state<AnnotationItem[]>([]);
  let alerts = $state<AlertRule[]>([]);
  let dashName = $state('');
  let annTitle = $state('');
  let alertName = $state('');
  let alertThreshold = $state(10);
  let simResult = $state<Record<string, unknown> | null>(null);
  let errMsg = $state('');

  async function loadAll() {
    if (!projectId) return;
    errMsg = '';
    try {
      const [d, an, al] = await Promise.all([
        api.listDashboards(projectId),
        api.listAnnotations(projectId),
        api.listAlerts(projectId),
      ]);
      dashboards = d.dashboards;
      annotations = an.annotations;
      alerts = al.alerts;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  async function addDashboard(e: Event) {
    e.preventDefault();
    if (!dashName.trim()) return;
    await api.createDashboard(projectId, { name: dashName.trim(), description: '', layout: [] });
    dashName = '';
    await loadAll();
  }

  async function addAnnotation(e: Event) {
    e.preventDefault();
    if (!annTitle.trim()) return;
    await api.createAnnotation(projectId, {
      kind: 'release',
      title: annTitle.trim(),
      body: '',
    });
    annTitle = '';
    await loadAll();
  }

  async function addAlert(e: Event) {
    e.preventDefault();
    if (!alertName.trim()) return;
    await api.createAlert(projectId, {
      name: alertName.trim(),
      kind: 'error_spike',
      config: { threshold: alertThreshold },
      webhook_url: '',
      enabled: true,
    });
    alertName = '';
    await loadAll();
  }

  $effect(() => {
    void projectId;
    void loadAll();
  });
</script>

<div class="space-y-5">
  {#if errMsg}
    <div class="rounded-lg border border-red-500/30 bg-red-500/10 p-3 text-xs text-red-300">{errMsg}</div>
  {/if}

  <div class="grid grid-cols-1 lg:grid-cols-2 gap-5">
    <div class="card p-5 space-y-4">
      <div class="eyebrow">Dashboards ({dashboards.length})</div>
      <form onsubmit={addDashboard} class="flex gap-2">
        <input class="input flex-1 text-xs" placeholder="New dashboard name…" bind:value={dashName} />
        <button type="submit" class="btn btn-primary text-xs">Create</button>
      </form>
      {#if dashboards.length === 0}
        <div class="text-xs text-zinc-500">No dashboards yet.</div>
      {:else}
        <div class="divide-y divide-[#27272e]">
          {#each dashboards as d (d.id)}
            <div class="py-2.5 flex items-center justify-between">
              <span class="text-sm text-zinc-100">{d.name}</span>
              <button
                class="btn-ghost text-xs text-red-400 px-2 py-1 rounded"
                onclick={async () => {
                  await api.deleteDashboard(projectId, d.id);
                  await loadAll();
                }}
              >
                Delete
              </button>
            </div>
          {/each}
        </div>
      {/if}
    </div>

    <div class="card p-5 space-y-4">
      <div class="eyebrow">Release & Incident Annotations ({annotations.length})</div>
      <form onsubmit={addAnnotation} class="flex gap-2">
        <input class="input flex-1 text-xs" placeholder="e.g. Deployed Orion v2.4" bind:value={annTitle} />
        <button type="submit" class="btn btn-primary text-xs">Add</button>
      </form>
      {#if annotations.length === 0}
        <div class="text-xs text-zinc-500">No annotations recorded yet.</div>
      {:else}
        <div class="divide-y divide-[#27272e]">
          {#each annotations as a (a.id)}
            <div class="py-2.5 flex items-center justify-between gap-2">
              <div>
                <div class="text-xs text-zinc-100">{a.title}</div>
                <div class="font-mono text-[11px] text-zinc-500">{new Date(a.ts).toLocaleString()}</div>
              </div>
              <button
                class="btn-ghost text-xs text-red-400 px-2 py-1 rounded"
                onclick={async () => {
                  await api.deleteAnnotation(projectId, a.id);
                  await loadAll();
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

  <div class="card p-5 space-y-4">
    <div class="eyebrow">Alerts & Historical Simulation ({alerts.length})</div>
    <form onsubmit={addAlert} class="flex flex-wrap gap-2">
      <input class="input flex-1 min-w-[200px] text-xs" placeholder="Alert name (e.g. Error spike)" bind:value={alertName} />
      <input class="input w-28 text-xs font-mono" type="number" min="1" bind:value={alertThreshold} />
      <button type="submit" class="btn btn-primary text-xs">Create Alert</button>
    </form>

    {#if alerts.length > 0}
      <div class="divide-y divide-[#27272e] border border-[#27272e] rounded-lg overflow-hidden">
        {#each alerts as al (al.id)}
          <div class="p-3.5 bg-[#0c0c0f] flex items-center justify-between gap-3">
            <div>
              <div class="text-sm text-zinc-100">{al.name}</div>
              <div class="font-mono text-[11px] text-zinc-500">{al.kind}</div>
            </div>
            <div class="flex gap-2">
              <button
                class="btn text-xs"
                onclick={async () => {
                  simResult = await api.simulateAlert(projectId, al.id);
                }}
              >
                Simulate
              </button>
              <button
                class="btn-ghost text-xs text-red-400 px-2 py-1 rounded"
                onclick={async () => {
                  await api.deleteAlert(projectId, al.id);
                  await loadAll();
                }}
              >
                Delete
              </button>
            </div>
          </div>
        {/each}
      </div>
    {/if}

    {#if simResult}
      <pre class="code-block max-h-60">{JSON.stringify(simResult, null, 2)}</pre>
    {/if}
  </div>
</div>
EOF'