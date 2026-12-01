<script lang="ts">
  import type { TurmericApi, DashboardItem, AnnotationItem, AlertRule } from '../api';

  let { api, projectId }: { api: TurmericApi; projectId: string } = $props();

  let dashboards = $state<DashboardItem[]>([]);
  let annotations = $state<AnnotationItem[]>([]);
  let alerts = $state<AlertRule[]>([]);
  let simResult = $state<Record<string, unknown> | null>(null);
  let errMsg = $state('');

  // Forms
  let dashName = $state('');
  let annTitle = $state('');
  let annKind = $state('release');
  let alertName = $state('');
  let alertKind = $state('error_spike');
  let alertThreshold = $state(5);
  let alertWebhook = $state('');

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

  async function addDashboard() {
    if (!dashName.trim()) return;
    await api.createDashboard(projectId, { name: dashName.trim(), description: '', layout: [] });
    dashName = '';
    await loadAll();
  }

  async function addAnnotation() {
    if (!annTitle.trim()) return;
    await api.createAnnotation(projectId, { title: annTitle.trim(), body: '', kind: annKind });
    annTitle = '';
    await loadAll();
  }

  async function addAlert() {
    if (!alertName.trim()) return;
    await api.createAlert(projectId, {
      name: alertName.trim(),
      kind: alertKind,
      config: { threshold: alertThreshold },
      webhook_url: alertWebhook.trim(),
      enabled: true,
    });
    alertName = '';
    await loadAll();
  }

  async function runSim(id: string) {
    try {
      simResult = await api.simulateAlert(projectId, id);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    simResult = null;
    void loadAll();
  });
</script>

<div class="space-y-5">
  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  <div class="grid grid-cols-1 lg:grid-cols-2 gap-4">
    <!-- Dashboards -->
    <div class="panel p-4 space-y-3">
      <div class="eyebrow">DASHBOARDS ({dashboards.length})</div>
      <div class="flex gap-2">
        <input type="text" bind:value={dashName} placeholder="New dashboard name…" class="flex-1 text-sm" />
        <button onclick={addDashboard}>Create</button>
      </div>
      {#if dashboards.length === 0}
        <div class="empty py-6">No custom dashboards yet.</div>
      {:else}
        <div class="space-y-2">
          {#each dashboards as d}
            <div class="p-3 rounded border border-[var(--line)] bg-[#f8f8f0] flex justify-between items-center">
              <div>
                <div class="font-bold text-sm">{d.name}</div>
                <div class="text-[11px] font-mono text-[var(--muted)]">Updated {new Date(d.updated_at).toLocaleString()}</div>
              </div>
              <button onclick={async () => { await api.deleteDashboard(projectId, d.id); await loadAll(); }} class="quiet">
                Delete
              </button>
            </div>
          {/each}
        </div>
      {/if}
    </div>

    <!-- Auto-Annotations & Release Markers -->
    <div class="panel p-4 space-y-3">
      <div class="eyebrow">RELEASE & INCIDENT ANNOTATIONS ({annotations.length})</div>
      <div class="flex gap-2">
        <select bind:value={annKind} class="m-0 text-sm">
          <option value="release">Release</option>
          <option value="manual">Note</option>
          <option value="alert">Incident</option>
        </select>
        <input type="text" bind:value={annTitle} placeholder="e.g. Deployed v1.8.0" class="flex-1 text-sm" />
        <button onclick={addAnnotation}>Add</button>
      </div>
      {#if annotations.length === 0}
        <div class="empty py-6">No annotations recorded yet.</div>
      {:else}
        <div class="space-y-2 max-h-64 overflow-y-auto">
          {#each annotations as a}
            <div class="p-2.5 rounded border border-[var(--line)] flex justify-between items-center text-xs">
              <div>
                <span class="px-1.5 py-0.5 font-mono text-[10px] rounded bg-[#e9eddf] uppercase mr-1.5">{a.kind}</span>
                <strong>{a.title}</strong>
                <span class="font-mono text-[var(--muted)] ml-2">{new Date(a.ts).toLocaleString()}</span>
              </div>
              <button onclick={async () => { await api.deleteAnnotation(projectId, a.id); await loadAll(); }} class="quiet">×</button>
            </div>
          {/each}
        </div>
      {/if}
    </div>
  </div>

  <!-- Alerts & Simulation -->
  <div class="panel p-4 space-y-4">
    <div>
      <div class="eyebrow">ALERTS & HISTORY SIMULATION ({alerts.length})</div>
      <h2 class="text-lg">Detect Error Spikes, Frustration & Release Regressions</h2>
    </div>
    <div class="grid grid-cols-1 md:grid-cols-5 gap-2">
      <input type="text" bind:value={alertName} placeholder="Alert name…" class="text-sm" />
      <select bind:value={alertKind} class="m-0 text-sm">
        <option value="error_spike">Error Spike</option>
        <option value="frustration_spike">Frustration Spike</option>
        <option value="release_regression">Release Regression</option>
        <option value="metric_threshold">Metric Threshold</option>
      </select>
      <input type="number" bind:value={alertThreshold} placeholder="Threshold" class="text-sm" />
      <input type="text" bind:value={alertWebhook} placeholder="Webhook URL (optional)" class="text-sm" />
      <button onclick={addAlert}>Create Alert</button>
    </div>

    {#if alerts.length > 0}
      <div class="space-y-2">
        {#each alerts as a}
          <div class="p-3 rounded border border-[var(--line)] bg-[#f8f8f0] flex flex-wrap items-center justify-between gap-2">
            <div>
              <strong class="text-sm">{a.name}</strong>
              <span class="font-mono text-xs text-[var(--muted)] ml-2">
                {a.kind} · config={JSON.stringify(a.config)}
              </span>
            </div>
            <div class="flex gap-2">
              <button type="button" onclick={() => runSim(a.id)} class="py-1 px-2.5 text-xs">Simulate</button>
              <button type="button" onclick={async () => { await api.deleteAlert(projectId, a.id); await loadAll(); }} class="quiet">
                Delete
              </button>
            </div>
          </div>
        {/each}
      </div>
    {/if}

    {#if simResult}
      <div class="p-3 rounded border border-[var(--accent)] bg-[#fffdf5]">
        <div class="eyebrow">SIMULATION RESULT</div>
        <div class="text-sm font-bold">
          {simResult.would_fire ? 'WOULD FIRE' : 'OK (below threshold)'} — {simResult.detail}
        </div>
      </div>
    {/if}
  </div>
</div>
