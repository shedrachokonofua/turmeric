<script lang="ts">
  import type {
    TurmericApi,
    SessionSummary,
    ErrorGroup,
    AiScanner,
    AiScannerResult,
  } from '../api';

  let {
    api,
    projectId,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    onOpenSession: (sessionId: string) => void;
  } = $props();

  let notableSessions = $state<SessionSummary[]>([]);
  let topErrors = $state<ErrorGroup[]>([]);
  let scanners = $state<AiScanner[]>([]);
  let findings = $state<AiScannerResult[]>([]);
  let loading = $state(false);
  let errMsg = $state('');

  // Investigator chat
  let question = $state('What are the most urgent frontend bugs or failed API calls in the last 7 days?');
  let answer = $state('');
  let answerMode = $state('');
  let asking = $state(false);

  // Create scanner form
  let scannerName = $state('Breakage & Rageclick Scout');
  let scannerKind = $state('breakage');
  let scannerExecutor = $state('direct');
  let scannerPrompt = $state('Flag UI regressions, failed mutations, and unhandled exceptions.');
  let runningScannerId = $state('');

  async function loadAll() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const [watch, sc] = await Promise.all([
        api.aiWatch(projectId),
        api.listScanners(projectId),
      ]);
      notableSessions = watch.notable_sessions;
      topErrors = watch.top_errors;
      findings = watch.scanner_findings;
      scanners = sc.scanners;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function askInvestigator() {
    if (!question.trim() || !projectId) return;
    asking = true;
    errMsg = '';
    try {
      const res = await api.aiInvestigate(projectId, question.trim());
      answer = res.answer;
      answerMode = res.mode;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      asking = false;
    }
  }

  async function addScanner() {
    if (!scannerName.trim() || !projectId) return;
    try {
      await api.createScanner(projectId, {
        name: scannerName.trim(),
        kind: scannerKind,
        prompt: scannerPrompt.trim(),
        executor: scannerExecutor,
        model: '',
        sample_rate: 1.0,
        max_budget_cents: 500,
      });
      await loadAll();
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  async function runNow(id: string) {
    runningScannerId = id;
    try {
      await api.runScanner(projectId, id);
      await loadAll();
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      runningScannerId = '';
    }
  }

  async function rate(id: string, rating: 'good' | 'bad') {
    await api.rateScannerResult(projectId, id, rating);
    await loadAll();
  }

  async function removeScanner(id: string) {
    await api.deleteScanner(projectId, id);
    await loadAll();
  }

  $effect(() => {
    void projectId;
    void loadAll();
  });
</script>

<div class="space-y-5">
  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  <!-- Investigator Chat + MCP Config -->
  <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">
    <div class="lg:col-span-8 panel p-4 space-y-3">
      <div class="flex items-center justify-between">
        <div>
          <div class="eyebrow">AI INVESTIGATOR</div>
          <h2 class="text-xl">Ask Turmeric about frontend bugs</h2>
        </div>
        {#if answerMode}
          <span class="font-mono text-xs px-2 py-0.5 rounded bg-[#e9eddf]">mode: {answerMode}</span>
        {/if}
      </div>
      <div class="flex gap-2">
        <input
          type="text"
          bind:value={question}
          placeholder="Why are users failing to save settings?"
          class="flex-1 text-sm"
          onkeydown={(e) => e.key === 'Enter' && askInvestigator()}
        />
        <button onclick={askInvestigator} disabled={asking}>{asking ? 'Investigating…' : 'Investigate'}</button>
      </div>
      {#if answer}
        <pre class="max-w-full whitespace-pre-wrap text-xs font-mono p-3 rounded border border-[var(--line)]">{answer}</pre>
      {/if}
    </div>

    <div class="lg:col-span-4 panel p-4 space-y-2">
      <div class="eyebrow">MCP SERVER (13 TOOLS)</div>
      <p class="text-xs text-[var(--muted)] m-0">
        Connect Claude Code, Cursor, or Antigravity directly to live frontend debugging sessions:
      </p>
      <pre class="max-w-full text-[11px] font-mono p-2.5 rounded border border-[var(--line)]">{JSON.stringify(
        {
          mcpServers: {
            turmeric: {
              url: `${typeof window !== 'undefined' ? window.location.origin : 'https://turmeric.home.shdr.ch'}/mcp`,
              headers: { Authorization: 'Bearer <YOUR_API_TOKEN>' },
            },
          },
        },
        null,
        2,
      )}</pre>
    </div>
  </div>

  <!-- What to Watch -->
  <div class="grid grid-cols-1 lg:grid-cols-2 gap-4">
    <div class="panel p-4 space-y-3">
      <div class="flex items-center justify-between">
        <div>
          <div class="eyebrow">WHAT TO WATCH</div>
          <h2 class="text-lg">Notable Sessions ({notableSessions.length})</h2>
        </div>
        <button onclick={loadAll} disabled={loading} class="quiet">{loading ? '…' : 'Refresh'}</button>
      </div>
      {#if notableSessions.length === 0}
        <div class="empty py-6">No high-notability sessions flagged yet.</div>
      {:else}
        <div class="space-y-2">
          {#each notableSessions.slice(0, 6) as s}
            <div class="p-2.5 rounded border border-[var(--line)] flex items-center justify-between gap-2">
              <div class="min-w-0">
                <div class="font-mono text-xs font-bold">{s.session_id.slice(0, 14)}… · score {s.notability}/100</div>
                <div class="text-xs text-[var(--muted)] truncate">
                  {s.error_count} JS errs · {s.network_error_count} net errs · frust {s.frustration_score} · {s.exit_url}
                </div>
              </div>
              <button type="button" onclick={() => onOpenSession(s.session_id)} class="py-1 px-2.5 text-xs shrink-0">
                Inspect
              </button>
            </div>
          {/each}
        </div>
      {/if}
    </div>

    <div class="panel p-4 space-y-3">
      <div>
        <div class="eyebrow">SPIKING ISSUES</div>
        <h2 class="text-lg">Top Errors ({topErrors.length})</h2>
      </div>
      {#if topErrors.length === 0}
        <div class="empty py-6">No errors recorded in the last 7 days.</div>
      {:else}
        <div class="space-y-2">
          {#each topErrors.slice(0, 6) as e}
            <div class="p-2.5 rounded border border-[var(--line)] flex items-center justify-between gap-2">
              <div class="min-w-0">
                <div class="text-xs font-bold text-[#a23723] truncate">{e.error_type}: {e.message}</div>
                <div class="text-[11px] font-mono text-[var(--muted)]">
                  {e.count}× · {e.sessions_affected} sessions · {e.sample_url}
                </div>
              </div>
              {#if e.sample_session_id}
                <button type="button" onclick={() => onOpenSession(e.sample_session_id)} class="py-1 px-2.5 text-xs shrink-0">
                  Session
                </button>
              {/if}
            </div>
          {/each}
        </div>
      {/if}
    </div>
  </div>

  <!-- AI Scanners / Scouts + Calibration -->
  <div class="panel p-4 space-y-4">
    <div>
      <div class="eyebrow">AI SCANNERS & SCOUTS (PII-GATED)</div>
      <h2 class="text-lg">Automated Session Evaluation & Calibration</h2>
    </div>

    <div class="grid grid-cols-1 md:grid-cols-5 gap-2">
      <input type="text" bind:value={scannerName} placeholder="Scanner name" class="text-sm" />
      <select bind:value={scannerKind} class="m-0 text-sm">
        <option value="breakage">Breakage</option>
        <option value="frustration">Frustration</option>
        <option value="summary">Summary</option>
        <option value="funnel_usability">Funnel Usability</option>
        <option value="custom">Custom</option>
      </select>
      <select bind:value={scannerExecutor} class="m-0 text-sm">
        <option value="direct">Direct (LLM / Heuristic)</option>
        <option value="daimyo">Daimyo Agent</option>
      </select>
      <input type="text" bind:value={scannerPrompt} placeholder="Custom instructions…" class="text-sm" />
      <button onclick={addScanner}>Add Scanner</button>
    </div>

    {#if scanners.length > 0}
      <div class="grid grid-cols-1 md:grid-cols-2 gap-3">
        {#each scanners as sc}
          <div class="p-3 rounded border border-[var(--line)] bg-[#f8f8f0] flex items-center justify-between gap-2">
            <div>
              <div class="font-bold text-sm">{sc.name}</div>
              <div class="font-mono text-[11px] text-[var(--muted)]">
                kind={sc.kind} · executor={sc.executor} · budget=${(sc.max_budget_cents / 100).toFixed(2)}
              </div>
            </div>
            <div class="flex gap-2">
              <button onclick={() => runNow(sc.id)} disabled={runningScannerId === sc.id} class="py-1 px-2.5 text-xs">
                {runningScannerId === sc.id ? 'Running…' : 'Run Now'}
              </button>
              <button onclick={() => removeScanner(sc.id)} class="quiet">Delete</button>
            </div>
          </div>
        {/each}
      </div>
    {/if}

    {#if findings.length > 0}
      <div class="space-y-2">
        <div class="eyebrow">RECENT SCANNER FINDINGS ({findings.length})</div>
        {#each findings.slice(0, 15) as f}
          <div class="p-3 rounded border border-[var(--line)] flex flex-wrap items-start justify-between gap-3">
            <div class="min-w-0 flex-1">
              <div class="flex items-center gap-2">
                <span class="px-1.5 py-0.5 text-[10px] font-mono rounded uppercase {f.severity === 'high' ? 'bg-[#a23723] text-white' : 'bg-[#e9eddf]'}">
                  {f.severity}
                </span>
                <strong class="text-sm">{f.title}</strong>
              </div>
              <p class="text-xs text-[var(--muted)] my-1">{f.summary}</p>
              <button type="button" onclick={() => onOpenSession(f.session_id)} class="quiet p-0 underline">
                Inspect session {f.session_id.slice(0, 12)}…
              </button>
            </div>
            <div class="flex items-center gap-1.5 shrink-0">
              <button
                type="button"
                onclick={() => rate(f.id, 'good')}
                class="py-1 px-2 text-xs {f.calibration_rating === 'good' ? 'bg-[#57935a]' : 'quiet border border-[var(--line)]'}"
              >
                Good
              </button>
              <button
                type="button"
                onclick={() => rate(f.id, 'bad')}
                class="py-1 px-2 text-xs {f.calibration_rating === 'bad' ? 'bg-[#a23723]' : 'quiet border border-[var(--line)]'}"
              >
                Bad
              </button>
            </div>
          </div>
        {/each}
      </div>
    {/if}
  </div>
</div>
