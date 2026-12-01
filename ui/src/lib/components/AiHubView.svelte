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
    projectSlug,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    projectSlug: string;
    onOpenSession: (sid: string) => void;
  } = $props();

  let notableSessions = $state<SessionSummary[]>([]);
  let topErrors = $state<ErrorGroup[]>([]);
  let scanners = $state<AiScanner[]>([]);
  let findings = $state<AiScannerResult[]>([]);
  let question = $state('What broke or frustrated users recently?');
  let answer = $state('');
  let answerMode = $state('');
  let asking = $state(false);
  let runningScannerId = $state('');
  let newName = $state('');
  let newPrompt = $state('Flag any session with errors, 5xx API failures, or repeated clicks.');
  let copiedMcp = $state(false);
  let errMsg = $state('');

  const mcpSnippet = $derived(
    JSON.stringify(
      {
        mcpServers: {
          turmeric: {
            url: `${typeof window !== 'undefined' ? window.location.origin : 'https://turmeric.home.shdr.ch'}/mcp`,
            headers: { Authorization: 'Bearer ${TURMERIC_API_TOKEN}' },
          },
        },
      },
      null,
      2,
    ),
  );

  async function loadAll() {
    if (!projectId) return;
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
    }
  }

  async function askInvestigator(e: Event) {
    e.preventDefault();
    if (!question.trim()) return;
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

  async function addScanner(e: Event) {
    e.preventDefault();
    if (!newName.trim() || !newPrompt.trim()) return;
    await api.createScanner(projectId, {
      name: newName.trim(),
      kind: 'scout',
      prompt: newPrompt.trim(),
      executor: 'direct',
      model: 'gpt-4o-mini',
      sample_rate: 1,
      max_budget_cents: 500,
    });
    newName = '';
    await loadAll();
  }

  async function runScanner(id: string) {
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

  async function copyMcp() {
    try {
      await navigator.clipboard.writeText(mcpSnippet);
      copiedMcp = true;
      setTimeout(() => (copiedMcp = false), 2000);
    } catch {
      // ignore
    }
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

  <div class="grid grid-cols-1 lg:grid-cols-12 gap-5">
    <!-- AI Investigator -->
    <div class="lg:col-span-7 card p-5 space-y-4">
      <div class="flex items-center justify-between">
        <div>
          <div class="eyebrow">AI Frontend Investigator</div>
          <div class="text-xs text-zinc-400 mt-0.5">Ask about errors, friction, or user behavior in {projectSlug}</div>
        </div>
        {#if answerMode}
          <span class="badge font-mono">{answerMode}</span>
        {/if}
      </div>

      <form onsubmit={askInvestigator} class="flex gap-2">
        <input class="input flex-1 text-xs" bind:value={question} />
        <button type="submit" class="btn btn-primary text-xs" disabled={asking}>
          {asking ? 'Analyzing…' : 'Investigate'}
        </button>
      </form>

      {#if answer}
        <pre class="code-block max-h-96">{answer}</pre>
      {/if}
    </div>

    <!-- MCP Config -->
    <div class="lg:col-span-5 card p-5 space-y-3">
      <div class="flex items-center justify-between">
        <div>
          <div class="eyebrow">MCP Server (14 Tools)</div>
          <div class="text-xs text-zinc-400 mt-0.5">Connect Claude Code, Cursor, or Antigravity</div>
        </div>
        <button class="btn text-xs" onclick={copyMcp}>
          {copiedMcp ? 'Copied' : 'Copy JSON'}
        </button>
      </div>
      <pre class="code-block text-[11px]">{mcpSnippet}</pre>
    </div>
  </div>

  <!-- What to Watch -->
  <div class="grid grid-cols-1 lg:grid-cols-2 gap-5">
    <div class="card p-5 space-y-3">
      <div class="eyebrow">Notable Sessions ({notableSessions.length})</div>
      {#if notableSessions.length === 0}
        <div class="py-6 text-xs text-zinc-500">No high-notability sessions flagged right now.</div>
      {:else}
        <div class="divide-y divide-[#27272e]">
          {#each notableSessions as s}
            <div class="py-2.5 flex items-center justify-between gap-3">
              <div class="min-w-0">
                <div class="font-mono text-xs text-zinc-100 truncate">{s.entry_url || s.session_id}</div>
                <div class="text-[11px] text-zinc-400 mt-0.5">
                  notability {s.notability} · {s.error_count} err · {s.network_error_count} net err
                </div>
              </div>
              <button class="btn text-xs shrink-0" onclick={() => onOpenSession(s.session_id)}>
                Inspect
              </button>
            </div>
          {/each}
        </div>
      {/if}
    </div>

    <div class="card p-5 space-y-3">
      <div class="eyebrow">Top Errors ({topErrors.length})</div>
      {#if topErrors.length === 0}
        <div class="py-6 text-xs text-zinc-500">No errors in recent sessions.</div>
      {:else}
        <div class="divide-y divide-[#27272e]">
          {#each topErrors as e}
            <div class="py-2.5 flex items-center justify-between gap-3">
              <div class="min-w-0">
                <div class="text-xs text-red-300 truncate">{e.message}</div>
                <div class="font-mono text-[11px] text-zinc-500">{e.sample_url}</div>
              </div>
              <span class="badge badge-danger font-mono shrink-0">{e.count}×</span>
            </div>
          {/each}
        </div>
      {/if}
    </div>
  </div>

  <!-- AI Scanners -->
  <div class="card p-5 space-y-4">
    <div class="eyebrow">AI Scanners & Scouts ({scanners.length})</div>
    <form onsubmit={addScanner} class="grid grid-cols-1 md:grid-cols-12 gap-2">
      <input class="input md:col-span-3 text-xs" placeholder="Scanner name" bind:value={newName} />
      <input class="input md:col-span-7 text-xs" placeholder="What should it scan sessions for?" bind:value={newPrompt} />
      <button type="submit" class="btn btn-primary md:col-span-2 text-xs">Create</button>
    </form>

    {#if scanners.length > 0}
      <div class="divide-y divide-[#27272e] border border-[#27272e] rounded-lg overflow-hidden">
        {#each scanners as sc (sc.id)}
          <div class="p-3.5 bg-[#0c0c0f] flex items-center justify-between gap-3">
            <div class="min-w-0">
              <div class="text-sm font-medium text-zinc-100">{sc.name}</div>
              <div class="text-xs text-zinc-400 truncate">{sc.prompt}</div>
            </div>
            <div class="flex gap-2 shrink-0">
              <button class="btn text-xs" onclick={() => runScanner(sc.id)} disabled={runningScannerId === sc.id}>
                {runningScannerId === sc.id ? 'Running…' : 'Run now'}
              </button>
              <button
                class="btn-ghost text-xs text-red-400 px-2 py-1 rounded"
                onclick={async () => {
                  await api.deleteScanner(projectId, sc.id);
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

    {#if findings.length > 0}
      <div class="space-y-2 pt-2">
        <div class="eyebrow">Scanner Findings ({findings.length})</div>
        {#each findings as f (f.id)}
          <div class="card-subtle p-3.5 flex items-start justify-between gap-3">
            <div class="space-y-1 min-w-0">
              <div class="text-xs font-medium text-zinc-100">{f.summary}</div>
              <div class="font-mono text-[11px] text-zinc-500">
                Session {f.session_id.slice(0, 12)} · score {f.score}
              </div>
            </div>
            <div class="flex gap-1.5 shrink-0">
              <button class="btn text-xs" onclick={() => onOpenSession(f.session_id)}>Open</button>
              <button
                class="btn text-xs"
                onclick={async () => {
                  await api.rateScannerResult(projectId, f.id, 'good');
                  await loadAll();
                }}
              >
                Good
              </button>
              <button
                class="btn text-xs"
                onclick={async () => {
                  await api.rateScannerResult(projectId, f.id, 'bad');
                  await loadAll();
                }}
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
