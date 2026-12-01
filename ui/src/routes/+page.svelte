<script lang="ts">
  import { onMount } from 'svelte';
  import { createApi, type ProjectSummary, type TurmericApi } from '$lib/api';
  import AiHubView from '$lib/components/AiHubView.svelte';
  import SessionsView from '$lib/components/SessionsView.svelte';
  import ErrorsView from '$lib/components/ErrorsView.svelte';
  import InsightsView from '$lib/components/InsightsView.svelte';
  import SqlView from '$lib/components/SqlView.svelte';
  import WebAnalyticsView from '$lib/components/WebAnalyticsView.svelte';
  import PeopleView from '$lib/components/PeopleView.svelte';
  import DashboardsAlertsView from '$lib/components/DashboardsAlertsView.svelte';
  import LiveDataView from '$lib/components/LiveDataView.svelte';

  type NavTab =
    | 'ai'
    | 'sessions'
    | 'errors'
    | 'insights'
    | 'sql'
    | 'web'
    | 'people'
    | 'dashboards'
    | 'live';

  const NAV: Array<{ id: NavTab; label: string }> = [
    { id: 'ai', label: 'AI Hub' },
    { id: 'sessions', label: 'Sessions & Replay' },
    { id: 'errors', label: 'Errors & Patterns' },
    { id: 'insights', label: 'Insights Studio' },
    { id: 'sql', label: 'SQL Editor' },
    { id: 'web', label: 'Web & Heatmaps' },
    { id: 'people', label: 'People' },
    { id: 'dashboards', label: 'Dashboards & Alerts' },
    { id: 'live', label: 'Live & Data' },
  ];

  let tab = $state<NavTab>('ai');
  let token = $state('');
  let tokenInput = $state('');
  let authed = $state(false);
  let oidcEnabled = $state(false);
  let authError = $state('');
  let actorLabel = $state('');
  let projects = $state<ProjectSummary[]>([]);
  let activeProjectId = $state('');
  let rangeHours = $state(24 * 7);
  let jumpSessionId = $state('');

  const sinceIso = $derived(new Date(Date.now() - rangeHours * 3600 * 1000).toISOString());
  const activeProject = $derived(projects.find((p) => p.id === activeProjectId) ?? null);

  function handleUnauthorized() {
    authed = false;
  }

  const api: TurmericApi = $derived(createApi(token, handleUnauthorized));

  async function tryBootstrapSession(tok: string) {
    authError = '';
    const client = createApi(tok, () => {});
    try {
      const me = await client.me();
      token = tok;
      if (tok) sessionStorage.setItem('turmeric_token', tok);
      actorLabel = `${me.actor} (${me.role})`;
      projects = me.projects;
      if (!activeProjectId && projects.length > 0) {
        activeProjectId = projects[0].id;
      }
      authed = true;
    } catch (e) {
      if (tok) {
        authError = e instanceof Error ? e.message : 'Authentication failed';
      }
      authed = false;
    }
  }

  function submitToken(e: Event) {
    e.preventDefault();
    if (!tokenInput.trim()) return;
    void tryBootstrapSession(tokenInput.trim());
  }

  function signOut() {
    sessionStorage.removeItem('turmeric_token');
    token = '';
    tokenInput = '';
    authed = false;
    projects = [];
    activeProjectId = '';
    if (oidcEnabled) {
      window.location.href = '/auth/logout';
    }
  }

  function openSession(sid: string) {
    jumpSessionId = sid;
    tab = 'sessions';
  }

  onMount(async () => {
    try {
      const res = await fetch('/auth/config');
      if (res.ok) {
        const cfg = (await res.json()) as { oidc_enabled?: boolean };
        oidcEnabled = Boolean(cfg.oidc_enabled);
      }
    } catch {
      // ignore
    }
    const stored = sessionStorage.getItem('turmeric_token') ?? '';
    await tryBootstrapSession(stored);
  });
</script>

<svelte:head>
  <title>Turmeric — Product Analytics & Session Intelligence</title>
</svelte:head>

{#if !authed}
  <div class="scrim">
    <div class="token-panel">
      <p class="eyebrow">SELF-HOSTED SESSION INTELLIGENCE</p>
      <h2>Turmeric</h2>
      <p>
        Sign in with your organization SSO or paste a scoped Turmeric Bearer token to explore live
        sessions, AI dossiers, errors, OTel traces, insights, and SQL.
      </p>
      {#if oidcEnabled}
        <div class="mt-4">
          <a
            href="/auth/login"
            class="block text-center py-2.5 px-4 bg-[var(--accent)] text-white no-underline rounded font-bold text-sm"
          >
            Sign in with SSO (OIDC)
          </a>
        </div>
      {/if}
      <form onsubmit={submitToken}>
        <label>
          API Bearer Token
          <input
            type="password"
            bind:value={tokenInput}
            placeholder="tmk_..."
            autocomplete="off"
          />
        </label>
        <button type="submit">Connect</button>
      </form>
      {#if authError}
        <p class="text-xs text-[#a23723] mt-3">{authError}</p>
      {/if}
    </div>
  </div>
{:else}
  <div class="min-h-screen flex flex-col">
    <header class="px-6 bg-[#fffef8]">
      <div class="flex items-center gap-4">
        <a href="/app/" class="brand">turmeric <span>intelligence</span></a>
        {#if projects.length > 0}
          <select bind:value={activeProjectId} aria-label="Project">
            {#each projects as p}
              <option value={p.id}>{p.name} ({p.slug})</option>
            {/each}
          </select>
        {/if}
        <select bind:value={rangeHours} aria-label="Time window">
          <option value={24}>Last 24h</option>
          <option value={24 * 7}>Last 7d</option>
          <option value={24 * 30}>Last 30d</option>
        </select>
      </div>
      <div class="status">
        <span class="dot connected"></span>
        <span>{actorLabel}</span>
        <button type="button" onclick={signOut} class="quiet">Sign out</button>
      </div>
    </header>

    <div class="flex-1 flex flex-col md:flex-row max-w-[1600px] w-full mx-auto">
      <nav class="md:w-56 shrink-0 p-4 border-b md:border-b-0 md:border-r border-[var(--line)] flex md:flex-col gap-1 overflow-x-auto">
        {#each NAV as item}
          <button
            type="button"
            onclick={() => (tab = item.id)}
            class="text-left px-3 py-2 text-xs font-mono border-0 rounded whitespace-nowrap {tab === item.id
              ? 'bg-[var(--ink)] text-[#fffef8]'
              : 'bg-transparent text-[var(--ink)] hover:bg-[#e9eddf]'}"
          >
            {item.label}
          </button>
        {/each}
      </nav>

      <section class="flex-1 p-5 min-w-0">
        {#if !activeProjectId}
          <div class="panel empty">No projects found in your organization. Bootstrap a project with <code>turmeric bootstrap project create</code>.</div>
        {:else if tab === 'ai'}
          <AiHubView {api} projectId={activeProjectId} onOpenSession={openSession} />
        {:else if tab === 'sessions'}
          <SessionsView {api} projectId={activeProjectId} since={sinceIso} initialSessionId={jumpSessionId} />
        {:else if tab === 'errors'}
          <ErrorsView {api} projectId={activeProjectId} since={sinceIso} onOpenSession={openSession} />
        {:else if tab === 'insights'}
          <InsightsView {api} projectId={activeProjectId} />
        {:else if tab === 'sql'}
          <SqlView {api} projectId={activeProjectId} />
        {:else if tab === 'web'}
          <WebAnalyticsView {api} projectId={activeProjectId} since={sinceIso} />
        {:else if tab === 'people'}
          <PeopleView {api} projectId={activeProjectId} onOpenSession={openSession} />
        {:else if tab === 'dashboards'}
          <DashboardsAlertsView {api} projectId={activeProjectId} />
        {:else if tab === 'live'}
          <LiveDataView {api} projectId={activeProjectId} projectSlug={activeProject?.slug ?? ''} />
        {/if}
      </section>
    </div>
  </div>
{/if}
