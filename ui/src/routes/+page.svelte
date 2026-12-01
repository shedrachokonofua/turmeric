<script lang="ts">
  import { onMount } from 'svelte';
  import { Select, Separator } from 'bits-ui';
  import {
    Activity,
    AlertTriangle,
    BarChart3,
    Bot,
    Check,
    ChevronsUpDown,
    Database,
    LayoutDashboard,
    LogOut,
    Radio,
    TrendingUp,
    Users,
  } from '@lucide/svelte';
  import { createApi, type ProjectSummary, type TurmericApi } from '$lib/api';
  import SessionsView from '$lib/components/SessionsView.svelte';
  import ErrorsView from '$lib/components/ErrorsView.svelte';
  import AiHubView from '$lib/components/AiHubView.svelte';
  import InsightsView from '$lib/components/InsightsView.svelte';
  import SqlView from '$lib/components/SqlView.svelte';
  import WebAnalyticsView from '$lib/components/WebAnalyticsView.svelte';
  import PeopleView from '$lib/components/PeopleView.svelte';
  import DashboardsAlertsView from '$lib/components/DashboardsAlertsView.svelte';
  import LiveDataView from '$lib/components/LiveDataView.svelte';

  type NavTab =
    | 'sessions'
    | 'errors'
    | 'ai'
    | 'web'
    | 'people'
    | 'insights'
    | 'sql'
    | 'dashboards'
    | 'live';

  const NAV_GROUPS = [
    {
      title: 'Debug',
      items: [
        { id: 'sessions' as NavTab, label: 'Sessions', hint: 'Timelines, replay & root cause', icon: Activity },
        { id: 'errors' as NavTab, label: 'Errors & UX', hint: 'Exceptions, patterns & friction', icon: AlertTriangle },
        { id: 'ai' as NavTab, label: 'AI & MCP', hint: 'Investigator, watch & scanners', icon: Bot },
      ],
    },
    {
      title: 'Analytics',
      items: [
        { id: 'web' as NavTab, label: 'Web & Vitals', hint: 'Traffic, routes, vitals & clicks', icon: BarChart3 },
        { id: 'people' as NavTab, label: 'People', hint: 'Visitors & session history', icon: Users },
        { id: 'insights' as NavTab, label: 'Insights', hint: 'Trends, funnels, retention, paths', icon: TrendingUp },
        { id: 'sql' as NavTab, label: 'SQL', hint: 'Read-only ClickHouse editor', icon: Database },
      ],
    },
    {
      title: 'Operations',
      items: [
        { id: 'live' as NavTab, label: 'Live & Releases', hint: 'Raw stream, release guard, warnings', icon: Radio },
        { id: 'dashboards' as NavTab, label: 'Dashboards & Alerts', hint: 'Boards, annotations & alerts', icon: LayoutDashboard },
      ],
    },
  ];

  let tab = $state<NavTab>('sessions');
  let token = $state('');
  let tokenInput = $state('');
  let showTokenForm = $state(false);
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
  const projectItems = $derived(projects.map((p) => ({ value: p.id, label: p.name })));

  let api: TurmericApi = $derived(
    createApi(token, () => {
      authed = false;
      authError = 'Session expired. Please sign in again.';
    }),
  );

  async function tryBootstrapSession(candidateToken: string) {
    authError = '';
    const client = createApi(candidateToken, () => {});
    try {
      const me = await client.me();
      token = candidateToken;
      if (candidateToken) {
        sessionStorage.setItem('turmeric_token', candidateToken);
      }
      actorLabel = me.actor;
      projects = me.projects;
      if (me.projects.length > 0 && !activeProjectId) {
        const savedProj = localStorage.getItem('turmeric_project');
        activeProjectId =
          me.projects.find((p) => p.id === savedProj)?.id ?? me.projects[0].id;
      }
      authed = true;
    } catch (e) {
      if (candidateToken) {
        authError = e instanceof Error ? e.message : 'Authentication failed';
      }
      authed = false;
    }
  }

  function submitToken(e: Event) {
    e.preventDefault();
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

  function selectProject(id: string) {
    activeProjectId = id;
    localStorage.setItem('turmeric_project', id);
    jumpSessionId = '';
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
  <title>Turmeric — Session Intelligence</title>
</svelte:head>

{#if !authed}
  <div class="min-h-screen flex items-center justify-center p-6 bg-[#09090b]">
    <div class="card w-full max-w-md p-8 space-y-6 shadow-2xl">
      <div class="space-y-2">
        <div class="flex items-center gap-2.5">
          <span class="w-2.5 h-2.5 rounded-full bg-amber-500"></span>
          <span class="eyebrow text-amber-400">Turmeric</span>
        </div>
        <h1 class="text-2xl font-semibold tracking-tight text-zinc-100 m-0">
          Sign in to Session Intelligence
        </h1>
        <p class="text-sm text-zinc-400 m-0">
          Inspect live sessions, symbolicated frontend errors, network traces, AI dossiers, and ClickHouse SQL across your apps.
        </p>
      </div>

      {#if authError}
        <div class="rounded-lg border border-red-500/30 bg-red-500/10 px-3.5 py-2.5 text-xs text-red-300">
          {authError}
        </div>
      {/if}

      {#if oidcEnabled}
        <a
          href="/auth/login"
          class="btn btn-primary w-full py-2.5 text-sm no-underline"
        >
          Sign in with SSO
        </a>

        <div class="pt-1">
          <button
            type="button"
            class="btn-ghost text-xs w-full py-1.5 rounded"
            onclick={() => (showTokenForm = !showTokenForm)}
          >
            {showTokenForm ? 'Hide API token login' : 'Or sign in with an API Bearer token'}
          </button>
        </div>
      {/if}

      {#if !oidcEnabled || showTokenForm}
        <form onsubmit={submitToken} class="space-y-3">
          <div class="space-y-1.5">
            <label for="token-input" class="block text-xs font-medium text-zinc-400">
              API Bearer Token
            </label>
            <input
              id="token-input"
              class="input w-full font-mono text-xs"
              type="password"
              bind:value={tokenInput}
              placeholder="tmc_..."
              autocomplete="off"
              required
            />
          </div>
          <button type="submit" class="btn btn-primary w-full py-2">
            Connect
          </button>
        </form>
      {/if}
    </div>
  </div>
{:else}
  <div class="min-h-screen flex bg-[#09090b] text-zinc-100">
    <!-- Left Sidebar -->
    <aside class="w-60 shrink-0 border-r border-[#27272e] bg-[#0d0d11] flex flex-col">
      <div class="h-14 px-4 flex items-center gap-2.5 border-b border-[#27272e]">
        <span class="w-2.5 h-2.5 rounded-full bg-amber-500 shadow-[0_0_10px_rgba(245,158,11,0.6)]"></span>
        <span class="font-semibold tracking-tight text-zinc-100 text-base">Turmeric</span>
        <span class="ml-auto text-[10px] font-mono text-zinc-500 border border-[#27272e] rounded px-1.5 py-0.5">1.0</span>
      </div>

      <!-- Radix (Bits UI) Project Select -->
      <div class="p-3 border-b border-[#27272e]">
        <div class="eyebrow mb-1.5 text-[10px]">Project</div>
        <Select.Root
          type="single"
          items={projectItems}
          value={activeProjectId}
          onValueChange={(v) => v && selectProject(v)}
        >
          <Select.Trigger
            class="w-full flex items-center justify-between gap-2 rounded-lg border border-[#3a3a45] bg-[#141419] px-3 py-2 text-xs font-medium text-zinc-100 hover:border-zinc-500 cursor-pointer"
          >
            <span class="truncate">{activeProject?.name ?? 'Select project'}</span>
            <ChevronsUpDown class="w-3.5 h-3.5 text-zinc-400 shrink-0" />
          </Select.Trigger>
          <Select.Portal>
            <Select.Content
              sideOffset={6}
              class="z-50 w-[216px] rounded-lg border border-[#3a3a45] bg-[#141419] p-1 shadow-xl"
            >
              <Select.Viewport>
                {#each projects as p (p.id)}
                  <Select.Item
                    value={p.id}
                    label={p.name}
                    class="flex items-center justify-between gap-2 rounded-md px-2.5 py-2 text-xs text-zinc-200 cursor-pointer data-[highlighted]:bg-zinc-800 data-[selected]:text-amber-300"
                  >
                    {#snippet children({ selected })}
                      <div class="min-w-0">
                        <div class="font-medium truncate">{p.name}</div>
                        <div class="text-[10px] font-mono text-zinc-500">{p.slug}</div>
                      </div>
                      {#if selected}
                        <Check class="w-3.5 h-3.5 text-amber-400 shrink-0" />
                      {/if}
                    {/snippet}
                  </Select.Item>
                {/each}
              </Select.Viewport>
            </Select.Content>
          </Select.Portal>
        </Select.Root>
      </div>

      <!-- Navigation -->
      <nav class="flex-1 overflow-y-auto p-3 space-y-5">
        {#each NAV_GROUPS as group}
          <div class="space-y-1">
            <div class="eyebrow px-2.5 mb-1.5 text-[10px]">{group.title}</div>
            {#each group.items as item}
              {@const Icon = item.icon}
              <button
                type="button"
                onclick={() => (tab = item.id)}
                class="w-full text-left px-2.5 py-2 rounded-lg text-[13px] transition-colors flex items-center gap-2.5 cursor-pointer border {tab === item.id
                  ? 'bg-amber-500/12 text-amber-300 border-amber-500/25 font-medium'
                  : 'bg-transparent text-zinc-400 border-transparent hover:bg-zinc-800/60 hover:text-zinc-100'}"
              >
                <Icon class="w-4 h-4 shrink-0 {tab === item.id ? 'text-amber-400' : 'text-zinc-500'}" />
                <span>{item.label}</span>
              </button>
            {/each}
          </div>
        {/each}
      </nav>

      <Separator.Root class="h-px bg-[#27272e]" />

      <!-- Footer -->
      <div class="p-3 flex items-center justify-between gap-2 text-xs text-zinc-400">
        <div class="truncate font-mono text-[11px]" title={actorLabel}>{actorLabel || 'signed in'}</div>
        <button
          type="button"
          class="btn-ghost text-xs px-2 py-1 rounded inline-flex items-center gap-1"
          onclick={signOut}
        >
          <LogOut class="w-3.5 h-3.5" />
          <span>Sign out</span>
        </button>
      </div>
    </aside>

    <!-- Main Column -->
    <div class="flex-1 min-w-0 flex flex-col">
      <header class="h-14 px-6 border-b border-[#27272e] bg-[#0d0d11]/85 backdrop-blur flex items-center justify-between gap-4 sticky top-0 z-10">
        <div class="flex items-center gap-3 min-w-0">
          <h1 class="text-sm font-semibold text-zinc-100 m-0">
            {NAV_GROUPS.flatMap((g) => g.items).find((i) => i.id === tab)?.label}
          </h1>
          <span class="text-zinc-600">/</span>
          <span class="text-xs text-zinc-400 truncate">
            {NAV_GROUPS.flatMap((g) => g.items).find((i) => i.id === tab)?.hint}
          </span>
        </div>

        <div class="flex items-center gap-2 shrink-0">
          <div class="inline-flex rounded-lg border border-[#27272e] bg-[#09090b] p-0.5">
            {#each [
              { h: 1, label: '1h' },
              { h: 24, label: '24h' },
              { h: 24 * 7, label: '7d' },
              { h: 24 * 30, label: '30d' },
            ] as opt}
              <button
                type="button"
                onclick={() => (rangeHours = opt.h)}
                class="px-2.5 py-1 text-xs rounded-md cursor-pointer border-0 transition-colors {rangeHours === opt.h
                  ? 'bg-zinc-800 text-zinc-100 font-medium'
                  : 'bg-transparent text-zinc-400 hover:text-zinc-200'}"
              >
                {opt.label}
              </button>
            {/each}
          </div>
        </div>
      </header>

      <main class="flex-1 p-6 max-w-[1600px] w-full mx-auto">
        {#if !activeProject}
          <div class="card p-12 text-center text-zinc-400">
            No projects found in this organization.
          </div>
        {:else if tab === 'sessions'}
          <SessionsView
            {api}
            projectId={activeProject.id}
            since={sinceIso}
            initialSessionId={jumpSessionId}
          />
        {:else if tab === 'errors'}
          <ErrorsView
            {api}
            projectId={activeProject.id}
            since={sinceIso}
            onOpenSession={openSession}
          />
        {:else if tab === 'ai'}
          <AiHubView
            {api}
            projectId={activeProject.id}
            projectSlug={activeProject.slug}
            onOpenSession={openSession}
          />
        {:else if tab === 'insights'}
          <InsightsView {api} projectId={activeProject.id} />
        {:else if tab === 'sql'}
          <SqlView {api} projectId={activeProject.id} />
        {:else if tab === 'web'}
          <WebAnalyticsView {api} projectId={activeProject.id} since={sinceIso} />
        {:else if tab === 'people'}
          <PeopleView {api} projectId={activeProject.id} onOpenSession={openSession} />
        {:else if tab === 'dashboards'}
          <DashboardsAlertsView {api} projectId={activeProject.id} />
        {:else if tab === 'live'}
          <LiveDataView
            {api}
            projectId={activeProject.id}
            projectSlug={activeProject.slug}
          />
        {/if}
      </main>
    </div>
  </div>
{/if}
