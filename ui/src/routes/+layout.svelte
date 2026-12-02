<script lang="ts">
  import '../app.css';
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import { base } from '$app/paths';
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
    Monitor,
    Moon,
    Radio,
    Sun,
    TrendingUp,
    Users,
  } from '@lucide/svelte';
  import { appState, type ThemeMode } from '$lib/appState.svelte';

  let { children } = $props();

  const NAV_GROUPS = [
    {
      title: 'Debug',
      items: [
        { slug: 'sessions', label: 'Sessions', hint: 'Timelines, replay & root cause', icon: Activity },
        { slug: 'errors', label: 'Errors & UX', hint: 'Exceptions, patterns & friction', icon: AlertTriangle },
        { slug: 'ai', label: 'AI & MCP', hint: 'Investigator, watch & scanners', icon: Bot },
      ],
    },
    {
      title: 'Analytics',
      items: [
        { slug: 'web', label: 'Web & Vitals', hint: 'Traffic, routes, vitals & clicks', icon: BarChart3 },
        { slug: 'people', label: 'People', hint: 'Visitors & session history', icon: Users },
        { slug: 'insights', label: 'Insights', hint: 'Trends, funnels, retention, paths', icon: TrendingUp },
        { slug: 'sql', label: 'SQL', hint: 'Read-only ClickHouse editor', icon: Database },
      ],
    },
    {
      title: 'Operations',
      items: [
        { slug: 'live', label: 'Live & Releases', hint: 'Raw stream, release guard, warnings', icon: Radio },
        { slug: 'dashboards', label: 'Dashboards & Alerts', hint: 'Boards, annotations & alerts', icon: LayoutDashboard },
      ],
    },
  ];

  const ALL_ITEMS = NAV_GROUPS.flatMap((g) => g.items);

  const THEME_OPTIONS: { mode: ThemeMode; label: string; icon: typeof Sun }[] = [
    { mode: 'light', label: 'Light', icon: Sun },
    { mode: 'system', label: 'System', icon: Monitor },
    { mode: 'dark', label: 'Dark', icon: Moon },
  ];

  let tokenInput = $state('');
  let showTokenForm = $state(false);

  const projectItems = $derived(
    appState.projects.map((p) => ({ value: p.id, label: p.name })),
  );

  const currentSlug = $derived.by(() => {
    const raw = page.url.pathname;
    const stripped = base && raw.startsWith(base) ? raw.slice(base.length) : raw;
    const seg = stripped.replace(/^\/+/, '').split('/')[0] ?? '';
    return seg || 'sessions';
  });

  const currentNav = $derived(
    ALL_ITEMS.find((item) => item.slug === currentSlug) ?? ALL_ITEMS[0],
  );

  function submitToken(e: Event) {
    e.preventDefault();
    void appState.authenticate(tokenInput.trim());
  }

  onMount(() => {
    appState.initTheme();
    void appState.bootstrap();
  });
</script>

<svelte:head>
  <title>{currentNav.label} — Turmeric</title>
</svelte:head>

{#if !appState.bootstrapped}
  <div class="min-h-screen flex items-center justify-center bg-canvas text-muted text-sm">
    Loading Turmeric…
  </div>
{:else if !appState.authed}
  <div class="min-h-screen flex flex-col bg-canvas p-6">
    <div class="flex justify-end">
      <div class="seg-group" role="group" aria-label="Theme">
        {#each THEME_OPTIONS as opt}
          {@const Icon = opt.icon}
          <button
            type="button"
            onclick={() => appState.setTheme(opt.mode)}
            title={opt.label}
            class="seg-btn {appState.themeMode === opt.mode ? 'seg-btn-active' : ''}"
          >
            <Icon size={13} />
            <span>{opt.label}</span>
          </button>
        {/each}
      </div>
    </div>

    <div class="flex-1 flex items-center justify-center">
      <div class="card w-full max-w-md p-8 space-y-6">
        <div class="space-y-2">
          <div class="flex items-center gap-2.5">
            <span
              class="inline-flex h-7 w-7 items-center justify-center rounded-md font-bold text-sm"
              style="background: var(--accent); color: var(--accent-fg);"
            >
              T
            </span>
            <span class="eyebrow">Turmeric</span>
          </div>
          <h1 class="text-xl font-semibold tracking-tight text-ink">Sign in to your workspace</h1>
          <p class="text-sm text-muted">
            Session replay, errors, web vitals, product insights, and ClickHouse SQL.
          </p>
        </div>

        {#if appState.authError}
          <div class="alert-danger">{appState.authError}</div>
        {/if}

        {#if appState.oidcEnabled}
          <a href="/auth/login" class="btn btn-primary w-full py-2.5 no-underline">
            Sign in with SSO
          </a>
          <div class="text-center">
            <button
              type="button"
              onclick={() => (showTokenForm = !showTokenForm)}
              class="text-xs text-muted hover-ink bg-transparent border-0 cursor-pointer"
            >
              {showTokenForm ? 'Hide API token login' : 'Or sign in with an API Bearer token'}
            </button>
          </div>
        {/if}

        {#if !appState.oidcEnabled || showTokenForm}
          <form onsubmit={submitToken} class="space-y-3">
            <label class="block space-y-1.5">
              <span class="text-xs font-medium text-muted">API Bearer Token</span>
              <input
                type="password"
                class="input w-full font-mono"
                placeholder="tmk_..."
                bind:value={tokenInput}
                required
              />
            </label>
            <button
              type="submit"
              class="btn {appState.oidcEnabled ? '' : 'btn-primary'} w-full py-2"
            >
              Connect with token
            </button>
          </form>
        {/if}
      </div>
    </div>
  </div>
{:else}
  <div class="min-h-screen flex bg-canvas text-ink">
    <aside class="w-60 shrink-0 border-r border-theme bg-sidebar flex flex-col">
      <div class="px-4 py-4 border-b border-theme">
        <a href="{base}/sessions" class="flex items-center gap-2.5 mb-3.5 no-underline text-ink">
          <span
            class="inline-flex h-6 w-6 items-center justify-center rounded-md font-bold text-xs"
            style="background: var(--accent); color: var(--accent-fg);"
          >
            T
          </span>
          <span class="font-semibold tracking-tight text-sm">Turmeric</span>
        </a>

        {#if appState.projects.length > 0}
          <Select.Root
            type="single"
            value={appState.activeProjectId}
            items={projectItems}
            onValueChange={(v) => {
              if (v) appState.selectProject(v);
            }}
          >
            <Select.Trigger class="select-trigger" aria-label="Select project">
              <span class="truncate font-medium">
                {appState.activeProject?.name ?? 'Select project'}
              </span>
              <ChevronsUpDown size={14} class="text-muted shrink-0" />
            </Select.Trigger>
            <Select.Portal>
              <Select.Content class="select-popover" sideOffset={4}>
                {#each appState.projects as p (p.id)}
                  <Select.Item value={p.id} label={p.name} class="select-item">
                    {#snippet children({ selected })}
                      <span class="truncate">{p.name}</span>
                      {#if selected}
                        <Check size={14} class="text-accent shrink-0" />
                      {/if}
                    {/snippet}
                  </Select.Item>
                {/each}
              </Select.Content>
            </Select.Portal>
          </Select.Root>
        {/if}
      </div>

      <nav class="flex-1 overflow-y-auto px-3 py-3 space-y-4">
        {#each NAV_GROUPS as group, gi}
          {#if gi > 0}
            <Separator.Root class="h-px bg-surface-2 mx-1" />
          {/if}
          <div class="space-y-0.5">
            <div class="px-2.5 pb-1 text-[10px] font-semibold uppercase tracking-wider text-muted">
              {group.title}
            </div>
            {#each group.items as item}
              {@const Icon = item.icon}
              {@const active = currentSlug === item.slug}
              <a
                href="{base}/{item.slug}"
                aria-current={active ? 'page' : undefined}
                class="nav-link {active ? 'nav-link-active' : ''}"
              >
                <Icon size={15} class="shrink-0" />
                <span class="truncate">{item.label}</span>
              </a>
            {/each}
          </div>
        {/each}
      </nav>

      <div class="p-3 border-t border-theme flex items-center justify-between gap-2">
        <div class="min-w-0">
          <div class="text-xs font-medium text-ink truncate">{appState.actorLabel || 'Signed in'}</div>
          <div class="text-[11px] text-muted truncate">{appState.activeProject?.slug ?? ''}</div>
        </div>
        <button
          type="button"
          class="btn-ghost p-1.5 rounded-md"
          title="Sign out"
          aria-label="Sign out"
          onclick={() => appState.signOut()}
        >
          <LogOut size={14} />
        </button>
      </div>
    </aside>

    <div class="flex-1 min-w-0 flex flex-col">
      <header
        class="sticky top-0 z-20 flex flex-wrap items-center justify-between gap-3 px-6 py-3.5 border-b border-theme bg-canvas/90 backdrop-blur"
      >
        <div class="min-w-0">
          <h1 class="text-base font-semibold tracking-tight text-ink leading-tight">
            {currentNav.label}
          </h1>
          <p class="text-xs text-muted mt-0.5">{currentNav.hint}</p>
        </div>

        <div class="flex items-center gap-2.5 flex-wrap">
          <div class="seg-group" role="group" aria-label="Time range">
            {#each [
              { h: 1, label: '1h' },
              { h: 24, label: '24h' },
              { h: 24 * 7, label: '7d' },
              { h: 24 * 30, label: '30d' },
            ] as opt}
              <button
                type="button"
                onclick={() => (appState.rangeHours = opt.h)}
                class="seg-btn {appState.rangeHours === opt.h ? 'seg-btn-active' : ''}"
              >
                {opt.label}
              </button>
            {/each}
          </div>

          <div class="seg-group" role="group" aria-label="Color theme">
            {#each THEME_OPTIONS as opt}
              {@const Icon = opt.icon}
              <button
                type="button"
                onclick={() => appState.setTheme(opt.mode)}
                title="{opt.label} theme"
                aria-label="{opt.label} theme"
                class="seg-btn {appState.themeMode === opt.mode ? 'seg-btn-active' : ''}"
              >
                <Icon size={13} />
                <span class="hidden sm:inline">{opt.label}</span>
              </button>
            {/each}
          </div>
        </div>
      </header>

      <main class="flex-1 p-6 max-w-[1600px] w-full mx-auto">
        {#if !appState.activeProject}
          <div class="card p-12 text-center text-muted">
            No projects found in this organization.
          </div>
        {:else}
          {@render children()}
        {/if}
      </main>
    </div>
  </div>
{/if}
