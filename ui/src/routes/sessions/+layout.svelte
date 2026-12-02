<script lang="ts">
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import SessionsView from '$lib/components/SessionsView.svelte';

  let { children } = $props();

  const initialSessionId = $derived(
    page.params.id ?? page.url.searchParams.get('id') ?? '',
  );

  function handleSelectSession(sid: string, replace = false) {
    const next = sid
      ? `${base}/sessions/${encodeURIComponent(sid)}`
      : `${base}/sessions`;
    if (page.url.pathname !== next || page.url.search !== '') {
      void goto(next, { replaceState: replace, noScroll: true, keepFocus: true });
    }
  }
</script>

{#if appState.activeProject}
  <SessionsView
    api={appState.api}
    projectId={appState.activeProject.id}
    since={appState.sinceIso}
    {initialSessionId}
    onSelectSession={handleSelectSession}
  />
{/if}

{@render children()}
