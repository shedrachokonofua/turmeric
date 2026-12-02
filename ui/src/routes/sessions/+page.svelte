<script lang="ts">
  import { page } from '$app/state';
  import { replaceState } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import SessionsView from '$lib/components/SessionsView.svelte';

  const initialSessionId = $derived(page.url.searchParams.get('id') ?? '');

  function handleSelectSession(sid: string) {
    const next = sid
      ? `${base}/sessions?id=${encodeURIComponent(sid)}`
      : `${base}/sessions`;
    if (page.url.pathname + page.url.search !== next) {
      replaceState(next, {});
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
