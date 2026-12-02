<script lang="ts">
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import PeopleView from '$lib/components/PeopleView.svelte';

  let { children } = $props();

  const initialDistinctId = $derived(
    page.params.id ?? page.url.searchParams.get('id') ?? '',
  );

  function openSession(sid: string) {
    void goto(`${base}/sessions/${encodeURIComponent(sid)}`);
  }

  function handleSelectPerson(id: string, replace = false) {
    const next = id
      ? `${base}/people/${encodeURIComponent(id)}`
      : `${base}/people`;
    if (page.url.pathname !== next || page.url.search !== '') {
      void goto(next, { replaceState: replace, noScroll: true, keepFocus: true });
    }
  }
</script>

{#if appState.activeProject}
  <PeopleView
    api={appState.api}
    projectId={appState.activeProject.id}
    {initialDistinctId}
    onSelectPerson={handleSelectPerson}
    onOpenSession={openSession}
  />
{/if}

{@render children()}
