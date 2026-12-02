<script lang="ts">
  import { goto, replaceState } from '$app/navigation';
  import { page } from '$app/state';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import PeopleView from '$lib/components/PeopleView.svelte';

  const initialDistinctId = $derived(page.url.searchParams.get('id') ?? '');

  function openSession(sid: string) {
    void goto(`${base}/sessions?id=${encodeURIComponent(sid)}`);
  }

  function handleSelectPerson(id: string) {
    const next = id
      ? `${base}/people?id=${encodeURIComponent(id)}`
      : `${base}/people`;
    if (page.url.pathname + page.url.search !== next) {
      replaceState(next, {});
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
