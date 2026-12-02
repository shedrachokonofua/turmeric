<script lang="ts">
  import { goto, replaceState } from '$app/navigation';
  import { page } from '$app/state';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import ErrorsView from '$lib/components/ErrorsView.svelte';

  const initialFingerprint = $derived(page.url.searchParams.get('fp') ?? '');

  function openSession(sid: string) {
    void goto(`${base}/sessions?id=${encodeURIComponent(sid)}`);
  }

  function handleSelectFingerprint(fp: string) {
    const next = fp
      ? `${base}/errors?fp=${encodeURIComponent(fp)}`
      : `${base}/errors`;
    if (page.url.pathname + page.url.search !== next) {
      replaceState(next, {});
    }
  }
</script>

{#if appState.activeProject}
  <ErrorsView
    api={appState.api}
    projectId={appState.activeProject.id}
    since={appState.sinceIso}
    {initialFingerprint}
    onSelectFingerprint={handleSelectFingerprint}
    onOpenSession={openSession}
  />
{/if}
