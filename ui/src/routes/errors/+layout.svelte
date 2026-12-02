<script lang="ts">
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import ErrorsView from '$lib/components/ErrorsView.svelte';

  let { children } = $props();

  const initialFingerprint = $derived(
    page.params.fingerprint ?? page.url.searchParams.get('fp') ?? '',
  );

  function openSession(sid: string) {
    void goto(`${base}/sessions/${encodeURIComponent(sid)}`);
  }

  function handleSelectFingerprint(fp: string, replace = false) {
    const next = fp
      ? `${base}/errors/${encodeURIComponent(fp)}`
      : `${base}/errors`;
    if (page.url.pathname !== next || page.url.search !== '') {
      void goto(next, { replaceState: replace, noScroll: true, keepFocus: true });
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

{@render children()}
