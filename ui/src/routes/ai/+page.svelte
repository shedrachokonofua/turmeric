<script lang="ts">
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import AiHubView from '$lib/components/AiHubView.svelte';

  function openSession(sid: string, at = 0) {
    void goto(`${base}/sessions/${encodeURIComponent(sid)}?at_ms=${at??0}`);
  }
</script>

{#if appState.activeProject}
  <AiHubView
    api={appState.api}
    projectId={appState.activeProject.id}
    projectSlug={appState.activeProject.slug}
    onOpenSession={openSession}
  />
{/if}
