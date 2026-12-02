<script lang="ts">
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';
  import { appState } from '$lib/appState.svelte';
  import AiHubView from '$lib/components/AiHubView.svelte';

  function openSession(sid: string) {
    void goto(`${base}/sessions?id=${encodeURIComponent(sid)}`);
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
