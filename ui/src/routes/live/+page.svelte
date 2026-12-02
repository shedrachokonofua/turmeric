<script lang="ts">
  import { appState } from '$lib/appState.svelte';
  import LiveDataView from '$lib/components/LiveDataView.svelte';
</script>

{#if appState.activeProject}
  <LiveDataView
    api={appState.api}
    projectId={appState.activeProject.id}
    projectSlug={appState.activeProject.slug}
  />
{/if}
