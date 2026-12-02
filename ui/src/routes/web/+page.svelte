<script lang="ts">
  import { appState } from '$lib/appState.svelte';
  import WebAnalyticsView from '$lib/components/WebAnalyticsView.svelte';
</script>

{#if appState.activeProject}
  <WebAnalyticsView
    api={appState.api}
    projectId={appState.activeProject.id}
    since={appState.sinceIso}
  />
{/if}
