<script lang="ts">
  import { appState } from '$lib/appState.svelte';
  import InsightsView from '$lib/components/InsightsView.svelte';
</script>

{#if appState.activeProject}
  <InsightsView api={appState.api} projectId={appState.activeProject.id} />
{/if}
