<script lang="ts">
  import { appState } from '$lib/appState.svelte';
  import SqlView from '$lib/components/SqlView.svelte';
</script>

{#if appState.activeProject}
  <SqlView api={appState.api} projectId={appState.activeProject.id} />
{/if}
