<script lang="ts">
  import { appState } from '$lib/appState.svelte';
  import DashboardsAlertsView from '$lib/components/DashboardsAlertsView.svelte';
</script>

{#if appState.activeProject}
  <DashboardsAlertsView api={appState.api} projectId={appState.activeProject.id} />
{/if}
