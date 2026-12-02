<script lang="ts">
  import { onMount } from 'svelte';
  import { goto } from '$app/navigation';
  import { base } from '$app/paths';

  onMount(() => {
    void goto(`${base}/sessions`, { replaceState: true });
  });
</script>

<div class="p-8 text-sm text-muted">Redirecting to sessions…</div>
