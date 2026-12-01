<script lang="ts">
  import * as echarts from 'echarts';
  import { onMount } from 'svelte';

  let {
    option,
    height = '280px',
  }: {
    option: Record<string, unknown>;
    height?: string;
  } = $props();

  let el: HTMLDivElement | undefined = $state();
  let instance: echarts.ECharts | undefined;

  onMount(() => {
    if (!el) return;
    instance = echarts.init(el);
    instance.setOption(option, true);
    const observer = new ResizeObserver(() => instance?.resize());
    observer.observe(el);
    return () => {
      observer.disconnect();
      instance?.dispose();
      instance = undefined;
    };
  });

  $effect(() => {
    if (instance && option) {
      instance.setOption(option, true);
    }
  });
</script>

<div bind:this={el} class="w-full" style="height: {height};"></div>
