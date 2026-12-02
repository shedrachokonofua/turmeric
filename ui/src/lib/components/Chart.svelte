<script lang="ts">
  import { onMount } from 'svelte';
  import * as echarts from 'echarts';
  import { appState } from '../appState.svelte';

  let {
    option,
    height = '300px',
  }: {
    option: Record<string, unknown>;
    height?: string;
  } = $props();

  let el: HTMLDivElement | null = null;
  let instance: echarts.ECharts | null = null;
  let currentTheme = '';

  function renderChart(theme: 'light' | 'dark', opt: Record<string, unknown>) {
    if (!el) return;
    if (!instance || currentTheme !== theme) {
      instance?.dispose();
      instance = echarts.init(el, theme === 'dark' ? 'dark' : undefined);
      currentTheme = theme;
    }
    instance.setOption(
      {
        backgroundColor: 'transparent',
        textStyle: {
          color: theme === 'dark' ? '#a1a1aa' : '#52525b',
          fontFamily: 'Inter, sans-serif',
        },
        ...opt,
      },
      true,
    );
  }

  onMount(() => {
    if (!el) return;
    renderChart(appState.resolvedTheme, option);
    const ro = new ResizeObserver(() => instance?.resize());
    ro.observe(el);
    return () => {
      ro.disconnect();
      instance?.dispose();
      instance = null;
    };
  });

  $effect(() => {
    renderChart(appState.resolvedTheme, option);
  });
</script>

<div bind:this={el} class="w-full" style={`height:${height}`}></div>
EOF'