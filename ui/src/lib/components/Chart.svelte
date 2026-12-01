<script lang="ts">
  import { onMount } from 'svelte';
  import * as echarts from 'echarts';

  let {
    option,
    height = '300px',
  }: {
    option: Record<string, unknown>;
    height?: string;
  } = $props();

  let el: HTMLDivElement | null = null;
  let instance: echarts.ECharts | null = null;

  onMount(() => {
    if (!el) return;
    instance = echarts.init(el, 'dark');
    const themed = {
      backgroundColor: 'transparent',
      textStyle: { color: '#a1a1aa', fontFamily: 'Inter, sans-serif' },
      ...option,
    };
    instance.setOption(themed, true);
    const ro = new ResizeObserver(() => instance?.resize());
    ro.observe(el);
    return () => {
      ro.disconnect();
      instance?.dispose();
      instance = null;
    };
  });

  $effect(() => {
    if (instance && option) {
      instance.setOption(
        {
          backgroundColor: 'transparent',
          textStyle: { color: '#a1a1aa', fontFamily: 'Inter, sans-serif' },
          ...option,
        },
        true,
      );
    }
  });
</script>

<div bind:this={el} class="w-full" style={`height:${height}`}></div>
EOF'