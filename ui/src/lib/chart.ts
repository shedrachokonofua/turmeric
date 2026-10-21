import type { EChartsOption } from 'echarts';
import type { Counts } from './api';

export function chartOption(counts: Counts): EChartsOption {
  return {
    tooltip: { trigger: 'axis' },
    legend: { type: 'scroll' },
    grid: { left: 48, right: 24, bottom: 40, top: 48, containLabel: true },
    xAxis: { type: 'time' },
    yAxis: { type: 'value', minInterval: 1 },
    series: counts.series.map((series) => ({
      name: series.event,
      type: 'line',
      showSymbol: false,
      data: series.points.map((point) => [point.t, point.count]),
    })),
  };
}
