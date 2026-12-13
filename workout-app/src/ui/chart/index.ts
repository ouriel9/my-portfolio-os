/**
 * Charts — import from '@/ui/chart'. Custom SVG + d3-shape (no chart library).
 * LineChart: one metric over time with scrubbing. Sparkline: the same in miniature for rows.
 * scale/lttb: the pure maths (unit-tested in chart.test.ts).
 */
export { LineChart, type LineChartProps, type LinePoint, type ActivePoint } from './LineChart'
export { Sparkline, type SparklineProps } from './Sparkline'
export { linearScale, niceTicks, niceStep, valueDomain, timeTicks, nearestIndex, type TimeTick } from './scale'
export { lttbIndices, downsample } from './lttb'
export { useElementWidth } from './useElementWidth'
