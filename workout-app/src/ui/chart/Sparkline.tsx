/**
 * Sparkline — the LineChart in miniature for list rows: one series, no axes, no
 * interaction. Stroke is `currentColor` (set text-ink-2 / text-ink-3 on a parent);
 * the newest point gets a dot in ink, a PR at the newest point a red diamond.
 * Decorative by default: the row's text must carry the numbers. Straight segments
 * between sessions, never a smoothed curve (D6).
 *
 *   <Sparkline values={series.map((p) => p.e1rm)} className="text-ink-3" />
 */
import { useMemo } from 'react'
import { curveLinear, line } from 'd3-shape'
import { cn } from '../cn'
import { lttbIndices } from './lttb'
import { linearScale } from './scale'

export interface SparklineProps {
  /** Values oldest → newest. `x` optional (epoch ms); evenly spaced when omitted. */
  values: Array<number | { x: number; y: number }>
  width?: number
  height?: number
  /** Newest point is a PR (red diamond). */
  lastIsPR?: boolean
  /** Accessible label; omit to hide from assistive tech (row text carries the data). */
  label?: string
  className?: string
}

export function Sparkline({ values, width = 72, height = 28, lastIsPR, label, className }: SparklineProps) {
  const pts = useMemo(() => {
    const raw = values
      .map((v, i) => (typeof v === 'number' ? { x: i, y: v } : v))
      .filter((p) => Number.isFinite(p.y))
    if (raw.length <= 40) return raw
    return lttbIndices(raw, 40).map((i) => raw[i])
  }, [values])

  const pad = 4
  const n = pts.length
  let d: string | null = null
  let last: { x: number; y: number } | null = null
  if (n) {
    const ys = pts.map((p) => p.y)
    const lo = Math.min(...ys)
    const hi = Math.max(...ys)
    const xs = linearScale([pts[0].x, pts[n - 1].x], [pad, width - pad])
    const yScale = linearScale(hi - lo < 1e-9 ? [lo - 1, hi + 1] : [lo, hi], [height - pad, pad])
    d = n >= 2 ? line<{ x: number; y: number }>().x((p) => xs(p.x)).y((p) => yScale(p.y)).curve(curveLinear)(pts) : null
    last = { x: n === 1 ? width - pad : xs(pts[n - 1].x), y: yScale(pts[n - 1].y) }
  }

  return (
    <svg
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      className={cn('block shrink-0 overflow-visible', className)}
      role={label ? 'img' : undefined}
      aria-label={label}
      aria-hidden={label ? undefined : true}
    >
      {d && <path d={d} fill="none" stroke="currentColor" strokeWidth={1.5} strokeLinejoin="round" strokeLinecap="round" />}
      {last &&
        (lastIsPR ? (
          <path
            d={`M${last.x} ${last.y - 4}L${last.x + 4} ${last.y}L${last.x} ${last.y + 4}L${last.x - 4} ${last.y}Z`}
            fill="var(--color-pr)"
          />
        ) : (
          <circle cx={last.x} cy={last.y} r={2.5} fill="var(--color-ink)" />
        ))}
    </svg>
  )
}
