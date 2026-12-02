/**
 * LineChart — one metric over time (design-principles D4–D6, component-libs §8).
 * Custom SVG + d3-shape; no chart library.
 *
 *   <LineChart
 *     points={[{ x: at, y: 96.5, pr: true, data: point }, …]}   // sorted by x (epoch ms)
 *     label="1RM משוער, לחיצת חזה"
 *     unit="ק״ג"
 *     formatTick={(v) => formatNumber(v, 1)}
 *     formatValue={(v) => `${formatNumber(v, 1)} ק״ג`}
 *     readout={(active) => <Readout active={active} />}         // fixed, ABOVE the plot
 *   />
 *
 * Rules baked in
 *  - Time runs left → right in every locale (DECISIONS D9): the plot is dir="ltr";
 *    only the labels around it follow the reading direction. Y ticks sit on the right,
 *    next to the newest data (Stocks-app style).
 *  - 2 px line, visible points, PR points = red diamond (shape + colour) with a direct
 *    "PR" label on the latest one, low-confidence points hollow. No area fill, no legend.
 *  - Tabular tick labels, unit as the axis title, and a note when the axis does not start at 0.
 *  - Scrubbing: touch-action pan-y + pointer capture, nearest point by binary search,
 *    haptic select() per step, ←/→/Home/End/Escape on the keyboard, an aria-live readout,
 *    and a visually hidden data table.
 *  - Straight segments between sessions (D6: no smoothed curves) — each point is one
 *    logged session, nothing is implied between them.
 *  - 1–2 points: an honest "log one more session" note (a caller can replace it with a
 *    more specific one through `note`).
 *  - Draws in once on first mount (pathLength), skipped under reduced motion.
 *  - Text-size aware: label gutters and paddings scale with the root font size, so axis
 *    labels never collide at 200 % text.
 *  - More than `maxPoints` (200) points: LTTB downsampling that never drops PR points.
 */
import { useEffect, useId, useMemo, useRef, useState, type ReactNode } from 'react'
import { curveLinear, line } from 'd3-shape'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '../cn'
import { m, spring, useReducedMotion } from '../motion'
import { downsample } from './lttb'
import { linearScale, nearestIndex, timeTicks, valueDomain, type TimeTick } from './scale'
import { chartStrings } from './strings'
import { useElementWidth } from './useElementWidth'

export interface LinePoint<D = unknown> {
  /** Epoch ms. */
  x: number
  y: number
  /** Personal record: drawn as a red diamond. */
  pr?: boolean
  /** Low-confidence estimate: drawn hollow. */
  hollow?: boolean
  /** Anything the readout needs (e.g. the session's best set). */
  data?: D
}

export interface ActivePoint<D = unknown> {
  point: LinePoint<D>
  index: number
  /** The previous plotted point, for "vs last time" deltas. */
  prev: LinePoint<D> | null
}

export interface LineChartProps<D = unknown> {
  points: LinePoint<D>[]
  /** Accessible name of the chart (metric + exercise). */
  label: string
  /** Axis title: the unit of the y values ("ק״ג", "חזרות"). */
  unit?: string
  /** Tick text without unit. */
  formatTick: (v: number) => string
  /** Plain-text value with unit, for the live region and the data table. */
  formatValue: (v: number) => string
  /** Fixed readout above the plot. Receives the scrubbed point, or null at rest. */
  readout?: (active: ActivePoint<D> | null) => ReactNode
  /** Plot height in px (the x-axis labels add 28). */
  height?: number
  /** Integer values (reps): integer ticks. */
  integer?: boolean
  weekStartsOn?: 0 | 1
  maxPoints?: number
  /** Shown instead of the plot content when there are no points. */
  emptyText?: ReactNode
  /** Replaces the chart's own honesty note (1–2 points / axis not at 0); null hides it. */
  note?: ReactNode
  /** Extra footnote, shown after the chart's own honesty note. */
  footnote?: ReactNode
  /** Colour of the ring around points: the surface the chart sits on. */
  surface?: string
  className?: string
}

const X_AXIS = 28
const PAD_TOP = 24
const PAD_START = 8
const DOT_GAP = 7 // min px between points to draw every dot

export function LineChart<D = unknown>({
  points,
  label,
  unit,
  formatTick,
  formatValue,
  readout,
  height = 176,
  integer,
  weekStartsOn = 0,
  maxPoints = 200,
  emptyText,
  note: noteOverride,
  footnote,
  surface = 'var(--color-bg)',
  className,
}: LineChartProps<D>) {
  const s = useStrings(chartStrings)
  const locale = useLocale()
  const reduced = useReducedMotion()
  const hintId = useId()
  const [boxRef, width] = useElementWidth<HTMLDivElement>()
  // px per CSS rem / 16: label sizes are rem-based, so their gutters scale with them.
  const k = useMemo(() => rootFontScale(), [width])
  const xAxis = X_AXIS * k
  const [active, setActive] = useState<number | null>(null)
  const activeRef = useRef<number | null>(null)
  activeRef.current = active
  const dragging = useRef(false)

  const plotted = useMemo(() => downsample(points, maxPoints, (p) => !!p.pr), [points, maxPoints])
  const n = plotted.length

  // A new series (metric / range switch) resets the scrubber.
  const [lastPoints, setLastPoints] = useState(points)
  if (lastPoints !== points) {
    setLastPoints(points)
    setActive(null)
  }

  const dom = useMemo(() => valueDomain(plotted.map((p) => p.y), { count: 4, integer }), [plotted, integer])
  const tickTexts = dom.ticks.map(formatTick)
  const yLabelW = Math.max(28 * k, Math.max(...tickTexts.map((t) => t.length), (unit ?? '').length) * 7.6 * k + 4)

  const plotLeft = PAD_START
  const plotRight = Math.max(plotLeft + 1, width - yLabelW - 12)
  const plotTop = PAD_TOP * k
  const plotBottom = height - 6
  const x0 = n ? plotted[0].x : 0
  const x1 = n ? plotted[n - 1].x : 1
  const xScale = linearScale([x0, x1], [plotLeft, plotRight])
  const yScale = linearScale(dom.domain, [plotBottom, plotTop])
  const xs = plotted.map((p) => xScale(p.x))

  const [d0, d1] = dom.domain
  const path = useMemo(() => {
    if (n < 2 || !width) return null
    const xsc = linearScale([x0, x1], [plotLeft, plotRight])
    const ysc = linearScale([d0, d1], [plotBottom, plotTop])
    return line<LinePoint<D>>()
      .x((p) => xsc(p.x))
      .y((p) => ysc(p.y))
      .curve(curveLinear)(plotted)
  }, [plotted, n, width, x0, x1, d0, d1, plotLeft, plotRight, plotBottom, plotTop])

  // Draw-in once, on the first mount that has a line.
  const drawn = useRef(false)
  const drawInitial = !drawn.current && !reduced && path ? { pathLength: 0 } : false
  useEffect(() => {
    if (path) drawn.current = true
  }, [path])

  const xTicks: TimeTick[] = useMemo(() => {
    if (!n || !width) return []
    if (x1 - x0 < 864e5) return [{ t: x0, unit: 'day' }]
    return timeTicks(x0, x1, Math.max(1, Math.floor((plotRight - plotLeft) / 78)), weekStartsOn)
  }, [n, width, x0, x1, plotLeft, plotRight, weekStartsOn])

  const tickLabel = (t: TimeTick) => {
    if (t.unit === 'year') return fmtDate(t.t, locale, { year: 'numeric' })
    if (t.unit === 'month') {
      const d = new Date(t.t)
      return fmtDate(t.t, locale, d.getMonth() === 0 ? { month: 'short', year: '2-digit' } : { month: 'short' })
    }
    return fmtDate(t.t, locale, { day: 'numeric', month: 'short' })
  }
  const longDate = (t: number) => fmtDate(t, locale, { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' })

  // Points are beads on the line (no ring, so a plateau never reads as a dashed line) and
  // shrink as they crowd; PR, hollow and active markers keep a surface ring.
  const gap = n > 1 ? (plotRight - plotLeft) / (n - 1) : Infinity
  const dense = gap < DOT_GAP
  const dotR = gap >= 22 ? 3.5 : gap >= 13 ? 3 : 2.5
  const lastPR = (() => {
    for (let i = n - 1; i >= 0; i--) if (plotted[i].pr) return i
    return -1
  })()

  /* ── interaction ── */

  const setIndex = (i: number | null) => {
    if (i === activeRef.current) return
    activeRef.current = i
    setActive(i)
    if (i != null) select()
  }

  const scrubTo = (clientX: number) => {
    const el = boxRef.current
    if (!el || !n) return
    setIndex(nearestIndex(xs, clientX - el.getBoundingClientRect().left))
  }

  const onKeyDown = (e: React.KeyboardEvent) => {
    if (!n) return
    const cur = activeRef.current
    let next: number | null | undefined
    // The plot is always LTR (time runs left → right), so ArrowRight = later in every locale.
    if (e.key === 'ArrowRight') next = cur == null ? n - 1 : Math.min(n - 1, cur + 1)
    else if (e.key === 'ArrowLeft') next = cur == null ? n - 1 : Math.max(0, cur - 1)
    else if (e.key === 'Home') next = 0
    else if (e.key === 'End') next = n - 1
    else if (e.key === 'Escape') next = null
    if (next === undefined) return
    e.preventDefault()
    setIndex(next)
  }

  const act = active != null && active < n ? active : null
  const activePoint: ActivePoint<D> | null =
    act != null ? { point: plotted[act], index: act, prev: act > 0 ? plotted[act - 1] : null } : null

  const liveText = activePoint
    ? `${longDate(activePoint.point.x)}: ${formatValue(activePoint.point.y)}${activePoint.point.pr ? `, ${s.prLong}` : ''}${
        activePoint.point.hollow ? `, ${s.lowConfidence}` : ''
      }`
    : ''

  const axisNote = n > 2 && !dom.includesZero ? s.axisFrom(formatTick(dom.domain[0])) : null
  const note = noteOverride !== undefined ? noteOverride : n === 1 ? s.onePoint : n === 2 ? s.twoPoints : axisNote
  const tablePoints = points.length <= 400 ? points : plotted

  const crisp = (v: number) => Math.round(v) + 0.5

  return (
    <figure className={cn('m-0 flex flex-col', className)}>
      {readout && <div>{readout(activePoint)}</div>}
      <div className="sr-only-live" aria-live="polite" aria-atomic="true">
        {liveText}
      </div>

      <div
        ref={boxRef}
        dir="ltr"
        tabIndex={n ? 0 : -1}
        role="group"
        aria-label={label}
        aria-describedby={n ? hintId : undefined}
        onKeyDown={onKeyDown}
        onBlur={() => setIndex(null)}
        onPointerDown={(e) => {
          if (!n || (e.pointerType === 'mouse' && e.button !== 0)) return
          dragging.current = true
          e.currentTarget.setPointerCapture?.(e.pointerId)
          scrubTo(e.clientX)
        }}
        onPointerMove={(e) => {
          if (dragging.current || e.pointerType === 'mouse') scrubTo(e.clientX)
        }}
        onPointerUp={(e) => {
          dragging.current = false
          if (e.pointerType !== 'mouse') setIndex(null)
        }}
        onPointerCancel={() => {
          dragging.current = false
          setIndex(null)
        }}
        onPointerLeave={(e) => {
          if (e.pointerType === 'mouse' && !dragging.current) setIndex(null)
        }}
        className="relative select-none rounded-sm outline-offset-4 [touch-action:pan-y] [-webkit-touch-callout:none]"
        style={{ height: height + xAxis }}
      >
        <span id={hintId} className="sr-only">
          {s.keyboardHint}
        </span>
        {width > 0 && (
          <svg width={width} height={height + xAxis} className="absolute inset-0 block overflow-visible" aria-hidden>
            {/* value gridlines */}
            {dom.ticks.map((t) => (
              <line
                key={t}
                x1={0}
                x2={plotRight + 6}
                y1={crisp(yScale(t))}
                y2={crisp(yScale(t))}
                stroke={t === 0 && dom.domain[0] < 0 ? 'var(--color-control)' : 'var(--color-line)'}
                strokeWidth={1}
                shapeRendering="crispEdges"
              />
            ))}
            {/* time ticks */}
            {xTicks.map((t) => {
              const x = n === 1 ? xScale(x0) : xScale(t.t)
              return (
                <line
                  key={t.t}
                  x1={crisp(x)}
                  x2={crisp(x)}
                  y1={plotBottom}
                  y2={plotBottom + 5}
                  stroke="var(--color-control)"
                  strokeWidth={1}
                  shapeRendering="crispEdges"
                />
              )
            })}

            {/* scrub crosshair */}
            {act != null && (
              <line
                x1={crisp(xs[act])}
                x2={crisp(xs[act])}
                y1={plotTop - 8}
                y2={plotBottom}
                stroke="var(--color-ink-3)"
                strokeWidth={1}
                shapeRendering="crispEdges"
              />
            )}

            {path && (
              <m.path
                d={path}
                fill="none"
                stroke="var(--color-ink)"
                strokeWidth={2}
                strokeLinejoin="round"
                strokeLinecap="round"
                initial={drawInitial}
                animate={{ pathLength: 1 }}
                transition={spring.slow}
              />
            )}

            <m.g initial={drawInitial ? { opacity: 0 } : false} animate={{ opacity: 1 }} transition={spring.slow}>
              {plotted.map((p, i) => {
                const cx = xs[i]
                const cy = yScale(p.y)
                const isActive = i === act
                if (p.pr) return <Diamond key={i} cx={cx} cy={cy} r={isActive ? 7 : 5.5} surface={surface} />
                if (p.hollow)
                  return (
                    <circle
                      key={i}
                      cx={cx}
                      cy={cy}
                      r={isActive ? 5 : 3.5}
                      fill={surface}
                      stroke="var(--color-ink)"
                      strokeWidth={2}
                    />
                  )
                if (dense && !isActive && i !== n - 1) return null
                return (
                  <circle
                    key={i}
                    cx={cx}
                    cy={cy}
                    r={isActive ? 5 : n === 1 ? 4.5 : dotR}
                    fill="var(--color-ink)"
                    stroke={surface}
                    strokeWidth={isActive || n === 1 ? 4 : 0}
                    paintOrder="stroke"
                  />
                )
              })}
            </m.g>
          </svg>
        )}

        {/* y-axis: unit title + tabular tick labels on the right */}
        {width > 0 && (
          <>
            {unit && (
              <span
                className="absolute top-0 text-caption text-ink-3"
                style={{ insetInlineStart: plotRight + 12 }}
              >
                {unit}
              </span>
            )}
            {dom.ticks.map((t, i) => (
              <span
                key={t}
                className="num absolute -translate-y-1/2 text-caption leading-none text-ink-3"
                style={{ insetInlineStart: plotRight + 12, top: yScale(t) }}
              >
                {tickTexts[i]}
              </span>
            ))}
            {/* x-axis labels, start-aligned at their tick */}
            {xTicks.map((t, i) => {
              const text = tickLabel(t)
              const x = n === 1 ? xScale(x0) : xScale(t.t)
              const w = text.length * 7.2 * k
              const centered = n === 1 || xTicks.length === 1
              const left = centered ? Math.max(0, Math.min(width - w, x - w / 2)) : x + 4
              if (!centered && left + w > width + 2) return null
              if (!centered && i < xTicks.length - 1 && left + w > xScale(xTicks[i + 1].t)) return null
              return (
                <span
                  key={t.t}
                  className="absolute whitespace-nowrap text-caption leading-none text-ink-3"
                  style={{ insetInlineStart: left, top: plotBottom + 9 * k }}
                >
                  {/* bdi: a Hebrew date keeps its own order; the span itself stays in the LTR plot space */}
                  <bdi>{text}</bdi>
                </span>
              )
            })}
            {/* direct label for the newest PR marker */}
            {lastPR >= 0 && (
              <span
                aria-hidden
                className="absolute -translate-x-1/2 text-caption font-bold leading-none text-pr"
                style={{
                  insetInlineStart: Math.max(plotLeft + 12, Math.min(plotRight - 8, xs[lastPR])),
                  top: Math.max(0, yScale(plotted[lastPR].y) - 24 * k),
                }}
              >
                {s.pr}
              </span>
            )}
          </>
        )}

        {n === 0 && (
          <div className="absolute inset-x-0 top-0 grid place-items-center px-6 text-center text-body text-ink-2" style={{ height }}>
            {emptyText ?? s.noData}
          </div>
        )}
      </div>

      {(note || footnote) && (
        <figcaption className="mt-1 flex flex-col gap-0.5 text-caption text-ink-3">
          {note && <span>{note}</span>}
          {footnote && <span>{footnote}</span>}
        </figcaption>
      )}

      {tablePoints.length > 0 && (
        <div className="sr-only">
        <table>
          <caption>{label}</caption>
          <thead>
            <tr>
              <th scope="col">{s.date}</th>
              <th scope="col">{s.value}</th>
            </tr>
          </thead>
          <tbody>
            {tablePoints.map((p, i) => (
              <tr key={i}>
                <td>{longDate(p.x)}</td>
                <td>
                  {formatValue(p.y)}
                  {p.pr ? ` (${s.prLong})` : ''}
                  {p.hollow ? ` (${s.lowConfidence})` : ''}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        </div>
      )}
    </figure>
  )
}

/** PR marker: a diamond in the PR red with a ring in the surface colour. */
function Diamond({ cx, cy, r, surface }: { cx: number; cy: number; r: number; surface: string }) {
  return (
    <path
      d={`M${cx} ${cy - r}L${cx + r} ${cy}L${cx} ${cy + r}L${cx - r} ${cy}Z`}
      fill="var(--color-pr)"
      stroke={surface}
      strokeWidth={4}
      strokeLinejoin="round"
      paintOrder="stroke"
    />
  )
}

/** Root font size relative to the 16 px default (2 at 200 % text). */
function rootFontScale(): number {
  if (typeof document === 'undefined') return 1
  const px = parseFloat(getComputedStyle(document.documentElement).fontSize)
  return Number.isFinite(px) && px > 0 ? Math.max(1, px / 16) : 1
}
