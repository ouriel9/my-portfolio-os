/**
 * v3 (b, phase 2a): an imported activity's heart rate on its detail page (V3-SPEC §10.2 row 25): the
 * average and maximum, a chart over the activity (time runs left to right in every language, D9),
 * time in zones (when the profile gives a maximum or a birth year). Where it came from is the page's
 * source line ("From Garmin Connect via Health Connect").
 *
 * One series, so no legend; a 2 px line in ink, recessive grid. Dragging across the chart (or the
 * arrow keys) reads one moment out above the plot. The zone rows carry the numbers as text, so the
 * chart is never the only way to read them.
 */
import { useMemo, useState, type KeyboardEvent, type PointerEvent } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { curveLinear, line } from 'd3-shape'
import { useSettings } from '@/app/settings'
import { getHeartRate } from '@/core/heartRateStore'
import { combinedHeartRate, heartRateSummary, zoneProfile, zoneSeconds } from '@/core/importMap'
import type { Activity } from '@/core/types'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { lttbIndices, linearScale, niceTicks, useElementWidth } from '@/ui/chart'
import { Duration, formatClock } from '@/ui/Duration'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Interp } from '@/features/programs/components/Interp'
import { importStrings } from '../strings'

const HEIGHT = 128
const PAD = { top: 8, bottom: 22, start: 8, end: 36 }

export function ImportedHeartRate({ activity }: { activity: Pick<Activity, 'id' | 'metrics'> }) {
  const t = useStrings(importStrings)
  const { profile } = useSettings()
  const series = useLiveQuery(() => getHeartRate(activity.id), [activity.id])
  const hr = useMemo(() => (series?.length ? combinedHeartRate(series) : null), [series])
  const sum = useMemo(() => (hr ? heartRateSummary(hr.bpm) : null), [hr])
  const { maxHr, restingHr } = zoneProfile(profile ?? {}, undefined, activity.metrics?.hrRest)
  const zones = useMemo(() => (hr && maxHr ? zoneSeconds(hr.bpm, maxHr, restingHr) : null), [hr, maxHr, restingHr])
  if (!hr || !sum) return null

  const zoneTotal = zones ? zones.reduce((a, b) => a + b, 0) : 0

  return (
    <ListGroup title={t.hrTitle} className="mt-6">
      <li className="flex flex-col gap-2 px-4 py-3">
        <HeartRateChart bpm={hr.bpm} avg={sum.avg} max={sum.max} />
      </li>
      {zones && zoneTotal > 0 ? (
        [4, 3, 2, 1, 0].map((z) => (
          <ListRow
            key={z}
            size="md"
            label={t.zone(z + 1)}
            description={<ZoneBar share={zones[z] / zoneTotal} />}
            detail={<Duration seconds={zones[z]} className="text-ink" />}
          />
        ))
      ) : (
        <ListRow size="md" label={t.zonesTitle} description={t.noZones} />
      )}
    </ListGroup>
  )
}

/** The share of the zone time as a thin bar (the duration beside it carries the number). */
function ZoneBar({ share }: { share: number }) {
  return (
    <span aria-hidden className="mt-1 block h-1 w-full rounded-full bg-sunk">
      <span className="block h-1 rounded-full bg-ink-3" style={{ inlineSize: `${Math.max(0, Math.min(1, share)) * 100}%` }} />
    </span>
  )
}

function HeartRateChart({ bpm, avg, max }: { bpm: readonly number[]; avg: number; max: number }) {
  const t = useStrings(importStrings)
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [active, setActive] = useState<number | null>(null)

  // Readings only (0 = none), as (second, bpm); downsampled to about one point per 2 px.
  const points = useMemo(() => {
    const raw: Array<{ x: number; y: number }> = []
    for (let i = 0; i < bpm.length; i++) if (bpm[i] > 0) raw.push({ x: i, y: bpm[i] })
    const target = Math.max(40, Math.round((width || 320) / 2))
    return raw.length > target ? lttbIndices(raw, target).map((i) => raw[i]) : raw
  }, [bpm, width])

  const lo = Math.min(...points.map((p) => p.y))
  const hi = Math.max(...points.map((p) => p.y))
  const ticks = niceTicks(Math.max(0, lo - 5), hi + 5, 4, { integer: true })
  const w = Math.max(width, 1)
  const xs = linearScale([0, Math.max(1, bpm.length - 1)], [PAD.start, w - PAD.end])
  const ys = linearScale(ticks.domain, [HEIGHT - PAD.bottom, PAD.top])
  const d = points.length >= 2 ? line<{ x: number; y: number }>().x((p) => xs(p.x)).y((p) => ys(p.y)).curve(curveLinear)(points) : null
  const cur = active != null ? points[active] : null

  const pick = (e: PointerEvent<SVGSVGElement>) => {
    const box = e.currentTarget.getBoundingClientRect()
    const sec = ((e.clientX - box.left - PAD.start) / Math.max(1, w - PAD.start - PAD.end)) * (bpm.length - 1)
    let best = 0
    for (let i = 1; i < points.length; i++) if (Math.abs(points[i].x - sec) < Math.abs(points[best].x - sec)) best = i
    if (best !== active) {
      select()
      setActive(best)
    }
  }
  const onKey = (e: KeyboardEvent<SVGSVGElement>) => {
    const step = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0
    if (e.key === 'Escape') return setActive(null)
    if (e.key === 'Home') return setActive(0)
    if (e.key === 'End') return setActive(points.length - 1)
    if (!step) return
    e.preventDefault()
    setActive((a) => Math.max(0, Math.min(points.length - 1, (a ?? (step > 0 ? -1 : points.length)) + step)))
  }

  return (
    <div className="flex flex-col gap-1">
      {/* Fixed readout above the plot: the average and maximum, or the moment under the finger. */}
      <p className="min-h-6 text-body text-ink" aria-live="polite">
        {cur ? (
          <>
            <Num value={formatClock(cur.x)} className="text-ink-2" /> · <Num value={cur.y} unit={t.bpm} />
          </>
        ) : (
          <Interp text={t.hrAvgMax} values={{ avg: <Num value={avg} />, max: <Num value={max} unit={t.bpm} /> }} />
        )}
      </p>
      <div ref={ref} dir="ltr" className="w-full">
        {width > 0 && (
          <svg
            width={w}
            height={HEIGHT}
            viewBox={`0 0 ${w} ${HEIGHT}`}
            role="img"
            aria-label={t.hrChart(avg, max)}
            tabIndex={0}
            onKeyDown={onKey}
            onPointerDown={(e) => {
              e.currentTarget.setPointerCapture(e.pointerId)
              pick(e)
            }}
            onPointerMove={(e) => (e.buttons || e.pointerType === 'mouse' ? pick(e) : undefined)}
            onPointerUp={() => setActive(null)}
            onPointerLeave={() => setActive(null)}
            className="block touch-pan-y outline-offset-2 select-none"
          >
            {ticks.ticks.map((v) => (
              <g key={v}>
                <line x1={PAD.start} x2={w - PAD.end} y1={ys(v)} y2={ys(v)} className="stroke-line" strokeWidth={1} />
                <text x={w - PAD.end + 6} y={ys(v)} dy="0.35em" className="num fill-ink-3 text-caption">
                  {v}
                </text>
              </g>
            ))}
            <text x={PAD.start} y={HEIGHT - 4} className="num fill-ink-3 text-caption">
              0:00
            </text>
            <text x={w - PAD.end} y={HEIGHT - 4} textAnchor="end" className="num fill-ink-3 text-caption">
              {/* The series holds one slot per second of the activity: its length is the duration (1:15:00, not 1:14:59). */}
              {formatClock(bpm.length)}
            </text>
            {d && <path d={d} fill="none" className="stroke-ink" strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />}
            {cur && (
              <g>
                <line x1={xs(cur.x)} x2={xs(cur.x)} y1={PAD.top} y2={HEIGHT - PAD.bottom} className="stroke-ink-3" strokeWidth={1} />
                <circle cx={xs(cur.x)} cy={ys(cur.y)} r={4} className="fill-ink stroke-bg" strokeWidth={2} />
              </g>
            )}
          </svg>
        )}
      </div>
    </div>
  )
}
