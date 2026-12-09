/**
 * v3 (Garmin 2b): a workout's heart rate on its detail page (V3-SPEC §10.2 row 20). The chart runs
 * over the workout (time left to right in every language, D9) with the zone bands behind the line
 * and a mark under every logged set. Tapping a set's mark (or the arrow keys) reads out its peak
 * and the heart rate a minute after it ended (`setHeartRate`); dragging elsewhere reads one moment.
 * Time in zones follows as rows with the durations as text, so the chart is never the only way to
 * read anything. Zones: the watch's own (sent with the recording), else the profile's maximum.
 */
import { useMemo, useState, type KeyboardEvent, type PointerEvent } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { curveLinear, line } from 'd3-shape'
import { useSettings } from '@/app/settings'
import { ownerSeries, setHeartRate, stats, zoneBounds, zoneMaxHr, zoneTime, type SeriesLike } from '@/core/heartRate'
import { getHeartRate } from '@/core/heartRateStore'
import type { Session, WorkoutSet } from '@/core/types'
import { tpl, tplText } from '@/features/workout/tpl'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { lttbIndices, linearScale, niceTicks, useElementWidth } from '@/ui/chart'
import { Duration, formatClock } from '@/ui/Duration'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { hrStrings } from '../hrStrings'
import { RecordingOutcomeLine } from './RecordingOutcome'

const HEIGHT = 168
// start: a gutter for the zone digits, so the line never runs over them.
const PAD = { top: 8, bottom: 24, start: 18, end: 36 }
/** A pointer within this many px of a set's mark picks the set. */
const SET_HIT_PX = 22

const ZONE_FILL = ['fill-ink', 'fill-day-a', 'fill-go', 'fill-day-b', 'fill-danger'] as const
const ZONE_OPACITY = [0.05, 0.12, 0.12, 0.16, 0.12] as const

interface Mark {
  set: WorkoutSet
  label: string
  at: number
}

export function SessionHeartRate({
  session,
  sets,
  exerciseName,
}: {
  session: Pick<Session, 'id' | 'startedAt' | 'endedAt' | 'metrics'>
  sets: readonly WorkoutSet[]
  exerciseName: (exerciseId: string) => string
}) {
  const t = useStrings(hrStrings)
  const { profile } = useSettings()
  const rows = useLiveQuery(() => getHeartRate(session.id), [session.id])
  const series = useMemo(() => ownerSeries(rows), [rows])
  const st = useMemo(() => stats(series), [series])
  const watchZones = session.metrics?.source === 'watch' ? session.metrics.zones : null
  const bounds = zoneBounds({ watch: watchZones, maxHr: zoneMaxHr(profile ?? {}) })
  const zones = useMemo(() => {
    if (!series || !bounds) return null
    const z = zoneTime(series, bounds)
    return z.some((x) => x > 0) ? z : null
  }, [series, bounds])

  const marks = useMemo<Mark[]>(() => {
    const done = sets.filter((x) => x.done && x.completedAt > 0)
    const numbers = new Map<string, number>()
    const bySe = new Map<string, WorkoutSet[]>()
    for (const x of done) bySe.set(x.sessionExerciseId, [...(bySe.get(x.sessionExerciseId) ?? []), x])
    for (const list of bySe.values()) {
      let n = 0
      for (const x of [...list].sort((a, b) => a.index - b.index)) if (x.kind !== 'warmup') numbers.set(x.id, ++n)
    }
    return done
      .map((x) => ({
        set: x,
        at: x.completedAt,
        label:
          x.kind === 'warmup'
            ? tplText(t.setWarmup, { name: exerciseName(x.exerciseId) })
            : tplText(t.setName, { name: exerciseName(x.exerciseId), n: numbers.get(x.id) ?? x.index + 1 }),
      }))
      .sort((a, b) => a.at - b.at)
  }, [sets, exerciseName, t])

  // No heart-rate data (a failed or empty recording): the outcome line still says what happened.
  if (!series || !st) return <RecordingOutcomeLine session={session} className="mt-8 px-4" />
  const total = zones ? zones.reduce((a, b) => a + b, 0) : 0

  return (
    <ListGroup title={t.title} className="mt-8">
      <li className="flex flex-col gap-2 px-4 py-3" data-session-hr="">
        <SessionHrChart session={session} series={series} avg={st.avg} max={st.max} marks={marks} bounds={bounds} />
        <p className="text-caption text-ink-3">
          {session.metrics?.source === 'health-connect' ? t.sourceHealthConnect : session.metrics?.source === 'fit' ? t.sourceFit : t.sourceWatch}
          {marks.length > 0 && <> · {t.hint}</>}
        </p>
        <RecordingOutcomeLine session={session} />
      </li>
      {zones && total > 0 ? (
        [4, 3, 2, 1, 0].map((z) => (
          <ListRow key={z} size="md" label={t.zone(z + 1)} description={<ZoneBar share={zones[z] / total} zone={z} />} detail={<Duration seconds={zones[z]} className="text-ink" />} />
        ))
      ) : (
        <ListRow size="md" label={t.zonesTitle} description={t.noZones} />
      )}
    </ListGroup>
  )
}

/** The zone's share of the time as a thin bar in the zone's colour (the duration beside it carries the number). */
function ZoneBar({ share, zone }: { share: number; zone: number }) {
  const bg = ['bg-ink-3', 'bg-day-a', 'bg-go', 'bg-day-b', 'bg-danger'][zone]
  return (
    <span aria-hidden className="mt-1 block h-1 w-full rounded-full bg-sunk">
      <span className={`block h-1 rounded-full ${bg}`} style={{ inlineSize: `${Math.max(0, Math.min(1, share)) * 100}%` }} />
    </span>
  )
}

type Active = { kind: 'set'; i: number } | { kind: 'pt'; i: number } | null

function SessionHrChart({
  session,
  series,
  avg,
  max,
  marks,
  bounds,
}: {
  session: Pick<Session, 'startedAt' | 'endedAt'>
  series: SeriesLike
  avg: number
  max: number
  marks: readonly Mark[]
  bounds: number[] | null
}) {
  const t = useStrings(hrStrings)
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const [active, setActive] = useState<Active>(null)
  const step = (series.stepSec ?? 1) * 1000

  const from = Math.min(session.startedAt, series.t0)
  const to = Math.max(session.endedAt ?? 0, series.t0 + series.bpm.length * step, from + 60_000)

  // Readings only, as (ms, bpm), downsampled to about one point per 2 px.
  const points = useMemo(() => {
    const raw: Array<{ x: number; y: number }> = []
    for (let i = 0; i < series.bpm.length; i++) if (series.bpm[i] > 0) raw.push({ x: series.t0 + i * step, y: series.bpm[i] })
    const target = Math.max(40, Math.round((width || 320) / 2))
    return raw.length > target ? lttbIndices(raw, target).map((i) => raw[i]) : raw
  }, [series, step, width])

  const lo = Math.min(...points.map((p) => p.y))
  const hi = Math.max(...points.map((p) => p.y))
  const ticks = niceTicks(Math.max(0, lo - 5), hi + 5, 4, { integer: true })
  const w = Math.max(width, 1)
  const xs = linearScale([from, to], [PAD.start, w - PAD.end])
  const ys = linearScale(ticks.domain, [HEIGHT - PAD.bottom, PAD.top])
  const d = points.length >= 2 ? line<{ x: number; y: number }>().x((p) => xs(p.x)).y((p) => ys(p.y)).curve(curveLinear)(points) : null
  const [yMin, yMax] = ticks.domain

  const cur = active?.kind === 'pt' ? points[active.i] : null
  const mark = active?.kind === 'set' ? marks[active.i] : null
  const shr = mark ? setHeartRate(series, { startedAt: mark.set.startedAt ?? null, completedAt: mark.set.completedAt }) : null

  const pick = (e: PointerEvent<SVGSVGElement>) => {
    const box = e.currentTarget.getBoundingClientRect()
    const px = e.clientX - box.left
    let best = -1
    for (let i = 0; i < marks.length; i++) if (Math.abs(xs(marks[i].at) - px) <= SET_HIT_PX && (best < 0 || Math.abs(xs(marks[i].at) - px) < Math.abs(xs(marks[best].at) - px))) best = i
    let next: Active
    if (best >= 0) next = { kind: 'set', i: best }
    else if (points.length) {
      const ms = from + ((px - PAD.start) / Math.max(1, w - PAD.start - PAD.end)) * (to - from)
      let p = 0
      for (let i = 1; i < points.length; i++) if (Math.abs(points[i].x - ms) < Math.abs(points[p].x - ms)) p = i
      next = { kind: 'pt', i: p }
    } else next = null
    if (next?.kind !== active?.kind || next?.i !== active?.i) {
      select()
      setActive(next)
    }
  }
  const onKey = (e: KeyboardEvent<SVGSVGElement>) => {
    if (!marks.length) return
    const dir = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0
    if (e.key === 'Escape') return setActive(null)
    if (e.key === 'Home') return setActive({ kind: 'set', i: 0 })
    if (e.key === 'End') return setActive({ kind: 'set', i: marks.length - 1 })
    if (!dir) return
    e.preventDefault()
    setActive((a) => {
      const i = a?.kind === 'set' ? a.i + dir : dir > 0 ? 0 : marks.length - 1
      return { kind: 'set', i: Math.max(0, Math.min(marks.length - 1, i)) }
    })
  }

  return (
    <div className="flex flex-col gap-1">
      {/* Fixed readout above the plot (two lines, so it never jumps): the set, a moment, or avg · max. */}
      <div className="min-h-12 text-body text-ink" aria-live="polite" data-hr-readout="">
        {mark ? (
          <>
            <p className="truncate" dir="auto">
              {mark.label}
            </p>
            <p className="text-ink-2">
              {shr ? (
                <>
                  {tpl(t.setPeak, { peak: <Num value={shr.peak} /> })} ·{' '}
                  {shr.after != null ? tpl(t.setAfter, { after: <Num value={shr.after} /> }) : t.setAfterNone}
                </>
              ) : (
                '–'
              )}
            </p>
          </>
        ) : cur ? (
          <p>
            <Num value={formatClock(Math.max(0, (cur.x - session.startedAt) / 1000))} className="text-ink-2" /> · <Num value={cur.y} unit={t.bpm} />
          </p>
        ) : (
          <p>{tpl(t.avgMax, { avg: <Num value={avg} />, max: <Num value={max} unit={t.bpm} /> })}</p>
        )}
      </div>
      <div ref={ref} dir="ltr" className="w-full">
        {width > 0 && (
          <svg
            width={w}
            height={HEIGHT}
            viewBox={`0 0 ${w} ${HEIGHT}`}
            role="img"
            aria-label={t.chartA11y(avg, max, marks.length)}
            tabIndex={0}
            onKeyDown={onKey}
            onPointerDown={(e) => {
              e.currentTarget.setPointerCapture(e.pointerId)
              pick(e)
            }}
            onPointerMove={(e) => (e.buttons ? pick(e) : undefined)}
            onPointerUp={() => setActive((a) => (a?.kind === 'pt' ? null : a))}
            className="block touch-pan-y outline-offset-2 select-none"
          >
            {/* Zone bands behind everything; the digit in the start gutter names the zone. */}
            {bounds &&
              [0, 1, 2, 3, 4].map((z) => {
                const a = Math.max(yMin, bounds[z])
                const b = Math.min(yMax, bounds[z + 1])
                if (!(b > a)) return null
                const y0 = ys(b)
                const y1 = ys(a)
                return (
                  <g key={z} data-zone-band={z + 1}>
                    <rect x={PAD.start} y={y0} width={w - PAD.start - PAD.end} height={y1 - y0} className={ZONE_FILL[z]} fillOpacity={ZONE_OPACITY[z]} />
                    {y1 - y0 >= 11 && (
                      <text x={PAD.start - 5} y={(y0 + y1) / 2} dy="0.35em" textAnchor="end" className="num fill-ink-3 text-[11px]">
                        {z + 1}
                      </text>
                    )}
                  </g>
                )
              })}
            {ticks.ticks.map((v) => (
              <g key={v}>
                <line x1={PAD.start} x2={w - PAD.end} y1={ys(v)} y2={ys(v)} className="stroke-line" strokeWidth={1} />
                <text x={w - PAD.end + 6} y={ys(v)} dy="0.35em" className="num fill-ink-3 text-caption">
                  {v}
                </text>
              </g>
            ))}
            {mark && (
              <rect
                x={xs(mark.set.startedAt && mark.set.startedAt < mark.at ? mark.set.startedAt : mark.at - 45_000)}
                y={PAD.top}
                width={Math.max(2, xs(mark.at + 60_000) - xs(mark.set.startedAt && mark.set.startedAt < mark.at ? mark.set.startedAt : mark.at - 45_000))}
                height={HEIGHT - PAD.top - PAD.bottom}
                className="fill-ink"
                fillOpacity={0.08}
              />
            )}
            <text x={PAD.start} y={HEIGHT - 4} textAnchor="middle" className="num fill-ink-3 text-caption">
              0:00
            </text>
            <text x={w - PAD.end} y={HEIGHT - 4} textAnchor="end" className="num fill-ink-3 text-caption">
              {formatClock(Math.round((to - session.startedAt) / 1000))}
            </text>
            {d && <path d={d} fill="none" className="stroke-ink" strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />}
            {/* A mark under every logged set. */}
            {marks.map((m) => (
              <line
                key={m.set.id}
                data-set-mark=""
                x1={xs(m.at)}
                x2={xs(m.at)}
                y1={HEIGHT - PAD.bottom - (mark === m ? 12 : 7)}
                y2={HEIGHT - PAD.bottom}
                className={mark === m ? 'stroke-ink' : 'stroke-ink-3'}
                strokeWidth={mark === m ? 3 : 2}
                strokeLinecap="round"
              />
            ))}
            {mark && shr && (
              <g>
                <circle cx={xs(shr.peakAt)} cy={ys(shr.peak)} r={4} className="fill-ink stroke-bg" strokeWidth={2} />
                {shr.after != null && <circle cx={xs(mark.at + 60_000)} cy={ys(shr.after)} r={4} className="fill-bg stroke-ink" strokeWidth={2} />}
              </g>
            )}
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
