/**
 * CONTRACT (owned by the progress/history module): the exercise page's Progress section.
 * <ExerciseProgress exerciseId="barbell-bench-press" /> — full-width panel, brings its own
 * 16-px gutter; no page header.
 *
 * Metric (e1RM / weight / volume / reps) × range (1M / 3M / 1Y / All) → one LineChart with
 * PR markers and scrubbing. Headline value with the change since the range start; the e1RM
 * headline names the set it comes from ("≈ 118 ק״ג · מתוך 100 × 6").
 * The chart opens on e1RM only when the recent sets are in its range (≤ 10–12 reps);
 * high-rep work opens on weight or reps (lib/metrics.defaultMetricFor), and an e1RM chart
 * that has to leave sessions out says how many.
 * Bodyweight exercises lead with reps and added load; timed exercises (plank) chart the
 * longest hold; per-hand dumbbells are labelled.
 */
import { useMemo, useState } from 'react'
import { exerciseSeries, traitsOf } from '@/core/stats'
import { formatNumber } from '@/core/units'
import { useBodyweights, useExerciseSets } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { useExercise } from '@/data/library'
import { fmtDate, fmtNumber, useL, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { LineChart, type ActivePoint, type LinePoint } from '@/ui/chart'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { PRMark } from '@/ui/PRMark'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { AdaptiveSegmentedControl } from '@/features/exercises/components/AdaptiveSegmentedControl'
import { Skeleton, SkeletonGroup } from '@/ui/Skeleton'
import { useProgressFormat } from '../format'
import { makeBodyweightAt } from '../lib/bodyweight'
import {
  availableMetrics,
  defaultMetricFor,
  e1rmSources,
  inRange,
  METRIC_KIND,
  metricSeries,
  RANGES,
  rangeStart,
  withDurations,
  type MetricId,
  type MetricPoint,
  type RangeId,
} from '../lib/metrics'
import { weekStartFor } from '../lib/weeks'
import { progressStrings } from '../strings'
import { Delta } from './Delta'
import { ExerciseEmpty } from './ExerciseEmpty'
import { SetValue } from './SetValue'

const RANGE_KEY = 'forma.progress.range'

function readRange(): RangeId {
  try {
    const v = localStorage.getItem(RANGE_KEY)
    if (v === '1m' || v === '3m' || v === '1y' || v === 'all') return v
  } catch {
    /* storage unavailable */
  }
  return '3m'
}

export function ExerciseProgress({ exerciseId }: { exerciseId: string }) {
  const s = useStrings(progressStrings)
  const { locale, text } = useL()
  const settings = useSettings()
  const fmt = useProgressFormat()
  const ex = useExercise(exerciseId)
  const sets = useExerciseSets(exerciseId)
  const bodyweights = useBodyweights()

  const traits = useMemo(() => traitsOf(ex), [ex])
  const timed = ex?.logType === 'duration'
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights ?? []), [bodyweights])
  const series = useMemo(
    () => (sets && bodyweights ? withDurations(exerciseSeries(sets, traits, bwAt), sets) : undefined),
    [sets, bodyweights, traits, bwAt],
  )
  const sources = useMemo(() => (sets ? e1rmSources(sets, traits, bwAt) : new Map()), [sets, traits, bwAt])
  const hasBw = (bodyweights?.length ?? 0) > 0
  const metrics = availableMetrics(traits, hasBw, timed)
  const preferred = useMemo(() => (series && sets ? defaultMetricFor(series, sets, traits, timed) : null), [series, sets, traits, timed])

  // Per-exercise metric choice (resets when the panel shows another exercise).
  const [choice, setChoice] = useState<{ id: string; metric: MetricId | null }>({ id: exerciseId, metric: null })
  const chosen = choice.id === exerciseId ? choice.metric : null
  const metric: MetricId = chosen && metrics.includes(chosen) ? chosen : preferred && metrics.includes(preferred) ? preferred : metrics[0]
  const [volScope, setVolScope] = useState<'volume' | 'bestSet'>('volume')
  const [range, setRangeState] = useState<RangeId>(readRange)
  const setRange = (r: RangeId) => {
    setRangeState(r)
    try {
      localStorage.setItem(RANGE_KEY, r)
    } catch {
      /* ignore */
    }
  }

  const effective: MetricId = metric === 'volume' ? volScope : metric
  const kind = METRIC_KIND[effective]
  const full = useMemo(() => (series ? metricSeries(series, effective) : []), [series, effective])
  const visible = useMemo(() => inRange(full, range), [full, range])
  const points: LinePoint<MetricPoint>[] = useMemo(
    () => visible.map((p) => ({ x: p.at, y: fmt.toUnit(kind, p.value), pr: p.pr, hollow: p.lowConfidence, data: p })),
    [visible, kind, fmt.units],
  )

  const exName = text(ex?.name)
  const label = (m: MetricId) => (m === 'max' && traits.bodyweight ? s.addedLoad : s.metrics[m])
  const longLabel = effective === 'max' && traits.bodyweight ? s.addedLoadLong : s.metricLong[effective]
  const unit = fmt.unitFor(kind)
  const estimate = effective === 'e1rm'

  if (!series) {
    return (
      <div className="px-4">
        <SkeletonGroup>
          <Skeleton className="h-11 w-full rounded-lg" />
          <Skeleton className="mt-6 h-4 w-28" />
          <Skeleton className="mt-3 h-12 w-44" />
          <Skeleton className="mt-3 h-4 w-40" />
          <Skeleton className="mt-4 h-[204px] w-full" />
        </SkeletonGroup>
      </div>
    )
  }

  if (!series.length) return <ExerciseEmpty exerciseId={exerciseId} title={s.exEmptyTitle} description={s.noHistoryHint} />

  const valueText = (v: number) => fmt.value(kind, v, { estimate })
  /** Difference of the values as displayed, so a delta always matches its two readouts. */
  const diff = (a: number, b: number) => fmt.round(kind, a, { estimate }) - fmt.round(kind, b, { estimate })
  const last = visible[visible.length - 1] ?? full[full.length - 1]
  const first = visible[0]
  const lastFull = full[full.length - 1]
  // e1RM can't be estimated from sets over 12 reps: say how many sessions the chart leaves out
  // (a footnote: the chart's own honesty notes stay).
  const inRangeSessions = effective === 'e1rm' ? inRange(series, range).length : 0
  const coverageNote =
    effective === 'e1rm' && visible.length > 0 && visible.length < inRangeSessions ? s.e1rmCoverage(visible.length, inRangeSessions) : undefined

  // A zoomed axis never shows less than one plate step or 6 % of the value for loads (≈ 5 kg
  // on an 80 kg bench), or 10 % for volume: a +0.8 kg change must not fill the plot. Reps
  // and seconds are whole steps already.
  const maxY = points.length ? Math.max(...points.map((p) => Math.abs(p.y))) : 0
  const minSpan =
    kind === 'load' ? Math.max(fmt.toUnit('load', ex?.incrementKg ?? 2.5), maxY * 0.06) : kind === 'volume' ? maxY * 0.1 : undefined

  const readout = (active: ActivePoint<MetricPoint> | null) => {
    const p = active?.point.data ?? last
    if (!p) return <ReadoutFrame label={longLabel} value={null} line3={null} />
    const v = fmt.toUnit(kind, p.value)
    // The set that produced this e1RM (not the session's heaviest or highest-scoring set).
    const src = estimate ? sources.get(p.sessionId) : undefined
    let line3: React.ReactNode
    if (active) {
      const prev = active.prev?.data
      const d = prev ? diff(v, fmt.toUnit(kind, prev.value)) : 0
      line3 = prev ? (
        <Delta value={d} text={valueText(Math.abs(d))} unit={fmt.unitFor(kind, d)} suffix={s.vsPrev} />
      ) : (
        <span>{s.firstSession}</span>
      )
    } else if (first && visible.length >= 2) {
      const d = diff(v, fmt.toUnit(kind, first.value))
      line3 = (
        <Delta
          value={d}
          text={valueText(Math.abs(d))}
          unit={fmt.unitFor(kind, d)}
          suffix={
            // "in 3 months" only when the data really spans the range; otherwise "since <first date>".
            range !== 'all' && first.at - (rangeStart(range) ?? 0) < 14 * 864e5
              ? s.deltaIn[range]
              : s.since(fmtDate(first.at, locale, { day: 'numeric', month: 'short', ...(new Date(first.at).getFullYear() !== new Date().getFullYear() ? { year: 'numeric' } : {}) }))
          }
        />
      )
    } else line3 = null
    return (
      <ReadoutFrame
        label={active ? fmtDate(p.at, locale, { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' }) : longLabel}
        value={
          <>
            {active?.point.pr ? (
              <PRMark>
                <BigValue estimate={estimate} text={valueText(v)} unit={fmt.unitFor(kind, fmt.round(kind, v, { estimate }))} />
              </PRMark>
            ) : (
              <BigValue estimate={estimate} text={valueText(v)} unit={fmt.unitFor(kind, fmt.round(kind, v, { estimate }))} />
            )}
            {estimate && src && (
              // Secondary: at large text sizes (narrow container) it steps aside for the value.
              <span className="ms-3 hidden items-baseline gap-1.5 text-body text-ink-2 @min-[19rem]:inline-flex">
                <span>{s.from}</span>
                <SetValue kg={src.weightKg} reps={src.reps} bodyweight={traits.bodyweight} className="text-ink" />
              </span>
            )}
            {effective === 'volume' && (
              <span className="ms-3 hidden whitespace-nowrap text-body text-ink-2 @min-[19rem]:inline">{s.sets(p.point.sets)}</span>
            )}
          </>
        }
        line3={line3}
      />
    )
  }

  const notes = [
    estimate ? s.formula : null,
    traits.perHand && kind !== 'count' ? s.perHandNote : null,
    traits.bodyweight && hasBw && (effective === 'e1rm' || kind === 'volume') ? s.bwNote : null,
    traits.bodyweight && !hasBw ? s.noBwForE1rm : null,
  ].filter(Boolean)

  return (
    <div className="@container flex flex-col px-4">
      {metrics.length > 1 && (
        // Adaptive: equal segments when the labels fit, wrapping whole-label chips at large text.
        <AdaptiveSegmentedControl
          label={s.metricLabel}
          value={metric}
          onValueChange={(m) => setChoice({ id: exerciseId, metric: m })}
          options={metrics.map((m) => ({ value: m, label: label(m) }))}
        />
      )}
      {metric === 'volume' && (
        <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1">
          <span className="shrink-0 text-caption text-ink-2">{s.volumeScope}</span>
          <SegmentedControl
            label={s.volumeScope}
            block={false}
            value={volScope}
            onValueChange={setVolScope}
            options={[
              { value: 'volume', label: s.perSession },
              { value: 'bestSet', label: s.perBestSet },
            ]}
          />
        </div>
      )}

      {/* The range sits with the metric, above the chart (V3-WORKOUT-UX §3.16): both choices in one place. */}
      <SegmentedControl
        className={metrics.length > 1 || metric === 'volume' ? 'mt-2' : undefined}
        label={s.rangeLabel}
        value={range}
        onValueChange={setRange}
        options={RANGES.map((r) => ({ value: r, label: s.ranges[r] }))}
      />

      <LineChart
        className="mt-5"
        points={points}
        label={s.chartLabel(longLabel, exName)}
        unit={unit}
        integer={kind === 'count' || kind === 'time'}
        footnote={coverageNote}
        minSpan={minSpan}
        weekStartsOn={weekStartFor(locale, settings.weekStartsOn)}
        formatTick={(v) => (kind === 'volume' ? fmtNumber(v, locale, 0) : kind === 'time' ? String(Math.round(v)) : formatNumber(v, 2))}
        formatValue={(v) => `${estimate ? '≈ ' : ''}${valueText(v)} ${unit}`}
        readout={readout}
        emptyText={
          <span className="flex flex-col items-center gap-1">
            <span>{s.noRange}</span>
            {lastFull && <span className="text-caption text-ink-3">{s.lastLogged(fmtDate(lastFull.at, locale, { day: 'numeric', month: 'short', year: 'numeric' }))}</span>}
            <Button variant="ghost" className="mt-1" onClick={() => setRange('all')}>
              {s.showAllTime}
            </Button>
          </span>
        }
      />


      {notes.length > 0 && (
        <div className="mt-4 flex flex-col gap-1.5 text-caption text-ink-3">
          {notes.map((n) => (
            <p key={n}>{n}</p>
          ))}
        </div>
      )}
    </div>
  )
}

/** "≈ 118 ק״ג": the ≈ precedes the number in reading order (Num sets the unit's side). */
function BigValue({ estimate, text, unit }: { estimate: boolean; text: string; unit: string }) {
  const rtl = useLocale() === 'he'
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className="inline-flex items-baseline whitespace-nowrap">
      {estimate && <span className="me-1 text-title font-semibold text-ink-2">≈</span>}
      {/* Large text in a narrow panel: the 32-px numeral, so the unit is never clipped. */}
      <Num value={text} unit={unit} size="num-lg" condensed className="font-bold text-ink @max-[20rem]:text-num" />
    </bdi>
  )
}

/** Fixed-height readout so scrubbing never shifts the chart. */
function ReadoutFrame({ label, value, line3 }: { label: React.ReactNode; value: React.ReactNode; line3: React.ReactNode }) {
  return (
    <div className="flex flex-col">
      <p className="h-5 truncate text-caption text-ink-2">{label}</p>
      <div className={cn('mt-1 flex h-16 min-w-0 items-end overflow-hidden pb-1')}>
        <div className="flex min-w-0 items-baseline">{value}</div>
      </div>
      <div className="mt-1 h-5 truncate text-caption text-ink-2">{line3}</div>
    </div>
  )
}

export interface ProgressHeadline {
  /** The value is an estimate (e1RM): shown with "≈". */
  estimate: boolean
  /** The latest value as the chart shows it, without its unit. */
  text: string
  unit: string
  /** Change since the start of the remembered range, in shown units (null: under two sessions in it). */
  delta: number | null
}

/**
 * The chart's headline for the exercise page's closed Progress row: the latest value of the metric
 * the chart opens on and its change over the remembered range ("≈ 103 ק״ג · +12"). undefined while
 * loading, null without history.
 */
export function useProgressHeadline(exerciseId: string): ProgressHeadline | null | undefined {
  const fmt = useProgressFormat()
  const ex = useExercise(exerciseId)
  const sets = useExerciseSets(exerciseId)
  const bodyweights = useBodyweights()
  return useMemo(() => {
    if (!sets || !bodyweights) return undefined
    const traits = traitsOf(ex)
    const timed = ex?.logType === 'duration'
    const series = withDurations(exerciseSeries(sets, traits, makeBodyweightAt(bodyweights)), sets)
    if (!series.length) return null
    const metrics = availableMetrics(traits, bodyweights.length > 0, timed)
    const preferred = defaultMetricFor(series, sets, traits, timed)
    const metric = metrics.includes(preferred) ? preferred : metrics[0]
    const kind = METRIC_KIND[metric]
    const estimate = metric === 'e1rm'
    const full = metricSeries(series, metric)
    const visible = inRange(full, readRange())
    const last = visible[visible.length - 1] ?? full[full.length - 1]
    if (!last) return null
    const shown = (p: MetricPoint) => fmt.round(kind, fmt.toUnit(kind, p.value), { estimate })
    const delta = visible.length >= 2 ? shown(last) - shown(visible[0]) : null
    const v = fmt.toUnit(kind, last.value)
    return { estimate, text: fmt.value(kind, v, { estimate }), unit: fmt.unitFor(kind, shown(last)), delta }
    // fmt is rebuilt every render; its output depends on the units only
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sets, bodyweights, ex, fmt.units])
}
