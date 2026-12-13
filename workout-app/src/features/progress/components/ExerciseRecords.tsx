/**
 * CONTRACT (owned by the progress/history module): the exercise page's Records section.
 * <ExerciseRecords exerciseId="barbell-bench-press" /> — full-width panel, no page header.
 *
 * PR book (core/stats.buildPRBook): best e1RM, heaviest, best session volume, least
 * assistance (bodyweight exercises), most reps, longest hold (timed exercises), and the
 * rep-max table 1–12: consecutive rep counts that share one record collapse into one row
 * ("1–11 · 70 ק״ג · בסט של 11"). Estimates from the best e1RM follow in their own list,
 * only where they are above what was actually lifted (≈, muted, not tappable).
 * Tapping a record opens the workout it was set in. At large text sizes values move
 * under their labels instead of squeezing them.
 */
import { useMemo, type ReactNode } from 'react'
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import { useBodyweights, useExerciseSets } from '@/app/hooks'
import { weightForReps } from '@/core/lifting'
import { buildPRBook, isWorkingSet, traitsOf, type PR } from '@/core/stats'
import type { WorkoutSet } from '@/core/types'
import { useExercise } from '@/data/library'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { Duration } from '@/ui/Duration'
import { ForwardIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { Weight } from '@/ui/Weight'
import { useProgressFormat } from '../format'
import { makeBodyweightAt } from '../lib/bodyweight'
import { progressStrings } from '../strings'
import { ExerciseEmpty } from './ExerciseEmpty'
import { MetaLine } from './MetaLine'
import { SetValue } from './SetValue'

export function ExerciseRecords({ exerciseId }: { exerciseId: string }) {
  const s = useStrings(progressStrings)
  const locale = useLocale()
  const fmt = useProgressFormat()
  const ex = useExercise(exerciseId)
  const sets = useExerciseSets(exerciseId)
  const bodyweights = useBodyweights()
  const traits = useMemo(() => traitsOf(ex), [ex])
  const bw = !!traits.bodyweight
  const timed = ex?.logType === 'duration'

  const data = useMemo(() => {
    if (!sets || !bodyweights) return undefined
    const bwAt = makeBodyweightAt(bodyweights)
    const book = buildPRBook(sets, traits, bwAt)
    const byId = new Map(sets.map((x) => [x.id, x]))
    const working = sets.filter(isWorkingSet)
    const mostReps = working.reduce<WorkoutSet | null>(
      (a, b) => (!a || (b.reps ?? 0) > (a.reps ?? 0) || ((b.reps ?? 0) === (a.reps ?? 0) && b.completedAt > a.completedAt) ? b : a),
      null,
    )
    const longest = working.reduce<WorkoutSet | null>((a, b) => ((b.durationSec ?? 0) > (a?.durationSec ?? 0) ? b : a), null)
    return { book, byId, mostReps, longest, count: working.length }
  }, [sets, bodyweights, traits])

  if (!data) {
    return (
      <SkeletonGroup>
        <SkeletonRow leading={false} />
        <SkeletonRow leading={false} />
        <SkeletonRow leading={false} />
      </SkeletonGroup>
    )
  }

  if (!data.count) return <ExerciseEmpty exerciseId={exerciseId} title={s.exEmptyTitle} description={s.noRecords} />

  const { book, byId, mostReps, longest } = data
  // One date format on the screen (as in History): the year only when it is not this one.
  const thisYear = new Date().getFullYear()
  const date = (t: number) =>
    fmtDate(t, locale, { day: 'numeric', month: 'short', ...(new Date(t).getFullYear() !== thisYear ? { year: 'numeric' } : {}) })
  const setOf = (pr: PR | null) => (pr?.setId ? byId.get(pr.setId) : undefined)

  const rows: Array<{ key: string; label: string; pr: PR | null; value: ReactNode }> = []
  if (timed && longest?.durationSec) {
    rows.push({
      key: 'time',
      label: s.longestHold,
      pr: { kind: 'reps', value: longest.durationSec, at: longest.completedAt, sessionId: longest.sessionId, setId: longest.id },
      value: <Duration seconds={longest.durationSec} format="seconds" className="text-ink" />,
    })
  }
  if (!bw && !timed && book.e1rm) {
    const src = setOf(book.e1rm)
    rows.push({
      key: 'e1rm',
      label: s.bestE1rm,
      pr: book.e1rm,
      value: (
        <span className="inline-flex flex-col items-start @min-[22rem]:items-end">
          <bdi dir={locale === 'he' ? 'rtl' : 'ltr'} className="whitespace-nowrap">
            <span className="me-1 text-ink-2">≈</span>
            <Num value={fmt.value('load', fmt.toUnit('load', book.e1rm.value), { estimate: true })} unit={fmt.unitLabel} className="text-ink" />
          </bdi>
          {src && (
            <span className="text-caption text-ink-2">
              {s.from} <SetValue kg={src.weightKg} reps={src.reps} />
            </span>
          )}
        </span>
      ),
    })
  }
  if (book.weight && (bw || timed ? book.weight.value > 0 : true)) {
    const src = setOf(book.weight)
    rows.push({
      key: 'weight',
      label: bw ? s.addedLoadLong : s.heaviest,
      pr: book.weight,
      value: <SetValue kg={book.weight.value} reps={src?.reps} bodyweight={bw} timed={timed} durationSec={src?.durationSec} className="text-ink" />,
    })
  }
  if (bw && book.assist) {
    const src = setOf(book.assist)
    rows.push({
      key: 'assist',
      label: s.leastAssist,
      pr: book.assist,
      value: <SetValue kg={book.assist.value} reps={src?.reps} bodyweight className="text-ink" />,
    })
  }
  if (mostReps && bw) {
    rows.push({
      key: 'reps',
      label: s.mostReps,
      pr: { kind: 'reps', value: mostReps.reps ?? 0, at: mostReps.completedAt, sessionId: mostReps.sessionId, setId: mostReps.id },
      value: <SetValue kg={mostReps.weightKg} reps={mostReps.reps} bodyweight={bw} className="text-ink" />,
    })
  }
  if (book.volume && book.volume.value > 0) {
    rows.push({
      key: 'volume',
      label: s.bestVolume,
      pr: book.volume,
      value: <Num value={fmt.value('volume', fmt.toUnit('volume', book.volume.value))} unit={fmt.unitLabel} className="text-ink" />,
    })
  }

  // Rep-max table: best load lifted for AT LEAST r reps (a 70 × 11 also proves a 10RM of 70),
  // so the column never rises with more reps. Rep counts that share one record are one row.
  const best: Array<{ pr: PR; reps: number } | null> = []
  for (let r = 12; r >= 1; r--) {
    const own = book.repMax.get(r)
    const next = best[r + 1] ?? null
    best[r] = own && (!next || own.value > next.pr.value + 1e-6) ? { pr: own, reps: r } : next
  }
  const groups: Array<{ from: number; to: number; actual: { pr: PR; reps: number } }> = []
  for (let r = 1; r <= 12; r++) {
    const actual = best[r]
    if (!actual) break // monotone: no record here means none for more reps either
    const last = groups[groups.length - 1]
    if (last && last.actual.pr === actual.pr) last.to = r
    else groups.push({ from: r, to: r, actual })
  }

  // Estimates from the best e1RM, only where they say more than the table does.
  const e1rm = !bw && !timed ? (book.e1rm?.value ?? null) : null
  const estimates =
    e1rm == null
      ? []
      : EST_REPS.map((r) => ({ r, kg: weightForReps(e1rm, r) })).filter(
          ({ r, kg }) => fmt.round('load', fmt.toUnit('load', kg), { estimate: true }) > fmt.round('load', fmt.toUnit('load', best[r]?.pr.value ?? 0)),
        )

  return (
    <div className="@container flex flex-col">
      {/* No heading: the selected "Records" tab already names this list. */}
      <ListGroup>
        {rows.map((row) => (
          <ListRow
            key={row.key}
            label={row.label}
            description={
              <span className="flex flex-col">
                {/* Narrow (large text): the value sits under its label instead of squeezing it. */}
                <span className="text-body text-ink @min-[22rem]:hidden">{row.value}</span>
                {row.pr && <span>{date(row.pr.at)}</span>}
              </span>
            }
            trailing={<span className="hidden text-body @min-[22rem]:inline">{row.value}</span>}
            href={row.pr ? routes.session(row.pr.sessionId) : undefined}
          />
        ))}
      </ListGroup>

      {groups.length > 0 && (
        <section className="mt-8" aria-labelledby="repmax-title">
          <h2 id="repmax-title" className="px-4 pb-1 text-label text-ink-2">
            {s.repMaxTitle}
          </h2>
          {(traits.perHand || bw) && (
            <p className="px-4 pb-2 text-caption text-ink-3">{traits.perHand ? s.perHandNote : s.addedLoadLong}</p>
          )}
          <div role="table" aria-labelledby="repmax-title" className="border-y border-line">
            <div role="row" className={`${REP_GRID} min-h-9 py-2 text-caption text-ink-3`}>
              <span role="columnheader">{s.repsCol}</span>
              <span role="columnheader">{s.bestCol}</span>
              <span aria-hidden />
            </div>
            {groups.map(({ from, to, actual }) => (
              <Link
                key={from}
                role="row"
                href={routes.session(actual.pr.sessionId)}
                className={`${REP_GRID} relative min-h-14 border-t border-line py-2 outline-offset-[-2px] transition-colors duration-fast active:bg-press`}
              >
                <span role="rowheader" className="num-condensed text-title font-bold text-ink">
                  <Num value={from === to ? from : `${from}–${to}`} />
                </span>
                <span role="cell" className="flex min-w-0 flex-col">
                  <Weight kg={actual.pr.value} className="text-body text-ink" />
                  <MetaLine className="text-caption text-ink-2">
                    <span>{s.repMaxFrom(actual.reps)}</span>
                    <span>{date(actual.pr.at)}</span>
                  </MetaLine>
                </span>
                <ForwardIcon aria-hidden size={16} className="text-ink-3" />
              </Link>
            ))}
          </div>
          <p className="px-4 pt-2 text-caption text-ink-3">{s.repMaxNote}</p>
        </section>
      )}

      {estimates.length > 0 && (
        <div className="mt-8">
          <ListGroup title={s.estTitle} footer={s.estNote(fmt.value('load', fmt.toUnit('load', e1rm!), { estimate: true }), fmt.unitLabel)}>
            {estimates.map(({ r, kg }) => (
              <ListRow
                key={r}
                label={s.repCount(r)}
                detail={
                  <bdi dir={locale === 'he' ? 'rtl' : 'ltr'} className="whitespace-nowrap">
                    <span className="me-1">≈</span>
                    <Num value={fmt.value('load', fmt.toUnit('load', kg), { estimate: true })} unit={fmt.unitLabel} />
                  </bdi>
                }
              />
            ))}
          </ListGroup>
        </div>
      )}
    </div>
  )
}

/** Rep counts the estimate list offers (common testing targets). */
const EST_REPS = [1, 2, 3, 5, 8, 10, 12]

/** Reps (fits "10–12", scales with text) · best set (wraps) · chevron. */
const REP_GRID = 'grid grid-cols-[3.5rem_minmax(0,1fr)_auto] items-center gap-x-3 px-4'
