/**
 * CONTRACT (owned by the progress/history module): the exercise page's Records tab.
 * <ExerciseRecords exerciseId="barbell-bench-press" /> — full-width panel, no page header.
 *
 * PR book (core/stats.buildPRBook): best e1RM, heaviest, best session volume, least
 * assistance (bodyweight exercises), most reps, and the rep-max table 1–12 with dates.
 * Missing rep counts show an estimate from the best e1RM (≈, muted, not tappable).
 * Tapping a record opens the workout it was set in.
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
import { ForwardIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { Weight } from '@/ui/Weight'
import { useProgressFormat } from '../format'
import { makeBodyweightAt } from '../lib/bodyweight'
import { progressStrings } from '../strings'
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
    return { book, byId, mostReps, count: working.length }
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

  if (!data.count) {
    return (
      <div className="px-4 py-10 text-center">
        <p className="text-title text-ink">{s.noRecords}</p>
      </div>
    )
  }

  const { book, byId, mostReps } = data
  const date = (t: number) => fmtDate(t, locale, { day: 'numeric', month: 'short', year: 'numeric' })
  const setOf = (pr: PR | null) => (pr?.setId ? byId.get(pr.setId) : undefined)

  const rows: Array<{ key: string; label: string; pr: PR | null; value: ReactNode }> = []
  if (!bw && book.e1rm) {
    const src = setOf(book.e1rm)
    rows.push({
      key: 'e1rm',
      label: s.bestE1rm,
      pr: book.e1rm,
      value: (
        <span className="flex flex-col items-end">
          <bdi dir={locale === 'he' ? 'rtl' : 'ltr'} className="whitespace-nowrap">
            <span className="me-0.5 text-ink-2">≈</span>
            <Num value={fmt.value('load', fmt.toUnit('load', book.e1rm.value), { estimate: true })} unit={fmt.unitLabel} className="text-ink" />
          </bdi>
          {src && (
            <span className="text-caption text-ink-2">
              {s.from} <SetValue kg={src.weightKg} reps={src.reps} showUnit={false} />
            </span>
          )}
        </span>
      ),
    })
  }
  if (book.weight && (!bw || book.weight.value > 0)) {
    const src = setOf(book.weight)
    rows.push({
      key: 'weight',
      label: bw ? s.addedLoadLong : s.heaviest,
      pr: book.weight,
      value: <SetValue kg={book.weight.value} reps={src?.reps} bodyweight={bw} className="text-ink" />,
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
  if (book.volume) {
    rows.push({
      key: 'volume',
      label: s.bestVolume,
      pr: book.volume,
      value: <Num value={fmt.value('volume', fmt.toUnit('volume', book.volume.value))} unit={fmt.unitLabel} className="text-ink" />,
    })
  }

  // Rep-max table: best load lifted for AT LEAST r reps (a 70 × 11 also proves a 10RM of 70),
  // so the column never rises with more reps. Estimates from the best e1RM fill the gaps.
  const e1rm = book.e1rm?.value ?? null
  const best: Array<{ pr: PR; reps: number } | null> = []
  for (let r = 12; r >= 1; r--) {
    const own = book.repMax.get(r)
    const next = best[r + 1] ?? null
    best[r] = own && (!next || own.value > next.pr.value + 1e-6) ? { pr: own, reps: r } : next
  }
  const repRows = Array.from({ length: 12 }, (_, i) => i + 1).map((r) => {
    const actual = best[r]
    const est = e1rm != null ? weightForReps(e1rm, r) : null
    return { r, actual, est }
  })
  const showTable = repRows.some((x) => x.actual)
  const hasEst = e1rm != null
  const grid = hasEst
    ? 'grid grid-cols-[2.5rem_minmax(0,1fr)_4.5rem_4.75rem_1rem] items-center gap-2 px-4'
    : 'grid grid-cols-[2.5rem_minmax(0,1fr)_4.75rem_1rem] items-center gap-2 px-4'

  return (
    <div className="flex flex-col">
      <ListGroup title={s.recordsTitle}>
        {rows.map((row) => (
          <ListRow
            key={row.key}
            label={row.label}
            description={row.pr ? date(row.pr.at) : undefined}
            trailing={<span className="text-body">{row.value}</span>}
            href={row.pr ? routes.session(row.pr.sessionId) : undefined}
          />
        ))}
      </ListGroup>

      {showTable && (
        <section className="mt-8" aria-labelledby="repmax-title">
          <h2 id="repmax-title" className="px-4 pb-1 text-label text-ink-2">
            {s.repMaxTitle}
          </h2>
          {(traits.perHand || bw) && (
            <p className="px-4 pb-2 text-caption text-ink-3">{traits.perHand ? s.perHandNote : s.addedLoadLong}</p>
          )}
          <div role="table" aria-labelledby="repmax-title" className="border-y border-line">
            <div role="row" className={`${grid} h-9 text-caption text-ink-3`}>
              <span role="columnheader">{s.repsCol}</span>
              <span role="columnheader">{s.bestCol}</span>
              <span role="columnheader" className={hasEst ? 'text-end' : 'sr-only'}>
                {s.estimateCol}
              </span>
              <span role="columnheader" className="text-end">
                {s.dateCol}
              </span>
              <span aria-hidden />
            </div>
            {repRows.map(({ r, actual, est }) => {
              const cells = (
                <>
                  <span role="cell" className="num-condensed text-title font-bold text-ink">
                    {r}
                  </span>
                  <span role="cell" className="flex min-w-0 flex-col py-1.5">
                    {actual ? (
                      <>
                        <Weight kg={actual.pr.value} className="text-body text-ink" />
                        {actual.reps !== r && <span className="truncate text-caption text-ink-3">{s.repMaxFrom(actual.reps)}</span>}
                      </>
                    ) : (
                      <span className="text-body text-ink-3">–</span>
                    )}
                  </span>
                  <span role="cell" className={hasEst ? 'text-end text-body text-ink-2' : 'sr-only'}>
                    {est != null && (
                      <bdi dir="ltr" className="num whitespace-nowrap">
                        ≈ {fmt.value('load', fmt.toUnit('load', est), { estimate: true })}
                      </bdi>
                    )}
                  </span>
                  <span role="cell" className="text-end text-caption text-ink-2">
                    {actual ? fmtDate(actual.pr.at, locale, { day: 'numeric', month: 'short', year: '2-digit' }) : ''}
                  </span>
                  {actual ? <ForwardIcon aria-hidden size={16} className="text-ink-3" /> : <span aria-hidden />}
                </>
              )
              const cls = `${grid} relative min-h-12 border-t border-line`
              return actual ? (
                <Link
                  key={r}
                  role="row"
                  href={routes.session(actual.pr.sessionId)}
                  className={`${cls} outline-offset-[-2px] transition-colors duration-fast active:bg-press`}
                >
                  {cells}
                </Link>
              ) : (
                <div key={r} role="row" className={cls}>
                  {cells}
                </div>
              )
            })}
          </div>
          {repRows.some((x) => x.est != null) && <p className="px-4 pt-2 text-caption text-ink-3">{s.repMaxNote}</p>}
        </section>
      )}
    </div>
  )
}
