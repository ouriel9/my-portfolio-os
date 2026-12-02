/**
 * CONTRACT (owned by the progress/history module): the exercise page's History tab.
 * <ExerciseHistory exerciseId="barbell-bench-press" /> — full-width panel, no page header.
 *
 * Sessions newest first, each as a compact set list ("60 × 8 · 60 × 8 · 62.5 × 6", or
 * "45 שנ׳ · 50 שנ׳" for timed exercises) with the date and workout tag. PR sets are underlined in red with the word "PR" once per row.
 * Long histories page in 20 sessions at a time. Tapping a session opens it.
 */
import { Fragment, useMemo, useState } from 'react'
import { Link } from 'wouter'
import { useLiveQuery } from 'dexie-react-hooks'
import { routes } from '@/app/routes'
import { useExerciseSets } from '@/app/hooks'
import { db } from '@/core/db'
import { traitsOf } from '@/core/stats'
import type { Session, WorkoutSet } from '@/core/types'
import { useExercise } from '@/data/library'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { PRMark } from '@/ui/PRMark'
import { SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { useUnitLabel } from '@/ui/units'
import { dayIndexOf, usePrograms } from '../data'
import { useProgressFormat } from '../format'
import { exercisePRs } from '../lib/prFeed'
import { progressStrings } from '../strings'

const PAGE = 20

export function ExerciseHistory({ exerciseId }: { exerciseId: string }) {
  const s = useStrings(progressStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const unitLabel = useUnitLabel()
  const fmt = useProgressFormat()
  const ex = useExercise(exerciseId)
  const traits = useMemo(() => traitsOf(ex), [ex])
  const sets = useExerciseSets(exerciseId)
  const programs = usePrograms()
  const [shown, setShown] = useState(PAGE)

  const groups = useMemo(() => {
    if (!sets) return undefined
    const by = new Map<string, WorkoutSet[]>()
    for (const x of sets) {
      const arr = by.get(x.sessionId)
      if (arr) arr.push(x)
      else by.set(x.sessionId, [x])
    }
    const out = [...by.entries()].map(([sessionId, arr]) => ({
      sessionId,
      at: Math.min(...arr.map((x) => x.completedAt)),
      sets: arr.sort((a, b) => a.index - b.index),
    }))
    return out.sort((a, b) => b.at - a.at)
  }, [sets])

  const prKinds = useMemo(() => (sets ? exercisePRs(exerciseId, sets, traits).kindsBySet : new Map()), [sets, exerciseId, traits])

  const page = groups?.slice(0, shown)
  const ids = page?.map((g) => g.sessionId).join(',') ?? ''
  const sessions = useLiveQuery(
    async () => {
      const list = ids ? await db.sessions.bulkGet(ids.split(',')) : []
      return new Map(list.filter((x): x is Session => !!x).map((x) => [x.id, x]))
    },
    [ids],
  )

  if (!groups || !programs || !sessions) {
    return (
      <SkeletonGroup>
        <SkeletonRow />
        <SkeletonRow />
        <SkeletonRow />
      </SkeletonGroup>
    )
  }

  if (!groups.length) {
    return (
      <div className="px-4 py-10 text-center">
        <p className="text-title text-ink">{s.noSessions}</p>
      </div>
    )
  }

  const thisYear = new Date().getFullYear()
  const bw = !!traits.bodyweight
  const timed = ex?.logType === 'duration'
  const anyLoad = !bw || sets!.some((x) => (x.weightKg ?? 0) !== 0)
  const setLabel = (x: WorkoutSet) => {
    if (bw && !x.weightKg) return String(x.reps ?? '–')
    const w = x.weightKg ?? 0
    return `${w < 0 ? '−' : bw ? '+' : ''}${fmt.weight(Math.abs(w))} × ${x.reps ?? '–'}`
  }

  return (
    <div className="flex flex-col">
      {!timed && (
        <p className="px-4 pb-2 text-caption text-ink-3">
          {!anyLoad ? c.reps : bw ? `${s.addedLoad} ${unitLabel} × ${c.reps}` : `${unitLabel} × ${c.reps}`}
          {traits.perHand ? ` · ${c.perHand}` : ''}
        </p>
      )}
      <ul role="list" className="border-y border-line">
        {page!.map((g) => {
          const session = sessions.get(g.sessionId)
          const live = session && session.endedAt == null
          const d = new Date(g.at)
          const date = fmtDate(g.at, locale, {
            weekday: 'short',
            day: 'numeric',
            month: 'short',
            ...(d.getFullYear() !== thisYear ? { year: 'numeric' } : {}),
          })
          const hasPR = g.sets.some((x) => prKinds.has(x.id))
          return (
            <li key={g.sessionId} className="relative not-last:border-b not-last:border-line">
              <Link
                href={live ? routes.workout : routes.session(g.sessionId)}
                className="flex items-start gap-3 px-4 py-3 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
              >
                <span className="flex min-w-0 flex-1 flex-col gap-1.5">
                  <span className="flex items-center gap-2 text-caption text-ink-2">
                    {session && <DayTag index={dayIndexOf(session, programs)} label={session.title} size="sm" />}
                    <span className="truncate">{date}</span>
                    {hasPR && <PRMark className="ms-1" />}
                  </span>
                  <span className="flex flex-wrap items-baseline gap-x-2 gap-y-1 text-body">
                    {g.sets.map((x, i) => {
                      const isPR = prKinds.has(x.id)
                      const warm = x.kind === 'warmup'
                      // Timed sets carry their unit: a bare "45" would read as reps.
                      const v = timed ? <Duration seconds={x.durationSec ?? null} format="seconds" /> : <Num value={setLabel(x)} />
                      return (
                        <Fragment key={x.id}>
                          {i > 0 && (
                            <span aria-hidden className="text-ink-3">
                              ·
                            </span>
                          )}
                          <span className={warm ? 'text-ink-3' : 'text-ink'}>
                            {warm && <span className="me-1 text-caption font-semibold">{s.warmupShort}</span>}
                            {isPR ? (
                              <PRMark hideLabel>{v}</PRMark>
                            ) : (
                              v
                            )}
                          </span>
                        </Fragment>
                      )
                    })}
                  </span>
                </span>
                <ForwardIcon aria-hidden size={20} className="mt-0.5 shrink-0 text-ink-3" />
              </Link>
            </li>
          )
        })}
      </ul>
      {groups.length > shown && (
        <div className="px-4 pt-4">
          <Button variant="secondary" block onClick={() => setShown((n) => n + PAGE)}>
            {s.loadMore}
          </Button>
        </div>
      )}
    </div>
  )
}
