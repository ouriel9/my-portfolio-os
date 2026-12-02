/**
 * Weekly hard sets per muscle (core/stats.setsPerMuscle) as a horizontal bar list against
 * the 10–20 "productive" band. Rows are grouped under text band headings (never colour
 * alone); bars grow from the inline start; one accent (ink). Week navigation back/forward.
 */
import { useMemo, useState } from 'react'
import { startOfWeek } from '@/core/dates'
import { isHardSet, setsPerMuscle } from '@/core/stats'
import { useSettings } from '@/app/settings'
import { useExerciseLookup } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { formatNumber } from '@/core/units'
import { IconButton } from '@/ui/IconButton'
import { BackIcon, ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Section } from '@/ui/Section'
import { Skeleton, SkeletonGroup } from '@/ui/Skeleton'
import type { BodyweightEntry, Session, WorkoutSet } from '@/core/types'
import { sessionEnergy, useGroupOf, useSetsBetween } from '../data'
import { makeBodyweightAt } from '../lib/bodyweight'
import { Kcal } from './Kcal'
import { MetaLine } from './MetaLine'
import { groupByBand, muscleRows, shiftWeek, weekStartFor, type BandGroup } from '../lib/weeks'
import { progressStrings } from '../strings'

export function WeeklyMuscleSets({ sessions: finished, bodyweights }: { sessions: Session[]; bodyweights: BodyweightEntry[] }) {
  const s = useStrings(progressStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const settings = useSettings()
  const lookup = useExerciseLookup()
  const ws = weekStartFor(locale, settings.weekStartsOn)
  const [offset, setOffset] = useState(0)
  const start = shiftWeek(startOfWeek(Date.now(), ws), offset)
  const end = shiftWeek(start, 1)

  const weekSets = useSetsBetween(start, end)
  const groupOf = useGroupOf()
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights), [bodyweights])
  const { rows, sessions, hardSets, kcal } = useMemo(() => {
    const sets = weekSets ?? []
    const bySession = new Map<string, WorkoutSet[]>()
    for (const x of sets) bySession.set(x.sessionId, [...(bySession.get(x.sessionId) ?? []), x])
    // Active kcal of this week's finished workouts (an open workout counts once it ends).
    let kcal = 0
    for (const sess of finished) {
      const own = bySession.get(sess.id)
      if (own) kcal += sessionEnergy(sess, own, groupOf, bwAt)?.kcal ?? 0
    }
    return {
      rows: muscleRows(setsPerMuscle(sets, lookup)),
      sessions: bySession.size,
      hardSets: sets.filter(isHardSet).length,
      kcal,
    }
  }, [weekSets, lookup, finished, groupOf, bwAt])

  const groups = groupByBand(rows)
  const max = Math.max(25, Math.ceil(Math.max(0, ...rows.map((r) => r.sets)) / 5) * 5)
  const pct = (v: number) => `${(Math.min(v, max) / max) * 100}%`
  const range = new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-GB', { day: 'numeric', month: 'short' }).formatRange(
    new Date(start),
    new Date(shiftWeek(start, 1) - 864e5 / 2),
  )
  const weekName = offset === 0 ? s.thisWeek : offset === -1 ? s.lastWeek : null
  const groupTitle: Record<BandGroup, string> = { above: s.bandAbove, in: s.bandIn, below: s.bandBelow }

  return (
    <Section
      title={s.weeklyTitle}
      description={
        <>
          {weekName ? `${weekName} · ` : ''}
          <bdi>{range}</bdi>
        </>
      }
      action={
        <div className="flex">
          <IconButton label={s.prevWeek} icon={<BackIcon />} onClick={() => setOffset((o) => o - 1)} />
          <IconButton label={s.nextWeek} icon={<ForwardIcon />} disabled={offset >= 0} onClick={() => setOffset((o) => Math.min(0, o + 1))} />
        </div>
      }
    >
      {!weekSets ? (
        <SkeletonGroup className="flex flex-col gap-3 py-2">
          {Array.from({ length: 6 }, (_, i) => (
            <Skeleton key={i} className="h-3 w-full" />
          ))}
        </SkeletonGroup>
      ) : !rows.length ? (
        <p className="py-6 text-body text-ink-2">{s.noSetsWeek}</p>
      ) : (
        <div className="flex flex-col">
          <MetaLine className="-mt-1 mb-3 text-body text-ink-2">
            <span>{s.weekSummary(sessions, hardSets)}</span>
            {kcal > 0 && (
              <span className="inline-flex items-baseline gap-1">
                <Kcal value={kcal} />
                <span className="text-caption">{s.weekKcal}</span>
              </span>
            )}
          </MetaLine>
          {/* Ruler: the productive band's edges on the bar scale. */}
          <div aria-hidden className="grid grid-cols-[minmax(0,7.5rem)_1fr_2.75rem] gap-3">
            <span />
            <span className="relative h-4">
              {[10, 20].map((v) => (
                <span
                  key={v}
                  className="num absolute top-0 text-caption leading-none text-ink-3 ltr:-translate-x-1/2 rtl:translate-x-1/2"
                  style={{ insetInlineStart: pct(v) }}
                >
                  {v}
                </span>
              ))}
            </span>
            <span />
          </div>
          {groups.map((g) => (
            <div key={g.group} role="group" aria-label={groupTitle[g.group]} className="flex flex-col">
              <p className="pb-1 pt-3 text-caption text-ink-2">{groupTitle[g.group]}</p>
              <ul role="list" className="flex flex-col">
                {g.rows.map((r) => {
                  const muscle = c.muscles[r.muscle]
                  const value = formatNumber(r.sets, 1)
                  return (
                    <li key={r.muscle} className="grid min-h-8 grid-cols-[minmax(0,7.5rem)_1fr_2.75rem] items-center gap-x-3">
                      <span className="truncate text-body text-ink">{muscle}</span>
                      <span className="relative h-8 self-stretch" aria-hidden>
                        {/* productive band: rows stack it into one column */}
                        <span className="absolute inset-y-0 border-x border-line bg-tonal" style={{ insetInlineStart: pct(10), width: pct(10) }} />
                        <span className="absolute inset-y-0 start-0 border-s border-control" />
                        <span className="absolute start-0 top-1/2 h-2 -translate-y-1/2 rounded-e-full bg-ink" style={{ width: pct(r.sets) }} />
                      </span>
                      <span className="text-end text-label text-ink">
                        <span className="sr-only">{s.setsOf(muscle, value)}</span>
                        <span aria-hidden>
                          <Num value={value} />
                        </span>
                      </span>
                    </li>
                  )
                })}
              </ul>
            </div>
          ))}
          <p className="mt-4 text-caption text-ink-3">{s.bandNote}</p>
        </div>
      )}
    </Section>
  )
}
