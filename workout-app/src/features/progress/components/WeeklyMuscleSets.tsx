/**
 * Weekly hard sets per muscle (core/stats.setsPerMuscle) as a horizontal bar list against
 * the 10–20 "productive" band. Rows are grouped under text band headings (never colour
 * alone); bars grow from the inline start; one accent (ink). Week navigation back/forward.
 * A workout belongs to the week it started in, whole: its sets, its count and its kcal
 * (lib/weeks.weekWorkouts), so a workout past midnight at the week's end is counted once.
 */
import { useMemo, useState } from 'react'
import { startOfWeek } from '@/core/dates'
import { setsPerMuscle } from '@/core/stats'
import { useSettings } from '@/app/settings'
import { useExerciseLookup } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { formatNumber } from '@/core/units'
import { cn } from '@/ui/cn'
import { IconButton } from '@/ui/IconButton'
import { BackIcon, ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Section } from '@/ui/Section'
import { Skeleton, SkeletonGroup } from '@/ui/Skeleton'
import type { BodyweightEntry } from '@/core/types'
import { sessionEnergy, useGroupOf, useWeekSessions } from '../data'
import { makeBodyweightAt } from '../lib/bodyweight'
import { BidiText } from '@/features/exercises/components/BidiText'
import { Kcal } from './Kcal'
import { MetaLine } from './MetaLine'
import { groupByBand, muscleRows, shiftWeek, weekStartFor, weekWorkouts, type BandGroup } from '../lib/weeks'
import { progressStrings } from '../strings'

export function WeeklyMuscleSets({ bodyweights }: { bodyweights: BodyweightEntry[] }) {
  const s = useStrings(progressStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const settings = useSettings()
  const lookup = useExerciseLookup()
  const ws = weekStartFor(locale, settings.weekStartsOn)
  const [offset, setOffset] = useState(0)
  const start = shiftWeek(startOfWeek(Date.now(), ws), offset)
  const end = shiftWeek(start, 1)

  const week = useWeekSessions(start, end)
  const weekSets = week?.sets
  const groupOf = useGroupOf()
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights), [bodyweights])
  const { rows, sessions, hardSets, kcal } = useMemo(() => {
    const w = weekWorkouts(week?.sessions ?? [], week?.sets ?? [], start, end)
    // Active kcal of this week's finished workouts (an open workout counts once it ends).
    let kcal = 0
    for (const { session, sets } of w.workouts) {
      if (session.endedAt != null) kcal += sessionEnergy(session, sets, groupOf, bwAt)?.kcal ?? 0
    }
    return {
      rows: muscleRows(setsPerMuscle(w.sets, lookup)),
      sessions: w.workouts.length,
      hardSets: w.hardSets,
      kcal,
    }
  }, [week, start, end, lookup, groupOf, bwAt])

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
    <Section title={s.weeklyTitle}>
      {/* Week navigation under the title (not in the heading's action slot), so a large
          text size never squeezes the title into a column. */}
      <div className="-mt-2 mb-2 flex flex-wrap items-center gap-x-3">
        <MetaLine className="min-w-[min(100%,14rem)] flex-1 text-caption text-ink-2">
          {weekName && <span>{weekName}</span>}
          {/* "6–12 בדצמ׳": the day range stays low–high (LTR), like every range in the app. */}
          <bdi className="whitespace-nowrap">
            <BidiText text={range} />
          </bdi>
        </MetaLine>
        <div className="-me-3 ms-auto flex shrink-0">
          <IconButton label={s.prevWeek} icon={<BackIcon />} onClick={() => setOffset((o) => o - 1)} />
          <IconButton label={s.nextWeek} icon={<ForwardIcon />} disabled={offset >= 0} onClick={() => setOffset((o) => Math.min(0, o + 1))} />
        </div>
      </div>
      {!weekSets ? (
        <SkeletonGroup className="flex flex-col gap-3 py-2">
          {Array.from({ length: 6 }, (_, i) => (
            <Skeleton key={i} className="h-3 w-full" />
          ))}
        </SkeletonGroup>
      ) : !rows.length ? (
        <p className="py-6 text-body text-ink-2">{s.noSetsWeek}</p>
      ) : (
        // Container queries in rem: the label column is 7.5rem, so the row layout depends on
        // the text size. Wide enough → name · bar · value on one line; otherwise (large text,
        // narrow screens) name and value share a line and the bar runs full width below.
        <div className="@container flex flex-col">
          <MetaLine className="mb-3 text-body text-ink-2">
            <span>{s.weekSessions(sessions)}</span>
            <span>{s.weekHardSets(hardSets)}</span>
            {kcal > 0 && (
              <span className="inline-flex items-baseline gap-1">
                <Kcal value={kcal} />
                <span className="text-caption">{s.weekKcal}</span>
              </span>
            )}
          </MetaLine>
          {/* Ruler: the productive band's edges on the bar scale. */}
          <div aria-hidden className={cn(ROW_GRID, 'mb-1')}>
            <span className="relative col-span-2 h-4 @min-[18rem]:col-span-1 @min-[18rem]:col-start-2">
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
          </div>
          {groups.map((g) => (
            <div key={g.group} role="group" aria-label={groupTitle[g.group]} className="flex flex-col">
              <p className="pb-1 pt-3 text-caption text-ink-2">{groupTitle[g.group]}</p>
              <ul role="list" className="flex flex-col">
                {g.rows.map((r) => {
                  const muscle = c.muscles[r.muscle]
                  const value = formatNumber(r.sets, 1)
                  return (
                    <li key={r.muscle} className={cn(ROW_GRID, 'min-h-8 items-center pb-2 @min-[18rem]:pb-0')}>
                      <span className="col-start-1 row-start-1 min-w-0 break-words text-body text-ink @min-[18rem]:truncate">{muscle}</span>
                      <span
                        className="relative col-span-2 col-start-1 row-start-2 h-4 self-stretch @min-[18rem]:col-span-1 @min-[18rem]:col-start-2 @min-[18rem]:row-start-1 @min-[18rem]:h-8"
                        aria-hidden
                      >
                        {/* productive band: rows stack it into one column */}
                        <span className="absolute inset-y-0 border-x border-line bg-tonal" style={{ insetInlineStart: pct(10), width: pct(10) }} />
                        <span className="absolute inset-y-0 start-0 border-s border-control" />
                        <span className="absolute start-0 top-1/2 h-2 -translate-y-1/2 rounded-e-full bg-ink" style={{ width: pct(r.sets) }} />
                      </span>
                      <span className="col-start-2 row-start-1 text-end text-label text-ink @min-[18rem]:col-start-3">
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

/** Stacked: [name | value] over a full-width bar. Wide: [name | bar | value]. */
const ROW_GRID = 'grid grid-cols-[minmax(0,1fr)_auto] gap-x-3 @min-[18rem]:grid-cols-[minmax(0,7.5rem)_1fr_2.75rem]'
