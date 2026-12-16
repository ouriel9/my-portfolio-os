/**
 * Weekly hard sets per muscle (core/stats.setsPerMuscle) as a horizontal bar list against
 * the 10–20 "productive" band. Rows are grouped under text band headings (never colour
 * alone); bars grow from the inline start; one accent (ink). Week navigation back/forward.
 * A workout belongs to the week it started in, whole: its sets, its count and its kcal
 * (lib/weeks.weekWorkouts), so a workout past midnight at the week's end is counted once.
 * v3 (§10.1 row 13): the activities row, kcal = lifting + activities (a linked warm-up's minutes
 * leave its workout's estimate), and the weekly load against the 4-week average (lib/load).
 * This week with no lifting yet (a Sunday) shows the last seven days instead (lib/weeks.muscleWindow).
 */
import { useMemo, useState } from 'react'
import { startOfWeek } from '@/core/dates'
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
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { useEnergyContext } from '@/features/activities/hooks'
import { useHrEfforts } from '@/features/activities/useHrEffort'
import { useActivitiesInRange, useGroupOf, useWeekSessions } from '../data'
import { compareWithAverage, weekLoad } from '../lib/load'
import { WeekActivitiesRow, WeekLoadBar } from './WeekActivities'
import { makeBodyweightAt } from '../lib/bodyweight'
import { BidiText } from '@/features/exercises/components/BidiText'
import { Kcal } from './Kcal'
import { MetaLine } from './MetaLine'
import { weekMuscleRows, workoutKcal } from '../lib/weekVolume'
import { groupByBand, lastSevenDays, muscleWindow, shiftWeek, weekStartFor, weekWorkouts, type BandGroup } from '../lib/weeks'
import { progressStrings } from '../strings'

export function WeeklyMuscleSets({ bodyweights }: { bodyweights: BodyweightEntry[] }) {
  const s = useStrings(progressStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const settings = useSettings()
  const lookup = useExerciseLookup()
  const ws = weekStartFor(locale, settings.weekStartsOn)
  const [offset, setOffset] = useState(0)
  const calStart = shiftWeek(startOfWeek(Date.now(), ws), offset)
  const calEnd = shiftWeek(calStart, 1)
  // This week reads the last seven days too, for the fallback when the week has no lifting yet.
  const rollStart = lastSevenDays(Date.now()).start
  const week = useWeekSessions(offset === 0 ? Math.min(calStart, rollStart) : calStart, calEnd)
  const win = useMemo(
    () => (week ? muscleWindow(week.sessions, week.sets, { start: calStart, end: calEnd }, offset, Date.now()) : { start: calStart, end: calEnd, rolling: false }),
    [week, calStart, calEnd, offset],
  )
  const { start, end, rolling } = win

  const weekSets = week?.sets
  const groupOf = useGroupOf()
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights), [bodyweights])
  // v3: this week's activities, and the 4 weeks before it for the load's average.
  const activities = useActivitiesInRange(start, end)
  const prevStart = shiftWeek(start, -4)
  const prevSessions = useLiveQuery(() => db.sessions.where('startedAt').between(prevStart, start, true, false).toArray(), [prevStart, start])
  const prevActivities = useActivitiesInRange(prevStart, start)
  const activityCtx = useEnergyContext()
  // 3.1.0 (§18.4): an unrated activity's effort from heart rate counts toward the load.
  const hrEfforts = useHrEfforts(useMemo(() => [...(activities ?? []), ...(prevActivities ?? [])], [activities, prevActivities]))
  const hrEffort = useMemo(() => (hrEfforts ? (a: { id: string }) => hrEfforts.get(a.id) : undefined), [hrEfforts])
  const { rows, sessions, hardSets, load } = useMemo(() => {
    const w = weekWorkouts(week?.sessions ?? [], week?.sets ?? [], start, end)
    // Active kcal of this week's finished workouts (an open workout counts once it ends), minus
    // the minutes of their linked warm-ups (counted as activities instead).
    const liftingKcal = new Map<string, number>()
    for (const { session, sets } of w.workouts) {
      if (session.endedAt != null) liftingKcal.set(session.id, workoutKcal(session, sets, groupOf, bwAt, activities ?? []))
    }
    const load = weekLoad({
      sessions: week?.sessions ?? [],
      activities: activities ?? [],
      liftingKcal: (x) => liftingKcal.get(x.id) ?? null,
      activityCtx,
      hrEffort,
    })
    return {
      rows: weekMuscleRows(w.sets, lookup, settings.volumeFromWorkMap),
      sessions: w.workouts.length,
      hardSets: w.hardSets,
      load,
    }
  }, [week, start, end, lookup, groupOf, bwAt, activities, activityCtx, hrEffort, settings.volumeFromWorkMap])
  const kcal = load.kcal.total
  const comparison = useMemo(() => {
    if (!prevSessions || !prevActivities) return null
    const previous = [1, 2, 3, 4].map((k) => {
      const ws0 = shiftWeek(start, -k)
      const we0 = shiftWeek(ws0, 1)
      return weekLoad({
        sessions: prevSessions.filter((x) => x.startedAt >= ws0 && x.startedAt < we0),
        activities: prevActivities.filter((a) => a.startedAt >= ws0 && a.startedAt < we0),
        hrEffort,
      }).load
    })
    return compareWithAverage(load.load, previous)
  }, [prevSessions, prevActivities, start, load.load, hrEffort])

  // v3: the activities row and the weekly load, under the week's lifting line.
  const extras = activities && (load.totalSec > 0 || activities.some((a) => a.endedAt != null)) ? (
    <>
      <WeekActivitiesRow activities={activities} />
      {/* 3.1.0: the load waits for the heart-rate efforts, so it never flashes "missing" first. */}
      {hrEfforts !== undefined && <WeekLoadBar week={load} comparison={comparison} />}
    </>
  ) : null

  const groups = groupByBand(rows)
  const max = Math.max(25, Math.ceil(Math.max(0, ...rows.map((r) => r.sets)) / 5) * 5)
  const pct = (v: number) => `${(Math.min(v, max) / max) * 100}%`
  const range = new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-GB', { day: 'numeric', month: 'short' }).formatRange(
    new Date(start),
    new Date(end - 864e5 / 2),
  )
  const weekName = rolling ? s.last7Days : offset === 0 ? s.thisWeek : offset === -1 ? s.lastWeek : null
  const groupTitle: Record<BandGroup, string> = { above: s.bandAbove, in: s.bandIn, below: s.bandBelow }

  return (
    // 3.2: the section is the week (its lifting line, activities and load); "Sets per muscle" is
    // the chart's own label inside it, so the heading names everything under it.
    <Section title={weekName ?? <BidiText text={range} />}>
      {/* Week navigation under the title (not in the heading's action slot), so a large
          text size never squeezes the title into a column. */}
      <div className="-mt-2 mb-2 flex flex-wrap items-center gap-x-3">
        <MetaLine className="min-w-[min(100%,14rem)] flex-1 text-caption text-ink-2">
          {/* "6–12 בדצמ׳": the day range stays low–high (LTR), like every range in the app (the title when the week has no name). */}
          {weekName && (
            <bdi className="whitespace-nowrap">
              <BidiText text={range} />
            </bdi>
          )}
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
        <>
          {/* No lifting sets this week: the week's kcal, activities and load still show. */}
          {kcal > 0 && (
            <MetaLine className="mb-3 text-body text-ink-2">
              <span className="inline-flex items-baseline gap-1">
                <Kcal value={kcal} />
                <span className="text-caption">{s.weekKcal}</span>
              </span>
            </MetaLine>
          )}
          {/* "No sets" is about lifting: it sits with the kcal line, before the activities. */}
          <p className={cn('text-body text-ink-2', extras ? 'pb-4' : 'py-6')}>{s.noSetsWeek}</p>
          {extras}
        </>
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
          {extras}
          <h3 className="mt-2 flex min-h-11 items-end pb-1 text-label text-ink-2">{s.weeklyTitle}</h3>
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
