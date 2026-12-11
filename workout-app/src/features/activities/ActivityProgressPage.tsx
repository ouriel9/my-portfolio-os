/**
 * Progress per family (V3-SPEC §10.1 row 14), /progress/activity/:family. Charts reuse the
 * app's LineChart and keep time left → right (D9).
 *  - running: weekly distance; pace per run on an inverted axis labelled "faster ↑"; the longest
 *    run; the best AVERAGE pace among runs of at least 3 / 5 / 10 km (never called a "PR": it is
 *    the average of a whole entry, not a split);
 *  - tennis: weekly court hours; the match record (all, singles or doubles);
 *  - jump rope: skips per session, skips per minute of work;
 *  - other: the entries.
 * Each page ends with its recent entries.
 */
import { useMemo, useState, type ReactNode } from 'react'
import { useLocation, useParams } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { activityEnergy } from '@/core/activityEnergy'
import { DISTANCE_UNIT_LABEL, formatPace, formatSpeedWithUnit, toDisplayDistance } from '@/core/distance'
import type { Activity } from '@/core/types'
import { formatNumber } from '@/core/units'
import { FAMILY_NAMES, TENNIS_VARIANTS, ACTIVITY_CATALOG, type ActivityFamily, type TennisVariant } from '@/data/activities'
import { fmtDate, useL, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { useAllActivities } from '@/features/progress/data'
import { bestAveragePace, longestRun, matchRecord, ropePoints, runPoints, weeklyDistance, weeklyTennis, type RunPoint } from '@/features/progress/lib/activitySeries'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { LineChart, type ActivePoint, type LinePoint } from '@/ui/chart/LineChart'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { PageHeader } from '@/ui/PageHeader'
import { Section } from '@/ui/Section'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { ActivityRow } from './components/ActivityRow'
import { Distance, Pace, paceFromUnit, paceInUnit, Speed } from './format'
import { useEnergyContext } from './hooks'
import { useHrEfforts } from './useHrEffort'
import { familyOf } from './lib/stats'
import { activityStrings } from './strings'

const FAMILIES: readonly ActivityFamily[] = ['running', 'racket', 'conditioning', 'other']
const RECENT = 10

export default function ActivityProgressPage() {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const { family } = useParams<{ family: string }>()
  const all = useAllActivities()
  const fam = FAMILIES.find((f) => f === family)

  if (!fam) {
    return (
      <>
        <PageHeader title={t.notFoundTitle} back={routes.progress} compact />
        <EmptyScreen title={t.noEntries} action={{ label: t.backToHistory, onClick: () => navigate(routes.history, { replace: true }) }} />
      </>
    )
  }
  const title = fam === 'racket' ? ACTIVITY_CATALOG.tennis.name[locale] : fam === 'conditioning' ? ACTIVITY_CATALOG['jump-rope'].name[locale] : FAMILY_NAMES[fam][locale]
  if (!all) {
    return (
      <>
        <PageHeader title={title} back={routes.progress} />
        <SkeletonGroup className="px-4">
          <SkeletonText lines={4} />
        </SkeletonGroup>
      </>
    )
  }
  const list = all.filter((a) => a.endedAt != null && familyOf(a) === fam)
  return (
    <>
      <PageHeader title={title} back={routes.progress} />
      {!list.length ? (
        <EmptyScreen title={t.noEntries} />
      ) : (
        <>
          {fam === 'running' && <RunningCharts list={list} />}
          {fam === 'racket' && <TennisCharts list={list} />}
          {fam === 'conditioning' && <RopeCharts list={list} />}
          <RecentList list={list} />
        </>
      )}
    </>
  )
}

/* ───────────────────────── Shared ───────────────────────── */

function useWeekStart() {
  const { locale } = useL()
  const settings = useSettings()
  return weekStartFor(locale, settings.weekStartsOn)
}

/** The chart's headline: the scrubbed point (or the latest) with its date. */
function Readout({ at, children, week }: { at: number; children: ReactNode; week?: boolean }) {
  const { locale } = useL()
  return (
    <div className="flex flex-col">
      <p className="h-5 text-caption text-ink-2">{fmtDate(at, locale, week ? { day: 'numeric', month: 'short' } : { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' })}</p>
      <div className="mt-1 flex h-10 items-end text-num font-bold num-condensed text-ink">{children}</div>
    </div>
  )
}

function sparse(t: { oneEntry: string; twoEntries: string }) {
  return { one: t.oneEntry, two: t.twoEntries }
}

function RecentList({ list }: { list: Activity[] }) {
  const t = useStrings(activityStrings)
  const ctx = useEnergyContext()
  const recent = useMemo(() => [...list].sort((a, b) => b.startedAt - a.startedAt).slice(0, RECENT), [list])
  const hr = useHrEfforts(recent)
  return (
    <ListGroup title={t.recent} className="mt-8 mb-6">
      {recent.map((a) => (
        <ActivityRow key={a.id} activity={a} kcal={ctx ? activityEnergy(a, ctx(a)).headline : null} hr={hr?.get(a.id)} />
      ))}
    </ListGroup>
  )
}

/* ───────────────────────── Running ───────────────────────── */

function RunningCharts({ list }: { list: Activity[] }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const { distanceUnit, treadmillSpeedUnit } = useSettings()
  const weekStartsOn = useWeekStart()
  const unit = DISTANCE_UNIT_LABEL[distanceUnit][locale]
  const points = useMemo(() => runPoints(list), [list])
  const weeks = useMemo(() => weeklyDistance(points, weekStartsOn), [points, weekStartsOn])
  const weekPts: LinePoint<{ distanceM: number }>[] = weeks.map((w) => ({ x: w.weekStart, y: toDisplayDistance(w.distanceM, distanceUnit), data: { distanceM: w.distanceM } }))
  const pacePts: LinePoint<RunPoint>[] = points.map((p) => ({ x: p.t, y: paceInUnit(p.paceSecPerKm, distanceUnit), data: p }))
  const longest = longestRun(points)
  const best = bestAveragePace(points)
  const paceUnit = `/${unit}`

  if (!points.length) return <p className="px-4 text-body text-ink-2">{t.noDistance}</p>

  return (
    <>
      <Section title={t.weeklyDistance}>
        <LineChart
          points={weekPts}
          label={t.weeklyDistance}
          unit={unit}
          height={136}
          weekStartsOn={weekStartsOn}
          formatTick={(v) => formatNumber(v, 1)}
          formatValue={(v) => `${formatNumber(v, 1)} ${unit}`}
          sparseNote={sparse(t)}
          readout={(a: ActivePoint<{ distanceM: number }> | null) => {
            const p = a?.point ?? weekPts[weekPts.length - 1]
            return (
              <Readout at={p.x} week>
                <Distance m={p.data!.distanceM} unit={distanceUnit} />
              </Readout>
            )
          }}
        />
      </Section>

      <Section title={t.pacePerRun}>
        {/* The plot is always LTR with its value axis on the right; the note sits above that axis. */}
        <p className="mb-1 text-right text-caption text-ink-2" dir="auto">
          {t.faster}
        </p>
        <LineChart
          points={pacePts}
          label={`${t.pacePerRun} (${t.faster})`}
          unit={paceUnit}
          height={136}
          invertY
          weekStartsOn={weekStartsOn}
          formatTick={(v) => formatPace(v)}
          // Pace and speed both (owner answer on decisions 8 and 15).
          formatValue={(v) => `${formatPace(v)} ${paceUnit} (${formatSpeedWithUnit(3600 / paceFromUnit(v, distanceUnit), treadmillSpeedUnit, locale)})`}
          sparseNote={sparse(t)}
          minSpan={30}
          readout={(a: ActivePoint<RunPoint> | null) => {
            const p = a?.point.data ?? points[points.length - 1]
            return (
              <Readout at={p.t}>
                <Pace secPerKm={p.paceSecPerKm} unit={distanceUnit} />
                <Speed kmh={3600 / p.paceSecPerKm} unit={treadmillSpeedUnit} className="ms-3 text-body font-normal text-ink-2" />
              </Readout>
            )
          }}
        />
      </Section>

      {longest && (
        <ListGroup title={t.longestRun} className="mt-8">
          <ListRow
            label={<Distance m={longest.distanceM} unit={distanceUnit} className="text-ink" />}
            description={fmtDate(longest.t, locale, { day: 'numeric', month: 'short', year: 'numeric' })}
            href={routes.activity(longest.id)}
            chevron
          />
        </ListGroup>
      )}

      <ListGroup title={t.bestAvgPace} footer={t.bestAvgPaceNote} className="mt-8">
        {best.map(({ minDistanceM, best: b }) => {
          // "3 ק״מ", "5 ק״מ" (a whole threshold has no ".0"); Num keeps the unit after the number in Hebrew.
          const v = formatNumber(toDisplayDistance(minDistanceM, distanceUnit), 1)
          const label = <Interp text={t.atLeast} values={{ d: <Num value={v} unit={unit} /> }} />
          return b ? (
            <ListRow
              key={minDistanceM}
              label={label}
              description={fmtDate(b.t, locale, { day: 'numeric', month: 'short', year: 'numeric' })}
              detail={
                <span className="inline-flex flex-col items-end">
                  <Pace secPerKm={b.paceSecPerKm} unit={distanceUnit} className="text-ink" />
                  <Speed kmh={3600 / b.paceSecPerKm} unit={treadmillSpeedUnit} className="text-caption" />
                </span>
              }
              href={routes.activity(b.id)}
              chevron
            />
          ) : (
            <ListRow key={minDistanceM} label={label} description={t.noRunYet} />
          )
        })}
      </ListGroup>
    </>
  )
}

/* ───────────────────────── Tennis ───────────────────────── */

function TennisCharts({ list }: { list: Activity[] }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const weekStartsOn = useWeekStart()
  const [variant, setVariant] = useState<'all' | TennisVariant>('all')
  const weeks = useMemo(() => weeklyTennis(list, weekStartsOn), [list, weekStartsOn])
  const pts: LinePoint<{ seconds: number }>[] = weeks.map((w) => ({ x: w.weekStart, y: w.seconds / 3600, data: { seconds: w.seconds } }))
  const record = matchRecord(list, variant === 'all' ? undefined : variant)
  const matches = record.won + record.lost + record.unfinished + record.noResult
  return (
    <>
      <Section title={t.tennisHours}>
        <LineChart
          points={pts}
          label={t.tennisHours}
          unit={t.hoursUnit}
          height={136}
          weekStartsOn={weekStartsOn}
          formatTick={(v) => formatNumber(v, 1)}
          formatValue={(v) => `${formatNumber(v, 1)} ${t.hoursUnit}`}
          sparseNote={sparse(t)}
          readout={(a: ActivePoint<{ seconds: number }> | null) => {
            const p = a?.point ?? pts[pts.length - 1]
            return (
              <Readout at={p.x} week>
                <Num value={formatNumber(p.data!.seconds / 3600, 1)} unit={t.hoursUnit} />
              </Readout>
            )
          }}
        />
      </Section>

      <Section title={t.matchRecord}>
        <SegmentedControl
          label={t.variant}
          value={variant}
          onValueChange={setVariant}
          options={[
            { value: 'all' as const, label: t.allFormats },
            ...TENNIS_VARIANTS.map((v) => ({ value: v, label: ACTIVITY_CATALOG.tennis.variants.find((x) => x.id === v)!.name[locale] })),
          ]}
        />
        <p className="mt-4 text-title text-ink">
          <Interp text={t.matchRecordLine(record.won, record.lost)} values={{ won: <Num value={record.won} />, lost: <Num value={record.lost} /> }} />
        </p>
        {(record.unfinished > 0 || record.noResult > 0) && (
          <p className="mt-1 text-caption text-ink-2">
            {record.unfinished > 0 && <Interp text={t.unfinishedCount(record.unfinished)} values={{ n: <Num value={record.unfinished} /> }} />}
            {record.unfinished > 0 && record.noResult > 0 && ' · '}
            {record.noResult > 0 && <Interp text={t.noResultCount} values={{ n: <Num value={record.noResult} /> }} />}
          </p>
        )}
        {matches === 0 && <p className="mt-1 text-caption text-ink-2">{t.noEntries}</p>}
      </Section>
    </>
  )
}

/* ───────────────────────── Jump rope ───────────────────────── */

function RopeCharts({ list }: { list: Activity[] }) {
  const t = useStrings(activityStrings)
  const weekStartsOn = useWeekStart()
  const points = useMemo(() => ropePoints(list), [list])
  const skipPts: LinePoint<{ t: number }>[] = points.filter((p) => p.skips != null).map((p) => ({ x: p.t, y: p.skips!, data: { t: p.t } }))
  const ratePts: LinePoint<{ t: number }>[] = points.filter((p) => p.perMinute != null).map((p) => ({ x: p.t, y: p.perMinute!, data: { t: p.t } }))
  return (
    <>
      <Section title={t.skipsChart}>
        <LineChart
          points={skipPts}
          label={t.skipsChart}
          height={136}
          integer
          weekStartsOn={weekStartsOn}
          formatTick={(v) => String(Math.round(v))}
          formatValue={(v) => String(Math.round(v))}
          sparseNote={sparse(t)}
          emptyText={t.noEntries}
          readout={(a: ActivePoint<{ t: number }> | null) => {
            const p = a?.point ?? skipPts[skipPts.length - 1]
            return p ? (
              <Readout at={p.x}>
                <Num value={Math.round(p.y)} />
              </Readout>
            ) : null
          }}
        />
      </Section>
      <Section title={t.skipsPerMinChart}>
        <LineChart
          points={ratePts}
          label={t.skipsPerMinChart}
          height={136}
          integer
          weekStartsOn={weekStartsOn}
          formatTick={(v) => String(Math.round(v))}
          formatValue={(v) => String(Math.round(v))}
          sparseNote={sparse(t)}
          emptyText={t.noEntries}
          readout={(a: ActivePoint<{ t: number }> | null) => {
            const p = a?.point ?? ratePts[ratePts.length - 1]
            return p ? (
              <Readout at={p.x}>
                <Num value={Math.round(p.y)} />
              </Readout>
            ) : null
          }}
        />
      </Section>
    </>
  )
}
