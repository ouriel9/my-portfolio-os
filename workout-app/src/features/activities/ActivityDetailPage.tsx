/**
 * Activity detail (V3-SPEC §10.1 row 12), /history/activity/:id: the numbers of its type, the
 * calories (the calorie sheet), effort and load (effort × minutes), notes, the workout it warmed up
 * for, Edit, and Delete with undo.
 * 3.1.0 (§18.3): the effort group shows the effort from heart rate next to the rating by feel.
 * Tennis on the watch (design §5.7): the score through `ScoreText`, one row per set, points won,
 * format, the parts it was recorded in, and the open-on-watch hint while the score is missing.
 */
import { useMemo, useState, type ReactNode } from 'react'
import { useLocation, useParams } from 'wouter'
import { useSession } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { activityEnergy, treadmillSegmentsOf } from '@/core/activityEnergy'
import { deleteActivity, restoreActivity } from '@/core/activities'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { formatNumber, percentText } from '@/core/units'
import { INTENSITY_NAMES, TENNIS_RESULT_NAMES } from '@/data/activities'
import { fmtDate, useL, useStrings } from '@/i18n'
import { historyStrings } from '@/features/history/strings'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { BarbellIcon, InfoIcon, PencilSimpleIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { PageHeader } from '@/ui/PageHeader'
import { SkeletonGroup, SkeletonRow, SkeletonText } from '@/ui/Skeleton'
import { toastError, toastUndo } from '@/ui/Toaster'
import { useActivityName, ActivityGlyph } from './components/ActivityRow'
import { CalorieSheet, KcalValue } from './components/CalorieSheet'
import { ActivityDuration, Distance, Pace, Speed } from './format'
import { useActivity, useEnergyContext } from './hooks'
import { jumpRopeSummary } from './lib/jumpRope'
import { activityChoiceNames, activityDistanceM, activityPaceSecPerKm, activitySpeedKmh } from './lib/stats'
import { activityStrings } from './strings'
import { ImportedHeartRate } from '@/features/imports/components/ImportedHeartRate'
import { EffortGroup } from './components/HrEffort'
import { ScoreText } from './components/ScoreText'
import { ScorePending, tennisRows, type DetailRow } from './components/TennisDetail'
import { useHrEffort } from './useHrEffort'

export default function ActivityDetailPage() {
  const t = useStrings(activityStrings)
  const { id } = useParams<{ id: string }>()
  const [, navigate] = useLocation()
  const activity = useActivity(id)
  const ctx = useEnergyContext()

  if (activity === undefined || ctx === undefined) {
    return (
      <>
        <PageHeader title="" back={routes.history} />
        <SkeletonGroup className="px-4">
          <SkeletonText lines={2} />
        </SkeletonGroup>
        <SkeletonGroup className="mt-6">
          <SkeletonRow />
          <SkeletonRow />
        </SkeletonGroup>
      </>
    )
  }
  if (!activity) {
    return (
      <>
        <PageHeader title={t.notFoundTitle} back={routes.history} compact />
        <EmptyScreen title={t.notFoundTitle} description={t.notFoundBody} action={{ label: t.backToHistory, onClick: () => navigate(routes.history, { replace: true }) }} />
      </>
    )
  }
  if (activity.endedAt == null) {
    return (
      <>
        <PageHeader title={t.liveTitle} back={routes.history} compact />
        <EmptyScreen title={t.liveTitle} description={t.liveBody} action={{ label: t.openStopwatch, onClick: () => navigate(routes.activityLive) }} />
      </>
    )
  }
  return <Detail a={activity} ctx={ctx} />
}

function Detail({ a, ctx }: { a: Activity; ctx: NonNullable<ReturnType<typeof useEnergyContext>> }) {
  const t = useStrings(activityStrings)
  const hs = useStrings(historyStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const { distanceUnit, treadmillSpeedUnit } = useSettings()
  const [kcalOpen, setKcalOpen] = useState(false)
  const name = useActivityName()(a)
  const energy = useMemo(() => activityEnergy(a, ctx(a)), [a, ctx])
  const session = useSession(a.sessionId ?? undefined)
  const type = activityTypeOf(a)
  const choices = activityChoiceNames(a, locale)
  const distance = activityDistanceM(a)
  const pace = activityPaceSecPerKm(a)
  const speed = activitySpeedKmh(a)
  const hr = useHrEffort(a)
  const head = energy.headline

  const date = fmtDate(a.startedAt, locale, { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' })
  const time = fmtDate(a.startedAt, locale, { hour: '2-digit', minute: '2-digit' })

  const remove = async () => {
    const snap = await deleteActivity(a.id)
    navigate(routes.history, { replace: true })
    if (snap)
      toastUndo(t.deleted, () => {
        void restoreActivity(snap).then((ok) => {
          if (!ok) toastError(t.restoreFailed)
        })
      })
  }

  const rows: DetailRow[] = []
  const add = (label: string, detail: ReactNode) => rows.push({ label, detail })
  if (choices.length) add(t.type, choices.join(' · '))
  if (a.tennis?.result) add(t.result, TENNIS_RESULT_NAMES[a.tennis.result][locale])
  if (a.tennis?.score) add(t.score, <ScoreText score={a.tennis.score} />)
  rows.push(...tennisRows(a, t))
  if (distance != null) add(type === 'treadmill' ? t.distanceDisplay : t.distance, <Distance m={distance} unit={distanceUnit} />)
  if (pace != null) add(t.avgPace, <Pace secPerKm={pace} unit={distanceUnit} />)
  if (speed != null && (type === 'run' || type === 'treadmill')) add(t.avgSpeed, <Speed kmh={speed} unit={treadmillSpeedUnit} />)
  if (a.elevationGainM) add(t.elevation, <Num value={Math.round(a.elevationGainM)} unit={t.metres} />)
  if (type === 'jump-rope') {
    const r = jumpRopeSummary(a)
    if (r.skips != null) add(t.skips, <Num value={r.skips} />)
    if (r.rounds != null) add(t.rounds, <Num value={r.rounds} />)
    if (a.jumps?.workSec) {
      add(t.workTime, <ActivityDuration seconds={r.workSec} />)
      if (r.restSec > 0) add(t.rest, <ActivityDuration seconds={r.restSec} />)
    }
    if (r.perMinute != null) add(t.skipsPerMin, <Num value={Math.round(r.perMinute)} />)
    if (r.doubleUnders) add(t.doubleUnders, t.yes)
  }
  if (a.intensity) add(t.intensity, INTENSITY_NAMES[a.intensity][locale])
  if (a.hrAvg) add(t.hrAvgRow, <Num value={a.hrAvg} unit={t.bpm} />)
  if (a.hrMax) add(t.hrMaxRow, <Num value={a.hrMax} unit={t.bpm} />)

  const segments = type === 'treadmill' && (a.segments?.length ?? 0) > 1 ? treadmillSegmentsOf(a) : []

  return (
    <>
      <PageHeader
        title={name}
        back={routes.history}
        leading={<ActivityGlyph activity={a} />}
        subtitle={
          <MetaLine>
            <span>{date}</span>
            <bdi dir="ltr">{time}</bdi>
          </MetaLine>
        }
      />

      <MetaLine className="px-4 text-body text-ink-2">
        <ActivityDuration seconds={a.durationSec} className="text-ink" />
        {distance != null && <Distance m={distance} unit={distanceUnit} />}
        {head && (
          <button
            type="button"
            aria-label={t.estimateOpen}
            onClick={() => setKcalOpen(true)}
            className="press tap-44 inline-flex items-center gap-1 rounded-sm text-ink-2 underline decoration-control decoration-dotted underline-offset-4"
          >
            <KcalValue e={head} />
            <InfoIcon aria-hidden size={16} className="text-ink-3" />
          </button>
        )}
        <span>{t.source[a.source]}</span>
        {(a.tennis?.watch?.parts.length ?? 0) > 1 && <span>{t.recordedParts(a.tennis!.watch!.parts.length)}</span>}
      </MetaLine>
      <ScorePending activity={a} className="mt-4" />
      {a.notes && (
        <p className="mt-3 whitespace-pre-line px-4 text-body text-ink" dir="auto">
          {a.notes}
        </p>
      )}

      {rows.length > 0 && (
        <ListGroup title={t.details} className="mt-6">
          {rows.map((r) => (
            <ListRow
              key={r.label}
              size="md"
              label={r.label}
              description={r.description}
              detail={r.detail != null ? <span className="text-ink">{r.detail}</span> : undefined}
            />
          ))}
        </ListGroup>
      )}

      {segments.length > 0 && (
        <ListGroup title={t.segments} className="mt-6">
          {segments.map((s, i) => (
            <ListRow
              key={i}
              size="md"
              label={t.segment(i + 1)}
              // Speed and pace side by side (owner, decision 15); grade and time underneath.
              description={
                <MetaLine>
                  <Num value={percentText(formatNumber(s.inclinePct ?? 0, 1))} />
                  <ActivityDuration seconds={s.durationSec} />
                </MetaLine>
              }
              detail={
                <MetaLine className="text-ink">
                  <Speed kmh={s.speedKmh} unit={treadmillSpeedUnit} />
                  {s.speedKmh > 0 && <Pace secPerKm={3600 / s.speedKmh} unit={distanceUnit} />}
                </MetaLine>
              }
            />
          ))}
        </ListGroup>
      )}

      {/* 3.1.0 (§18.3): effort from heart rate next to the rating by feel, then the load. */}
      {hr !== undefined && <EffortGroup activity={a} hr={hr} className="mt-6" />}

      {/* v3 (§10.2 row 25): an imported entry's heart rate chart and zones. */}
      <ImportedHeartRate activity={a} />

      <ListGroup className="mt-6 mb-6">
        {session && <ListRow icon={<BarbellIcon />} label={t.partOf} description={hs.workout(session.title)} href={routes.session(session.id)} chevron />}
        <ListRow icon={<PencilSimpleIcon />} label={t.edit} href={routes.activityEdit(a.id)} chevron />
        <ListRow icon={<TrashIcon />} label={t.delete} destructive onClick={() => void remove()} />
      </ListGroup>

      <CalorieSheet open={kcalOpen} onOpenChange={setKcalOpen} energy={energy} />
    </>
  )
}
