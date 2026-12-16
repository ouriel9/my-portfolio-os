/**
 * Log activity (V3-SPEC §6.1, §10.1 row 3): /activity/new/:type[/:sessionId], /activity/edit/:id
 * and /activity/end/:id (the live stopwatch ended, prefilled).
 *  - the type block first (TypeFields, with one-tap duration chips on a new entry), then When,
 *    then "More details" (Heart rate · Calories · Session effort · Notes; closed on a new entry,
 *    V3-WORKOUT-UX §3.16) and Part of today's workout;
 *  - the calorie line updates as the form fills ("≈ 555 קק״ל · לפי קצב") and opens the
 *    calorie sheet;
 *  - Save is sticky at the bottom. Blocking errors show on Save and focus the first one; soft
 *    warnings show inline as soon as they apply and never block.
 * Every write goes through @/core/activities.
 */
import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { useLocation, useParams } from 'wouter'
import { useSession } from '@/app/hooks'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { addActivity, finishActivity, updateActivity, type LiveActivityState } from '@/core/activities'
import { dayKey } from '@/core/dates'
import { isImported } from '@/core/importDedupe'
import { activityTypeOf, isActivityTypeId } from '@/core/kinds'
import type { Activity, Session } from '@/core/types'
import { formatNumber, percentText } from '@/core/units'
import { fmtDate, useL, useStrings } from '@/i18n'
import { success, warning as warnHaptic } from '@/native/haptics'
import { getWatchMetrics } from '@/native/watchMetrics'
import { historyStrings } from '@/features/history/strings'
import { DateTimeSheet } from '@/features/history/components/SessionSheets'
import { StickyAction } from '@/features/home/components/TrainParts'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { Interp } from '@/features/programs/components/Interp'
import { Button } from '@/ui/Button'
import { CalendarBlankIcon, HeartbeatIcon, InfoIcon, WatchIcon } from '@/ui/icons'
import { Collapsible } from '@/ui/Collapsible'
import { PageHeader } from '@/ui/PageHeader'
import { SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { Switch } from '@/ui/Switch'
import { TextArea } from '@/ui/TextField'
import { toast, toastError } from '@/ui/Toaster'
import { CalorieSheet, KcalValue, useMethodLabel } from './components/CalorieSheet'
import { ChoiceChips, EffortScale, FieldBlock, NumberField, useFocusFirstError, WarningLine } from './components/fields'
import { useActivityName } from './components/ActivityRow'
import { TypeFields } from './components/TypeFields'
import { Pace, Speed } from './format'
import { useActivity, useEnergyContext, useLinkableSession, useLiveActivity, useRecentActivities } from './hooks'
import { checkDraft, clampEndToNow, draftDurationSec, draftEnergy, draftFromActivity, draftValues, keepTennisDetail, newDraft, setStart, withoutDeviceFields, type ActivityDraft } from './lib/draft'
import { canEndAt, END_AGO_MIN, endDraft, setLiveEnd } from './lib/live'
import type { ActivityIssue } from './lib/validate'
import { clearPending, peekPendingEnd, peekPendingLabel, peekPendingRepeat } from './pending'
import { durationChips, durationPresets, recentDurations } from './lib/recent'
import { activityStrings } from './strings'

type FormMode = 'new' | 'edit' | 'end'

export default function ActivityFormPage() {
  const t = useStrings(activityStrings)
  const [location, navigate] = useLocation()
  const params = useParams<{ type?: string; sessionId?: string; mode?: string; id?: string }>()
  const isNew = location.startsWith('/activity/new/')
  const mode: FormMode | null = isNew ? 'new' : params.mode === 'end' ? 'end' : params.mode === 'edit' ? 'edit' : null
  const id = isNew ? undefined : params.id
  const newType = isNew ? decodeURIComponent(params.type ?? '') : ''

  const activity = useActivity(id)
  const recent = useRecentActivities()
  const live = useLiveActivity()
  const ctx = useEnergyContext()
  const linkable = useLinkableSession()

  // The pending chip label / stale end time are read while the form is open, then dropped.
  useEffect(() => clearPending, [])

  const back = mode === 'edit' && id ? routes.activity(id) : routes.train
  const loading = recent === undefined || ctx === undefined || linkable === undefined || (id != null && activity === undefined) || live === undefined
  if (loading) {
    return (
      <>
        <PageHeader title="" back={back} />
        <SkeletonGroup className="px-4">
          <SkeletonText lines={4} />
        </SkeletonGroup>
      </>
    )
  }

  if (!mode || (isNew && !isActivityTypeId(newType)) || (!isNew && !activity)) {
    return (
      <>
        <PageHeader title={t.notFoundTitle} back={routes.history} compact />
        <EmptyScreen title={t.notFoundTitle} description={t.notFoundBody} action={{ label: t.backToHistory, onClick: () => navigate(routes.history, { replace: true }) }} />
      </>
    )
  }

  if (mode === 'end' && activity && activity.endedAt != null) {
    return (
      <>
        <PageHeader title={t.liveGone} back={routes.train} compact />
        <EmptyScreen title={t.liveGone} action={{ label: t.details, onClick: () => navigate(routes.activity(activity.id), { replace: true }) }} />
      </>
    )
  }

  if (mode === 'edit' && activity && activity.endedAt == null) {
    return (
      <>
        <PageHeader title={t.liveTitle} back={routes.train} compact />
        <EmptyScreen title={t.liveTitle} description={t.liveBody} action={{ label: t.openStopwatch, onClick: () => navigate(routes.activityLive, { replace: true }) }} />
      </>
    )
  }

  const init = (): ActivityDraft => {
    if (mode === 'new') {
      const linkTo = params.sessionId ?? null
      return newDraft(activityTypeOf({ type: newType }), {
        recent: recent ?? [],
        label: newType === 'other' ? (peekPendingLabel() ?? undefined) : undefined,
        sessionId: linkTo,
        repeat: peekPendingRepeat(newType),
      })
    }
    const a = activity!
    if (mode === 'end') return endDraft(a, liveState, pendingEnd ?? Date.now())
    return draftFromActivity(a)
  }
  const liveState = mode === 'end' && live && activity && live.activity.id === activity.id ? live.state : undefined
  // The stale prompt's "End at <time>" picks no chip; a plain End starts on "Now".
  const pendingEnd = mode === 'end' && activity ? peekPendingEnd(activity.id) : null

  return (
    <ActivityForm
      key={`${mode}:${id ?? newType}`}
      mode={mode}
      init={init}
      base={activity ?? undefined}
      linkable={linkable ?? null}
      liveState={liveState}
      endChip={pendingEnd == null ? 0 : null}
      chips={mode === 'new' ? durationChips(recentDurations(recent ?? [], activityTypeOf({ type: newType }), 1)[0], durationPresets(activityTypeOf({ type: newType }))) : undefined}
    />
  )
}

function ActivityForm({
  mode,
  init,
  base,
  linkable,
  liveState,
  endChip: initialEndChip,
  chips,
}: {
  mode: FormMode
  init: () => ActivityDraft
  base?: Activity
  linkable: Session | null
  /** End mode: the live entry's pauses (the End chips recount the moving time with them). */
  liveState?: LiveActivityState
  /** End mode: the chip picked when the form opens (minutes before now), null for none. */
  endChip?: number | null
  /** A new entry: the duration chips. */
  chips?: readonly number[]
}) {
  const t = useStrings(activityStrings)
  const hs = useStrings(historyStrings)
  const { locale } = useL()
  const settings = useSettings()
  const ctxOf = useEnergyContext()
  const nameOf = useActivityName()
  const methodLabel = useMethodLabel()
  const [d, setD] = useState<ActivityDraft>(init)
  const [tried, setTried] = useState(false)
  const [saving, setSaving] = useState(false)
  const [sheet, setSheet] = useState<'when' | 'kcal' | null>(null)
  const [hrOpen, setHrOpen] = useState(() => d.hrAvg != null || d.hrMax != null)
  // "More details" opens by itself on an entry that already has any of them (edit, end), and on
  // an imported or watch entry, whose heart rate and calories come from the device.
  const [moreOpen, setMoreOpen] = useState(
    () =>
      mode !== 'new' &&
      ((!!base && (isImported(base) || !!base.tennis?.watch)) || d.hrAvg != null || d.hrMax != null || d.kcal != null || d.effort != null || !!d.notes.trim()),
  )
  // The speed unit is per entry (the treadmill switch); it starts at the setting.
  const [speedUnit, setSpeedUnit] = useState(settings.treadmillSpeedUnit)
  const [endChip, setEndChip] = useState<number | null>(initialEndChip ?? null)
  const { root, focusError } = useFocusFirstError()
  const update = (fn: (x: ActivityDraft) => ActivityDraft) => setD((x) => fn(x))

  // The session "Part of today's workout" names: the one already linked, else the linkable one.
  const linkedSession = useSession(d.sessionId ?? undefined)
  const session = (d.sessionId ? linkedSession : null) ?? linkable

  // An imported activity: the device's fields are read-only; the lifter's own stay editable (§7.5 rule 3).
  // A tennis match from the watch too: its time and calories come from the watch.
  const locked = mode === 'edit' && !!base && (isImported(base) || !!base.tennis?.watch)
  const check = useMemo(() => checkDraft(d), [d])
  const energy = useMemo(() => (ctxOf ? draftEnergy(d, ctxOf(d), base) : null), [d, ctxOf, base])
  const errors = tried ? check.errors : []
  const name = nameOf({ type: d.type, label: mode === 'new' ? undefined : d.label })

  const message = (i: ActivityIssue): ReactNode => {
    if (i.blocking) return t.errors[i.code as keyof typeof t.errors]
    const tpl = t.warnings[i.code as keyof typeof t.warnings]
    if (!tpl.includes('{v}') || i.value == null) return tpl
    // A speed reads like every number with a unit, in this entry's unit and with its pace too
    // ("26.0 קמ״ש (2:18 /ק״מ)", owner answer on decisions 8 and 15); a grade is one LTR run ("45%").
    const v =
      i.code === 'speed-range' ? (
        <>
          <Speed kmh={i.value} unit={speedUnit} /> (<Pace secPerKm={3600 / i.value} unit={settings.distanceUnit} />)
        </>
      ) : (
        <bdi dir="ltr">{percentText(formatNumber(i.value, 1))}</bdi>
      )
    return <Interp text={tpl} values={{ v }} />
  }
  const hrWarning = (field: 'hrAvg' | 'hrMax') => {
    const w = check.warnings.find((x) => x.field === field)
    return w ? message(w) : undefined
  }

  const save = async () => {
    setTried(true)
    const c = checkDraft(d)
    if (!c.canSave) {
      warnHaptic()
      focusError()
      return
    }
    const drafted = draftValues(d)
    if (!drafted) return
    // An end in the future saves with the start moved back (validate.ts, W3-A14).
    const v = clampEndToNow(drafted)
    setSaving(true)
    try {
      if (mode === 'new') await addActivity({ ...v, endedAt: v.endedAt ?? undefined })
      else if (mode === 'end') await finishActivity(d.id!, v)
      else await updateActivity(d.id!, keepTennisDetail(locked ? withoutDeviceFields(v) : v, base))
      success()
      toast(t.saved)
      goBack(mode === 'edit' && d.id ? routes.activity(d.id) : routes.train)
    } catch {
      toastError(t.saveError)
      setSaving(false)
    }
  }

  const title = mode === 'edit' ? t.editTitle(name) : mode === 'end' ? t.endTitle(name) : t.newTitle(name)
  const subtitle = mode === 'end' ? t.formSubtitleEnd : mode === 'new' ? t.formSubtitleNew : undefined

  // "When": the start, as "Today, 17:45"; a new entry ends now until a time is picked.
  const time = fmtDate(d.startedAt, locale, { hour: '2-digit', minute: '2-digit' })
  const today = dayKey()
  const yesterday = dayKey(Date.now() - 86_400_000)
  const startDay = dayKey(d.startedAt)
  const whenText =
    startDay === today ? t.whenToday(time) : startDay === yesterday ? t.whenYesterday(time) : t.whenDay(fmtDate(d.startedAt, locale, { weekday: 'short', day: 'numeric', month: 'short' }), time)

  const head = energy?.headline ?? null
  // End mode: when the entry will end as the form stands (start + duration + pauses).
  const endAt = d.startedAt + (draftDurationSec(d) ?? 0) * 1000 + d.pausedMs

  return (
    <>
      <PageHeader title={title} subtitle={subtitle} back={mode === 'edit' && d.id ? routes.activity(d.id) : routes.train} />
      <div ref={root} className="flex flex-col gap-6 px-4 pt-2">
        {locked && (
          <p data-imported-note="" className="flex items-start gap-2 text-caption text-ink-2">
            <WatchIcon aria-hidden size={16} className="mt-0.5 shrink-0" />
            <span>{t.importedLocked}</span>
          </p>
        )}
        {/* 3.2.0 (§12c, D73): an entry logged here never reaches Garmin. */}
        {mode === 'new' && !locked && settings.garminEnabled && getWatchMetrics().available && (
          <p data-garmin-note="" className="flex items-start gap-2 text-caption text-ink-2">
            <WatchIcon aria-hidden size={16} className="mt-0.5 shrink-0" />
            <span>{t.garminWatchOnly}</span>
          </p>
        )}
        <TypeFields
          locked={locked}
          d={d}
          update={update}
          errors={errors}
          warnings={check.warnings}
          message={message}
          distanceUnit={settings.distanceUnit}
          speedUnit={speedUnit}
          onSpeedUnitChange={setSpeedUnit}
          durationChips={chips}
        />

        <FieldBlock label={t.when}>
          <button
            type="button"
            disabled={locked}
            onClick={() => setSheet('when')}
            className="press flex min-h-14 items-center gap-3 rounded-md border border-control bg-surface px-4 text-start outline-offset-2 active:bg-press disabled:border-transparent disabled:bg-tonal disabled:active:bg-tonal"
          >
            <CalendarBlankIcon aria-hidden size={20} className="shrink-0 text-ink-2" />
            <span className="flex min-w-0 flex-1 flex-col">
              <span className="text-body text-ink">{t.startsAt(whenText)}</span>
              {mode === 'new' && !d.startTouched && <span className="text-caption text-ink-2">{t.whenNow}</span>}
            </span>
          </button>
        </FieldBlock>

        {mode === 'end' && (
          // V3-WORKOUT-UX §4.16: the end is now unless a chip moves it back (a run stopped at the door).
          <FieldBlock label={t.endTime} trailing={<bdi dir="ltr" className="num text-body text-ink">{fmtDate(endAt, locale, { hour: '2-digit', minute: '2-digit' })}</bdi>}>
            <ChoiceChips
              hideLabel
              label={t.endTime}
              // A typed duration moves the end away from the chip's: then no chip is picked.
              value={endChip == null || Math.abs(endAt - d.endAnchor) >= 1000 ? null : String(endChip)}
              options={END_AGO_MIN.filter((m) => m === 0 || canEndAt(d, Date.now() - m * 60_000)).map((m) => ({ value: String(m), label: m === 0 ? t.endNow : t.endAgo(m) }))}
              onChange={(v) => {
                if (v == null) return
                const m = Number(v)
                setEndChip(m)
                update((x) => setLiveEnd(x, liveState, Date.now() - m * 60_000))
              }}
            />
          </FieldBlock>
        )}

      </div>

      <Collapsible
        className="mt-6 border-t"
        title={t.moreDetails}
        summary={t.moreDetailsSummary}
        open={moreOpen}
        onOpenChange={setMoreOpen}
        lazy={false}
        panelClassName="flex flex-col gap-6 px-4 pb-6 pt-2"
      >
          {hrOpen ? (
            <FieldBlock label={`${t.heartRate} · ${t.bpm}`}>
              <div className="grid grid-cols-2 gap-3">
                <NumberField label={t.hrAvg} size="md" integer max={260} value={d.hrAvg} onChange={(v) => update((x) => ({ ...x, hrAvg: v }))} readOnly={locked} />
                <NumberField label={t.hrMax} size="md" integer max={260} value={d.hrMax} onChange={(v) => update((x) => ({ ...x, hrMax: v }))} readOnly={locked} />
              </div>
              {hrWarning('hrAvg') && <WarningLine>{hrWarning('hrAvg')}</WarningLine>}
              {!hrWarning('hrAvg') && hrWarning('hrMax') && <WarningLine>{hrWarning('hrMax')}</WarningLine>}
            </FieldBlock>
          ) : locked ? null : (
            <Button variant="secondary" icon={<HeartbeatIcon />} onClick={() => setHrOpen(true)} className="self-start">
              {t.addHeartRate}
            </Button>
          )}

          <FieldBlock label={t.calories}>
            {head ? (
              <button
                type="button"
                onClick={() => setSheet('kcal')}
                aria-label={`${t.estimateOpen}: ${head.method === 'typed' || head.method === 'device' ? '' : '≈ '}${Math.round(head.kcal)} ${t.kcal}, ${methodLabel(head)}`}
                className="press flex min-h-14 items-center gap-3 rounded-md bg-tonal px-4 text-start outline-offset-2 active:bg-press"
              >
                <span className="flex min-w-0 flex-1 flex-wrap items-baseline gap-x-2">
                  <KcalValue e={head} className="text-title font-normal text-ink" />
                  <span className="text-body text-ink-2">· {methodLabel(head)}</span>
                </span>
                <InfoIcon aria-hidden size={20} className="shrink-0 text-ink-2" />
              </button>
            ) : (
              <p className="flex min-h-14 items-center rounded-md bg-tonal px-4 text-body text-ink-2">{t.kcalPending}</p>
            )}
          </FieldBlock>
          <NumberField
            label={t.kcalTyped}
            size="md"
            integer
            max={5000}
            value={d.kcal}
            onChange={(v) => update((x) => ({ ...x, kcal: v }))}
            unit={t.kcal}
            hint={t.kcalTypedHint}
            readOnly={locked}
          />

          <FieldBlock
            label={t.effort}
            trailing={
              d.effort != null ? (
                <Button variant="ghost" size="md" onClick={() => update((x) => ({ ...x, effort: null }))} className="-my-2 -me-3">
                  {t.effortClear}
                </Button>
              ) : undefined
            }
          >
            <EffortScale value={d.effort} onChange={(v) => update((x) => ({ ...x, effort: v }))} label={t.effort} />
          </FieldBlock>

          <TextArea label={t.notes} value={d.notes} placeholder={t.notesPlaceholder} dir="auto" maxLength={1000} onValueChange={(v) => update((x) => ({ ...x, notes: v }))} />
      </Collapsible>

      <div className="flex flex-col gap-6 px-4 pt-4 empty:hidden">
        {session && (
          <label className="flex min-h-14 items-center justify-between gap-4 py-2">
            <span className="flex min-w-0 flex-col gap-0.5">
              <span className="text-body text-ink">{t.linkSession}</span>
              <span className="text-caption text-ink-2">{t.linkSessionHelp(hs.workout(session.title))}</span>
            </span>
            <Switch checked={d.sessionId === session.id} onCheckedChange={(on) => update((x) => ({ ...x, sessionId: on ? session.id : null }))} />
          </label>
        )}
      </div>

      <StickyAction>
        <Button size="lg" block loading={saving} onClick={() => void save()}>
          {t.save}
        </Button>
      </StickyAction>

      <DateTimeSheet open={sheet === 'when'} onOpenChange={(o) => setSheet(o ? 'when' : null)} startedAt={d.startedAt} onSave={(at) => update((x) => setStart(x, at))} />
      <CalorieSheet open={sheet === 'kcal'} onOpenChange={(o) => setSheet(o ? 'kcal' : null)} energy={energy} />
    </>
  )
}
