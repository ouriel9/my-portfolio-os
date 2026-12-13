/**
 * Train "+" (V3-SPEC §10.1 rows 1, 2, 8, 9; V3-WORKOUT-UX §3.16). One sheet, one step:
 *  - "Log | Start now", remembered on this phone (lib/sheetMode); while an activity is live the
 *    toggle gives way to a row that opens it, and the sheet logs;
 *  - "Repeat last: Tennis · Singles · 1:30 h": the newest stand-alone entry again (Log opens the
 *    form filled with its choices and duration; Start starts it);
 *  - the type grid (Run · Treadmill · Tennis · Jump rope · Other), chips for the last "other"
 *    labels ([act §3.3]) and the one line on concurrent training (§6.3);
 *  - the row into Stretching.
 * "Add cardio" (`step="cardio"`) is the picker alone, linked to the live workout.
 * Tennis on the watch (design §1.1): with Garmin on, Start → Tennis also offers Spotter's watch app,
 * which keeps the score; it asks the watch to open Spotter and shows the two presses that start a match.
 */
import { useState } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { startActivity } from '@/core/activities'
import type { ActivityTypeId, ID } from '@/core/types'
import { ACTIVITY_CATALOG, ACTIVITY_ORDER } from '@/data/activities'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { focusStrings } from '@/features/focus/strings'
import { tap } from '@/native/haptics'
import { getWatchMetrics, type OpenWatchStatus } from '@/native/watchMetrics'
import { cn } from '@/ui/cn'
import { Button } from '@/ui/Button'
import { PersonSimpleTaiChiIcon, RepeatIcon, TimerIcon, WatchIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { toast, toastError } from '@/ui/Toaster'
import { useLiveActivity, useRecentActivities } from '../hooks'
import { activityIcon } from '../icons'
import { lastRepeatable, lastTennisChoice, recentOtherLabels } from '../lib/recent'
import { loadSheetMode, saveSheetMode, type SheetMode } from '../lib/sheetMode'
import { activityChoiceNames, activityTitle } from '../lib/stats'
import { setPendingLabel, setPendingRepeat } from '../pending'
import { ActivityDuration } from '../format'
import { askSentence } from './TennisDetail'
import { activityStrings } from '../strings'

/** `menu`: the remembered mode; `log` / `start`: open on that mode; `cardio`: "Add cardio". */
export type ActivitySheetStep = 'menu' | 'log' | 'start' | 'cardio'

export function ActivitySheet({
  open,
  onOpenChange,
  step: initialStep = 'menu',
  sessionId,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** How the sheet opens: the remembered mode, a given one, or "Add cardio". */
  step?: ActivitySheetStep
  /** "Add cardio": the live lifting session the entry is linked to. */
  sessionId?: ID
}) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const live = useLiveActivity()
  const recent = useRecentActivities()
  const cardio = initialStep === 'cardio'
  const openMode = (): SheetMode => (initialStep === 'log' || initialStep === 'start' ? initialStep : loadSheetMode())
  const [chosen, setChosen] = useState<SheetMode>(openMode)
  // Read again on every open: Train mounts two of these sheets ("+" and "Log activity"), and a mode
  // picked in one must be the one the other opens on.
  const [wasOpen, setWasOpen] = useState(open)
  if (wasOpen !== open) {
    setWasOpen(open)
    if (open) setChosen(openMode())
  }
  // One live activity at a time: while one runs, the sheet logs (its row opens the live one).
  const mode: SheetMode = cardio || live ? 'log' : chosen
  const step = cardio ? 'cardio' : mode
  const [busy, setBusy] = useState(false)
  // v3 (V3-WORKOUT-UX §4.16): Start, for a type Health Connect imports: watch only (the default) or also the phone.
  const { healthConnectImport: hc, garminEnabled } = useSettings()
  const [source, setSource] = useState<{ type: ActivityTypeId; label?: string } | null>(null)
  // Tennis on the watch: Spotter's watch app keeps the score (only with the Garmin companion on).
  const fs = useStrings(focusStrings)
  const c = useStrings(common)
  const garmin = garminEnabled && getWatchMetrics().available
  const [steps, setSteps] = useState<{ status: OpenWatchStatus | null } | null>(null)
  const hcAuto = (type: ActivityTypeId) => hc.enabled && hc.auto.includes(type)
  const openSpotter = () => {
    tap()
    setSteps({ status: null })
    void getWatchMetrics()
      .openWatchApp()
      .then((status) => setSteps({ status }))
  }

  const pick = async (type: ActivityTypeId, label?: string, phone = false) => {
    tap()
    if (step === 'start') {
      if (busy) return
      if (!phone && (hcAuto(type) || (type === 'tennis' && garmin))) {
        setSource({ type, ...(label ? { label } : {}) })
        return
      }
      setBusy(true)
      try {
        const tennis = type === 'tennis' ? lastTennisChoice(recent ?? []) : null
        await startActivity({
          type,
          ...(label ? { label } : {}),
          ...(tennis?.variant ? { variant: tennis.variant } : {}),
          ...(tennis?.mode ? { mode: tennis.mode } : {}),
        })
        onOpenChange(false)
        navigate(routes.activityLive)
      } catch {
        toastError(t.startError)
      } finally {
        setBusy(false)
      }
      return
    }
    setPendingLabel(label ?? null)
    setPendingRepeat(null)
    onOpenChange(false)
    navigate(routes.activityNew(type, step === 'cardio' ? sessionId : undefined))
  }

  const labels = recentOtherLabels(recent ?? [])
  const liveName = live ? activityTitle(live.activity, locale).name : null
  const last = cardio ? null : lastRepeatable(recent ?? [])
  const lastName = last
    ? [activityTitle({ type: last.type, label: last.label ?? undefined }, locale).name, ...activityChoiceNames({ type: last.type, variant: last.variant ?? undefined, mode: last.mode ?? undefined }, locale)].join(' · ')
    : ''
  const repeat = () => {
    if (!last) return
    if (mode === 'start') return void pick(last.type, last.label ?? undefined)
    tap()
    setPendingLabel(last.label)
    setPendingRepeat(last)
    onOpenChange(false)
    navigate(routes.activityNew(last.type))
  }
  const changeMode = (m: SheetMode) => {
    setChosen(m)
    saveSheetMode(m)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      onOpenChangeComplete={(o) => {
        if (!o) {
          setChosen(openMode())
          setSource(null)
          setSteps(null)
        }
      }}
      title={steps ? t.watchScoreTitle : source ? ACTIVITY_CATALOG[source.type].name[locale] : cardio ? t.pickCardio : t.addActivity}
      description={cardio ? t.pickCardioHelp : undefined}
    >
      {steps ? (
        <div className="flex flex-col gap-4" data-watch-steps="">
          <p className="text-body text-ink">{t.watchScoreSteps}</p>
          <p role="status" className="min-h-[1lh] text-caption text-ink-2" data-watch-ask={steps.status ?? 'asking'}>
            {steps.status ? askSentence(fs.watchAskStatus[steps.status]) : fs.watchAsking}
          </p>
          <Button size="lg" variant="secondary" block onClick={() => onOpenChange(false)}>
            {c.done}
          </Button>
        </div>
      ) : source ? (
        <div className="flex flex-col gap-4" data-start-source="">
          {source.type === 'tennis' && garmin && (
            <div className="flex flex-col gap-1.5">
              <Button size="lg" block icon={<WatchIcon weight="bold" />} onClick={openSpotter} data-watch-score="">
                {t.watchScore}
              </Button>
              <p className="text-caption text-ink-2">{t.watchScoreHelp}</p>
            </div>
          )}
          {hcAuto(source.type) && (
            <div className="flex flex-col gap-1.5">
              <Button
                size="lg"
                variant={source.type === 'tennis' && garmin ? 'secondary' : 'primary'}
                block
                icon={<WatchIcon weight="bold" />}
                onClick={() => {
                  tap()
                  onOpenChange(false)
                  toast(t.watchOnlyDone)
                }}
              >
                {t.watchOnly}
              </Button>
              <p className="text-caption text-ink-2">{t.watchOnlyHelp}</p>
            </div>
          )}
          <div className="flex flex-col gap-1.5">
            <Button size="lg" variant="secondary" block disabled={busy} icon={<TimerIcon weight="bold" />} onClick={() => void pick(source.type, source.label, true)}>
              {t.alsoPhone}
            </Button>
            <p className="text-caption text-ink-2">{t.alsoPhoneHelp}</p>
          </div>
        </div>
      ) : (
        <div className="flex flex-col gap-5">
          {!cardio &&
            (live && liveName ? (
              <ListGroup insetDividers={false}>
                <ListRow
                  icon={<TimerIcon />}
                  label={t.openLive(liveName)}
                  description={t.openLiveHelp}
                  chevron
                  onClick={() => {
                    onOpenChange(false)
                    navigate(routes.activityLive)
                  }}
                />
              </ListGroup>
            ) : (
              <SegmentedControl<SheetMode>
                size="md"
                label={t.modeLabel}
                value={mode}
                onValueChange={changeMode}
                options={[
                  { value: 'log', label: t.modeLog },
                  { value: 'start', label: t.modeStart },
                ]}
              />
            ))}
          {last && (
            <button
              type="button"
              disabled={busy}
              onClick={repeat}
              data-repeat-last=""
              className="press flex min-h-12 w-full items-center gap-3 rounded-lg border border-line px-4 py-2 text-start text-ink outline-offset-2 transition-colors duration-fast active:bg-press disabled:opacity-60"
            >
              <RepeatIcon aria-hidden size={20} className="shrink-0 text-ink-2" />
              {/* Two lines: what it is, then the entry; the duration keeps the end side (no "·" left
                  dangling where a long name wraps). */}
              <span className="flex min-w-0 flex-1 flex-col">
                <span className="text-caption text-ink-2">
                  {t.repeatLast}
                  <span className="sr-only">: </span>
                </span>
                <span className="flex min-w-0 items-baseline gap-3 text-body">
                  <bdi className="min-w-0 flex-1 truncate font-semibold">{lastName}</bdi>
                  {mode === 'log' && last.durationSec != null && (
                    <>
                      <span className="sr-only"> · </span>
                      <ActivityDuration seconds={last.durationSec} className="shrink-0 font-semibold" />
                    </>
                  )}
                </span>
              </span>
            </button>
          )}
          <div className="grid grid-cols-2 gap-3">
            {ACTIVITY_ORDER.map((type, i) => {
              const Icon = activityIcon(type)
              const last = i === ACTIVITY_ORDER.length - 1 && ACTIVITY_ORDER.length % 2 === 1
              return (
                <button
                  key={type}
                  type="button"
                  disabled={busy}
                  onClick={() => void pick(type)}
                  className={cn(
                    'press flex min-h-24 flex-col items-center justify-center gap-2 rounded-lg bg-tonal px-3 py-3 text-ink outline-offset-2 transition-colors duration-fast active:bg-press disabled:opacity-60',
                    last && 'col-span-2 min-h-16 flex-row',
                  )}
                >
                  <Icon aria-hidden size={32} weight="regular" className="shrink-0 text-ink" />
                  <span className="text-body font-semibold">{ACTIVITY_CATALOG[type].name[locale]}</span>
                </button>
              )
            })}
          </div>
          {labels.length > 0 && (
            <div className="flex flex-col gap-2">
              <h3 className="text-label text-ink-2">{t.recentOther}</h3>
              <div className="flex flex-wrap gap-2">
                {/* Action chips (the Chip look, without a pressed state): each opens "Other" with its label. */}
                {labels.map((label) => (
                  <button
                    key={label}
                    type="button"
                    disabled={busy}
                    onClick={() => void pick('other', label)}
                    className="press inline-flex h-11 max-w-full shrink-0 items-center rounded-full bg-tonal px-4 text-label text-ink outline-offset-2 transition-colors duration-fast select-none active:bg-press disabled:opacity-40"
                  >
                    <bdi dir="auto" className="min-w-0 truncate">
                      {label}
                    </bdi>
                  </button>
                ))}
              </div>
            </div>
          )}
          {!cardio && <p className="text-caption text-ink-3">{t.concurrentNote}</p>}
          {!cardio && (
            <ListGroup insetDividers={false} className="-mt-2">
              <ListRow
                icon={<PersonSimpleTaiChiIcon />}
                label={t.stretchRow}
                description={t.stretchRowHelp}
                chevron
                onClick={() => {
                  onOpenChange(false)
                  navigate(routes.stretching)
                }}
              />
            </ListGroup>
          )}
        </div>
      )}
    </Sheet>
  )
}
