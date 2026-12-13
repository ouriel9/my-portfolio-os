/**
 * Train "+" and the type picker (V3-SPEC §10.1 rows 1, 2, 8, 9). One sheet, two steps:
 *  - `menu`: "Log activity" · "Start activity" (or, while one is live, a row that opens it);
 *  - the type picker: five large tiles (Run · Treadmill · Tennis · Jump rope · Other) and chips for
 *    the last "other" labels ([act §3.3]), with the one line on concurrent training (§6.3).
 * Log and "Add cardio" open the log form (cardio linked to the live workout); Start starts the
 * phone stopwatch and opens it.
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
import { PersonSimpleTaiChiIcon, PlayIcon, PlusIcon, TimerIcon, WatchIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Sheet } from '@/ui/Sheet'
import { toast, toastError } from '@/ui/Toaster'
import { useLiveActivity, useRecentActivities } from '../hooks'
import { activityIcon } from '../icons'
import { lastTennisChoice, recentOtherLabels } from '../lib/recent'
import { activityTitle } from '../lib/stats'
import { setPendingLabel } from '../pending'
import { askSentence } from './TennisDetail'
import { activityStrings } from '../strings'

export type ActivitySheetStep = 'menu' | 'log' | 'start' | 'cardio'

export function ActivitySheet({
  open,
  onOpenChange,
  step: initialStep = 'menu',
  sessionId,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** Where the sheet opens: the Train "+" menu, or straight on the picker. */
  step?: ActivitySheetStep
  /** "Add cardio": the live lifting session the entry is linked to. */
  sessionId?: ID
}) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const live = useLiveActivity()
  const recent = useRecentActivities()
  const [step, setStep] = useState<ActivitySheetStep>(initialStep)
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
    onOpenChange(false)
    navigate(routes.activityNew(type, step === 'cardio' ? sessionId : undefined))
  }

  const title = step === 'menu' ? t.addActivity : step === 'start' ? t.pickStart : step === 'cardio' ? t.pickCardio : t.pickLog
  const labels = recentOtherLabels(recent ?? [])
  const liveName = live ? activityTitle(live.activity, locale).name : null

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      onOpenChangeComplete={(o) => {
        if (!o) {
          setStep(initialStep)
          setSource(null)
          setSteps(null)
        }
      }}
      title={steps ? t.watchScoreTitle : source ? ACTIVITY_CATALOG[source.type].name[locale] : title}
      description={step === 'cardio' ? t.pickCardioHelp : undefined}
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
      ) : step === 'menu' ? (
        <ListGroup insetDividers={false}>
          <ListRow icon={<PlusIcon />} label={t.logActivity} description={t.logActivityHelp} chevron onClick={() => setStep('log')} />
          {live && liveName ? (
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
          ) : (
            <ListRow icon={<PlayIcon />} label={t.startActivity} description={t.startActivityHelp} chevron onClick={() => setStep('start')} />
          )}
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
      ) : (
        <div className="flex flex-col gap-5">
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
          {step !== 'cardio' && <p className="text-caption text-ink-3">{t.concurrentNote}</p>}
        </div>
      )}
    </Sheet>
  )
}
