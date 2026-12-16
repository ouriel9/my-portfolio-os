/**
 * The live phone-timer activity (V3-SPEC §6.5, §10.1 row 5), /activity/live: the stopwatch, Pause /
 * Resume, End (the log form, prefilled), "Still going?" past the type's maximum, and "Delete
 * activity" (with undo). No foreground service: the start and the pauses live in Dexie, so a
 * killed app opens here with the right time. 3.2.0 (D73): with Garmin on, one quiet line says that
 * Garmin counts only what starts on the watch. /activity/live/end (the card's End button,
 * V3-CONTRACTS §10.4; `?end=1` still works as a fallback) goes straight on to the End form.
 */
import { useEffect } from 'react'
import { useLocation, useRoute, useSearch } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { deleteActivity, restoreActivity, type LiveActivityState } from '@/core/activities'
import type { Activity } from '@/core/types'
import { fmtDate, useL, useStrings } from '@/i18n'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Interp } from '@/features/programs/components/Interp'
import { getWatchMetrics } from '@/native/watchMetrics'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { TrashIcon, WatchIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { toastError, toastUndo } from '@/ui/Toaster'
import { useActivityName } from './components/ActivityRow'
import { LiveControls, StillGoingPrompt, Stopwatch, useLiveView } from './components/LiveActivity'
import { useLiveActivity } from './hooks'
import { activityIcon } from './icons'
import { activityChoiceNames } from './lib/stats'
import { activityStrings } from './strings'

export default function LiveActivityPage() {
  const t = useStrings(activityStrings)
  const [, navigate] = useLocation()
  const live = useLiveActivity()
  const [onEndRoute] = useRoute(routes.activityLiveEnd)
  const wantsEnd = onEndRoute || new URLSearchParams(useSearch()).get('end') === '1'
  useEffect(() => {
    if (!wantsEnd || live === undefined) return
    // The trailing "?" clears a fallback query, so a later visit here does not jump to the form again.
    navigate(live ? `${routes.activityEnd(live.activity.id)}?` : `${routes.activityLive}?`, { replace: true })
  }, [wantsEnd, live, navigate])
  if (live === undefined || (wantsEnd && live)) {
    return (
      <>
        <PageHeader title="" back={routes.train} />
        <SkeletonGroup className="px-4">
          <SkeletonText lines={2} />
        </SkeletonGroup>
      </>
    )
  }
  if (!live) {
    return (
      <>
        <PageHeader title={t.liveGone} back={routes.train} compact />
        <EmptyScreen title={t.liveGone} action={{ label: t.backToHistory, onClick: () => navigate(routes.history, { replace: true }) }} />
      </>
    )
  }
  return <LiveScreen key={live.activity.id} live={live} />
}

function LiveScreen({ live }: { live: { activity: Activity; state: LiveActivityState } }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const view = useLiveView(live)
  const name = useActivityName()(live.activity)
  const choices = activityChoiceNames(live.activity, locale)
  const Icon = activityIcon(live.activity)
  const started = fmtDate(live.activity.startedAt, locale, { hour: '2-digit', minute: '2-digit' })
  const garmin = useSettings().garminEnabled && getWatchMetrics().available

  const discard = async () => {
    const snap = await deleteActivity(live.activity.id)
    navigate(routes.train, { replace: true })
    if (snap)
      toastUndo(t.discarded, () => {
        void restoreActivity(snap).then((ok) => {
          if (!ok) toastError(t.restoreFailed)
        })
      })
  }

  return (
    <>
      <PageHeader
        title={name}
        back={routes.train}
        leading={
          <span aria-hidden className="inline-flex size-10 items-center justify-center rounded-md bg-tonal text-ink">
            <Icon size={24} />
          </span>
        }
        subtitle={
          <MetaLine>
            {choices.map((c) => (
              <span key={c}>{c}</span>
            ))}
            <span>
              <Interp text={t.startedAt} values={{ time: <bdi dir="ltr">{started}</bdi> }} />
            </span>
          </MetaLine>
        }
      />
      {/* 3.2: the clock in the middle of the free space, the controls in the thumb zone. */}
      <div className="flex flex-1 flex-col gap-4 px-4 pt-4 pb-4">
        {/* 3.2.0 (§12c, D73): a phone stopwatch never reaches Garmin; one quiet line for Garmin users. */}
        {garmin && (
          <p data-garmin-note="" className="flex items-start gap-2 text-caption text-ink-2">
            <WatchIcon aria-hidden size={16} className="mt-0.5 shrink-0" />
            <span>{t.garminWatchOnly}</span>
          </p>
        )}
        <div className="flex flex-1 flex-col items-center justify-center gap-2 py-6">
          <span className={cn('text-label', view.paused ? 'text-ink' : 'text-ink-2')} aria-live="polite">
            {view.paused ? t.paused : t.live}
          </span>
          <span className="sr-only">{t.elapsed}</span>
          <Stopwatch seconds={view.elapsedSec} className={cn('text-num-timer num-compressed leading-none font-bold tracking-tight', view.paused ? 'text-ink-2' : 'text-ink')} />
        </div>
        <StillGoingPrompt view={view} replace />
        <LiveControls view={view} replace />
        <Button variant="destructive" icon={<TrashIcon />} onClick={() => void discard()} className="self-center">
          {t.discard}
        </Button>
      </div>
    </>
  )
}
