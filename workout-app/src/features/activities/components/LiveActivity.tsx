/**
 * The live phone-timer activity (V3-SPEC §6.5, §10.1 row 5): the Train card and the parts the
 * stopwatch screen shares with it.
 *  - the stopwatch ("00:42:10", always LTR), running or paused;
 *  - Pause / Resume, and End (the log form, prefilled);
 *  - past the type's `maxMin`, "Still going?" with "Still going" and "End at <time>" (start + the
 *    median of the last 3 entries of the type, else 60 min). "Still going" is remembered for that
 *    activity on this phone.
 */
import { useId, useState } from 'react'
import { Link, useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { pauseActivity, resumeActivity, type LiveActivityState } from '@/core/activities'
import type { Activity } from '@/core/types'
import { fmtDate, useL, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { useNow } from '@/features/workout/hooks'
import { Interp } from '@/features/programs/components/Interp'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { PauseIcon, PlayIcon, StopCircleIcon, WarningCircleIcon } from '@/ui/icons'
import { spokenDuration } from '../format'
import { useRecentActivities } from '../hooks'
import { activityIcon } from '../icons'
import { formatStopwatch, liveView, type LiveView } from '../lib/live'
import { activityChoiceNames } from '../lib/stats'
import { setPendingEnd } from '../pending'
import { activityStrings } from '../strings'
import { useActivityName } from './ActivityRow'

/** localStorage: the live activity whose "Still going?" was answered (forma.* keys, D17). */
const STILL_GOING_KEY = 'forma.activity.stillGoing'

function readStillGoing(): string | null {
  try {
    return localStorage.getItem(STILL_GOING_KEY)
  } catch {
    return null
  }
}

function writeStillGoing(id: string) {
  try {
    localStorage.setItem(STILL_GOING_KEY, id)
  } catch {
    /* private mode: the prompt comes back next time, harmless */
  }
}

/** The live view, ticking every second (paused: the number holds still). */
export function useLiveView(live: { activity: Activity; state: LiveActivityState }): LiveView {
  const now = useNow(1000)
  const recent = useRecentActivities()
  return liveView(live.activity, live.state, now, recent ?? [])
}

export function Stopwatch({ seconds, className }: { seconds: number; className?: string }) {
  return (
    <bdi dir="ltr" className={cn('num tabular-nums', className)}>
      {formatStopwatch(seconds)}
    </bdi>
  )
}

/** Pause / Resume and End. */
export function LiveControls({ view, size = 'lg', replace }: { view: LiveView; size?: 'lg' | 'md'; replace?: boolean }) {
  const t = useStrings(activityStrings)
  const [, navigate] = useLocation()
  const id = view.activity.id
  return (
    <div className="grid grid-cols-2 gap-3">
      <Button
        variant="secondary"
        size={size}
        icon={view.paused ? <PlayIcon weight="fill" /> : <PauseIcon weight="fill" />}
        onClick={() => {
          tap()
          void (view.paused ? resumeActivity(id) : pauseActivity(id))
        }}
      >
        {view.paused ? t.resume : t.pause}
      </Button>
      <Button size={size} icon={<StopCircleIcon weight="fill" />} onClick={() => navigate(routes.activityEnd(id), { replace })}>
        {t.end}
      </Button>
    </div>
  )
}

/** "Still going?" past the type's maximum. Null when answered or not stale. */
export function StillGoingPrompt({ view, replace }: { view: LiveView; replace?: boolean }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const headingId = useId()
  const [answered, setAnswered] = useState(() => readStillGoing() === view.activity.id)
  if (!view.stale || answered) return null
  const time = fmtDate(view.suggestedEndAt, locale, { hour: '2-digit', minute: '2-digit' })
  return (
    <section role="status" aria-labelledby={headingId} className="flex flex-col gap-3 rounded-lg bg-surface p-4 ring-1 ring-line">
      <div className="flex items-start gap-2">
        <WarningCircleIcon aria-hidden size={20} className="mt-0.5 shrink-0 text-ink-2" />
        <div className="flex flex-col gap-0.5">
          <h2 id={headingId} className="text-body font-semibold text-ink">
            {t.stillGoing}
          </h2>
          <p className="text-caption text-ink-2">
            <Interp text={t.stillGoingBody} values={{ n: spokenDuration(view.maxMin * 60, locale) }} />
          </p>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-3">
        <Button
          variant="secondary"
          onClick={() => {
            writeStillGoing(view.activity.id)
            setAnswered(true)
          }}
        >
          {t.keepGoing}
        </Button>
        <Button
          onClick={() => {
            setPendingEnd(view.activity.id, view.suggestedEndAt)
            navigate(routes.activityEnd(view.activity.id), { replace })
          }}
        >
          <Interp text={t.endAt} values={{ time: <bdi dir="ltr">{time}</bdi> }} />
        </Button>
      </div>
    </section>
  )
}

/** The Train card: icon, name, state, stopwatch; tap opens the stopwatch screen. */
export function LiveActivityCard({ live }: { live: { activity: Activity; state: LiveActivityState } }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const view = useLiveView(live)
  const name = useActivityName()(live.activity)
  const choices = activityChoiceNames(live.activity, locale)
  const Icon = activityIcon(live.activity)
  return (
    <section aria-label={t.openLive(name)} className="flex flex-col gap-3 rounded-lg bg-surface p-4 ring-1 ring-line">
      <Link
        href={routes.activityLive}
        aria-label={t.openLiveLabel(name)}
        className="press -m-2 flex items-center gap-3 rounded-md p-2 outline-offset-2 active:bg-press"
      >
        <span aria-hidden className="inline-flex size-10 shrink-0 items-center justify-center rounded-md bg-tonal text-ink">
          <Icon size={22} />
        </span>
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="truncate text-body font-semibold text-ink">
            <bdi dir="auto">{[name, ...choices].join(' · ')}</bdi>
          </span>
          <span className="text-caption text-ink-2">{view.paused ? t.paused : t.live}</span>
        </span>
        <Stopwatch seconds={view.elapsedSec} className={cn('text-num', view.paused ? 'text-ink-2' : 'text-ink')} />
      </Link>
      <StillGoingPrompt view={view} />
      <LiveControls view={view} size="md" />
    </section>
  )
}
