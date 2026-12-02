/**
 * ActiveWorkoutBar — docked above the tab bar while a workout is in progress
 * (resume + rest countdown). Owned by the workout module.
 *
 * Contract:
 *  - Render null when there is no active session.
 *  - Height 56 (one row), full width, bg-surface with a top hairline (border-t border-line).
 *  - It sits inside AppShell's fixed bottom container; AppShell measures it, so
 *    `pb-shell` on pages and the toast/sheet offsets stay correct automatically.
 *  - Not shown on /workout (AppShell hides the whole bottom bar there).
 *
 * Row: [A] Workout A · 23:14 ……… ⏱ 1:23 ˄   — the whole row returns to /workout.
 * A running hold stopwatch (timed set) shows instead of the rest, counting up ("⏱ 42 sec"),
 * so leaving the logging screen mid-plank visibly keeps the hold going.
 */
import { Link } from 'wouter'
import type { Session } from '@/core/types'
import { useRestClock } from '@/features/timer/api'
import { useNow, useWorkoutIndex } from '@/features/workout/hooks'
import { heldSeconds, useStopwatch } from '@/features/workout/stopwatch'
import { workoutStrings } from '@/features/workout/strings'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { CaretUpIcon, TimerIcon } from '@/ui/icons'
import { useActiveSession } from './hooks'
import { routes } from './routes'

export function ActiveWorkoutBar() {
  const session = useActiveSession()
  if (!session) return null
  return <Bar session={session} />
}

function Bar({ session }: { session: Session }) {
  const t = useStrings(workoutStrings)
  const c = useStrings(common)
  const index = useWorkoutIndex(session)
  const now = useNow(1000)
  const rest = useRestClock()
  const sw = useStopwatch((s) => s.running)
  const hold = sw && sw.sessionId === session.id ? Math.max(0, Math.floor((now - sw.startedAt) / 1000)) : null
  const title = t.workoutTitle(session.title)
  const elapsed = (now - session.startedAt) / 1000

  return (
    <Link
      href={routes.workout}
      aria-label={`${t.keepLogging}: ${title}`}
      className="flex h-14 w-full items-center gap-3 border-t border-line bg-surface px-4 outline-offset-[-2px] active:bg-press"
    >
      <DayTag index={index} label={session.title} />
      <span className="flex min-w-0 flex-1 items-baseline gap-1.5 text-label text-ink">
        <span className="truncate">{title}</span>
        <span aria-hidden className="text-ink-3">
          ·
        </span>
        <Duration seconds={elapsed} className="font-normal text-ink-2" />
      </span>
      {hold != null ? (
        <span
          className="inline-flex shrink-0 items-center gap-1.5 text-label text-ink"
          role="timer"
          aria-label={`${t.stopwatchRunning} ${heldSeconds(sw!.startedAt, now)} ${c.sec}`}
        >
          <TimerIcon size={18} aria-hidden className="text-ink-2" />
          <Num value={hold} unit={c.sec} condensed className="text-title font-bold" />
        </span>
      ) : rest.active && (
        <span className="inline-flex shrink-0 items-center gap-1.5 text-label text-ink" role="timer" aria-label={t.restLabel}>
          <TimerIcon size={18} aria-hidden className="text-ink-2" />
          <Duration seconds={rest.remainingSec} condensed className="text-title font-bold" />
        </span>
      )}
      <CaretUpIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
    </Link>
  )
}
