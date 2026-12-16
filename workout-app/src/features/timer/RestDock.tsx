/**
 * CONTRACT (owned by the timer module): the docked rest-timer bar shown at the
 * bottom of the active-workout screen. Renders nothing when no rest is running and none just ended.
 *
 *   <RestDock log={{ label, onLog }} />   // last child of the workout screen; it positions itself (fixed, bottom, z-timer, safe area)
 *
 * While visible it publishes its height as the CSS variable `--rest-dock-h` on <html>
 * (0px otherwise), so the workout screen can keep its last row clear:
 *   <div className="pb-[calc(var(--rest-dock-h,0px)+1.5rem)]">…</div>
 *
 * Layout (thumb zone): label line, then the scoreboard digits and "פחות 15 שנ׳ · עוד 30 שנ׳" + skip.
 * The label line is "Rest · Set 3 · 80 kg × 8"; when the rest moves on to another exercise its
 * name gets a line of its own (truncated) above the set line, which wraps but is never cut, so an
 * ellipsis can never land inside a number.
 * v3 (V3-WORKOUT-UX §3.11): at 0 the dock does not leave. It turns green with "▶ עכשיו · סט 3 · …"
 * and the late line "+0:42 מאז סוף המנוחה" (count-up), with "עוד 30 שנ׳" (a fresh 30 s rest) and ×.
 * With `log` (the workout screen's log bar sits right above and names the set) it is that one
 * line, the late count, "עוד 30 שנ׳" and × (3.2.0, D61).
 * It leaves when the next set is ticked (`dismissRestOver`), on ×, or 30 min after the end.
 * Tap anywhere outside the buttons to open the full-height scoreboard (pause/resume there, behind ⋯).
 * Large text (useLargeText): one compact row, digits + status + skip; the words live in the scoreboard.
 * `hidden`: the workout screen folds the dock into the keypad header while typing at large
 * text (the scoreboard and the "rest over" announcement keep working).
 * `slim`: while the keypad is open (normal text) the dock is one 48 px strip, "מנוחה · סט 3 · …",
 * the digits and skip (green when the rest is over: "עכשיו · סט 3", the late count and ×), so the
 * keypad and the row being typed both fit at 360 × 780. A tap on the strip opens the scoreboard.
 * Digits update once per second from `endsAt` and do not roll (no NumberFlow: a rolling digit
 * every second is exactly the motion design-principles §4 rules out; the tabular, compressed
 * face keeps the width steady, and a change is acknowledged by the bar jump + a haptic).
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { IconButton } from '@/ui'
import { cn } from '@/ui/cn'
import { CaretUpIcon, PlayIcon, SkipForwardIcon, XIcon } from '@/ui/icons'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'
import { resumeRest, skipRest, startRest } from './api'
import { bidiSafe } from './bidi'
import { DrainBar, WARN_SECONDS } from './DrainBar'
import { FinishFlash } from './FinishFlash'
import { AdjustButton, RestScoreboard } from './RestScoreboard'
import { timerStrings } from './strings'
import { initRestTimerSync } from './sync'
import { useFinishFlash } from './useFinishFlash'
import { useKeepAwake } from './useKeepAwake'
import { useLargeText } from './useLargeText'
import { useRestClock } from './useRestClock'
import { Overtime, RestCount } from './RestCount'

/** The green "rest is over" state stays at most this long after the end. */
export const REST_OVER_MAX_MS = 30 * 60_000

export function RestDock({
  className,
  hidden = false,
  slim = false,
  log,
  sessionId,
}: {
  className?: string
  hidden?: boolean
  /** One 48 px strip (the workout screen's keypad is open). */
  slim?: boolean
  /** The workout on screen: a rest that ended in another workout never shows as "now". */
  sessionId?: string
  /** The workout screen's one action, for the scoreboard ("✓ סט 3 בוצע"). */
  log?: { label: ReactNode; onLog: () => void } | null
}) {
  const t = useStrings(timerStrings)
  const clock = useRestClock()
  const finishedShown = useFinishFlash(clock.finishedAt)
  const compact = useLargeText()
  const [expanded, setExpanded] = useState(false)
  const dock = useRef<HTMLDivElement>(null)

  useEffect(() => {
    initRestTimerSync() // idempotent; main.tsx normally did it already
  }, [])
  useKeepAwake(clock.active)

  const finished = !clock.active && finishedShown != null
  const over = useRestOver(clock.active ? null : clock.finishedAt, clock.meta != null && (!sessionId || !clock.meta.sessionId || clock.meta.sessionId === sessionId))
  const green = !clock.active && (finished || over != null)
  const visible = (clock.active || finished || over != null) && !hidden

  // Publish the dock height for the workout screen's bottom padding.
  useLayoutEffect(() => {
    const root = document.documentElement
    const el = dock.current
    if (!visible || !el) {
      root.style.setProperty('--rest-dock-h', '0px')
      return
    }
    const apply = () => root.style.setProperty('--rest-dock-h', `${el.offsetHeight}px`)
    apply()
    const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(apply) : null
    ro?.observe(el)
    return () => {
      ro?.disconnect()
      root.style.setProperty('--rest-dock-h', '0px')
    }
  }, [visible])

  const open = useCallback(() => {
    tap()
    setExpanded(true)
  }, [])

  const meta = clock.meta
  const warn = clock.running && clock.remainingSec <= WARN_SECONDS
  const status = finished ? t.restOver : clock.paused ? t.paused : warn ? t.lastSeconds : null
  const head = status ?? t.rest
  const next = meta?.next ? bidiSafe(meta.next) : ''
  // The next set belongs to another exercise: its name goes on its own line.
  const nextExercise =
    next && meta?.label && meta.sessionExerciseId && meta.fromSessionExerciseId && meta.sessionExerciseId !== meta.fromSessionExerciseId
      ? meta.label
      : ''
  const nameLine = [head, nextExercise || (next ? '' : meta?.label)].filter(Boolean).join(' · ')

  const skip = (
    <IconButton
      size="lg"
      variant="secondary"
      label={t.skip}
      icon={<SkipForwardIcon weight="fill" />}
      className="rounded-md"
      onClick={(e) => {
        e.stopPropagation()
        tap()
        skipRest()
      }}
    />
  )
  const resume = (
    <IconButton
      size="lg"
      variant="secondary"
      label={t.resume}
      icon={<PlayIcon weight="fill" />}
      className="rounded-md"
      onClick={(e) => {
        e.stopPropagation()
        tap()
        resumeRest()
      }}
    />
  )
  // The digits are the button's visible name; the sr-only prefix says what tapping does.
  const digits = (
    <button
      type="button"
      disabled={!clock.active}
      onClick={(e) => {
        e.stopPropagation()
        open()
      }}
      className={cn(
        'flex h-14 shrink-0 items-center rounded-md text-start outline-offset-2',
        !compact && 'grow basis-auto',
        clock.paused || finished ? 'text-ink-2' : 'text-ink',
      )}
    >
      <span className="sr-only">{`${t.expand}, ${t.timeLeft} `}</span>
      <span role="timer" className="font-extrabold">
        <RestCount leftSec={clock.remainingSec} totalSec={clock.totalSec} size={compact ? 'num' : 'num-lg'} />
      </span>
    </button>
  )

  return (
    <>
      <AnimatePresence initial={false}>
        {visible && (
          <m.div
            key="rest-dock"
            ref={dock}
            role="region"
            aria-label={t.scoreboardTitle}
            initial={{ y: '100%', opacity: 0 }}
            animate={{ y: 0, opacity: 1 }}
            exit={{ y: '100%', opacity: 0, transition: exit.moderate }}
            transition={spring.moderate}
            onClick={clock.active ? open : undefined}
            data-rest-dock=""
            data-rest-over={green || undefined}
            className={cn(
              'fixed inset-x-0 bottom-0 z-timer border-t pb-safe',
              green ? 'border-go-edge bg-go text-go-ink' : 'border-line bg-surface',
              clock.active && 'cursor-pointer',
              className,
            )}
          >
            <FinishFlash at={finished ? finishedShown : null} />
            {!green && <DrainBar clock={clock} finished={finished} className="h-1" />}
            {slim ? (
              <div data-rest-slim="" className={cn('mx-auto flex max-w-xl items-center gap-2 ps-4 pe-2', green ? 'h-12' : 'h-11')}>
                {green && <PlayIcon aria-hidden size={16} weight="fill" className="shrink-0" />}
                <p className={cn('min-w-0 flex-1 truncate text-caption', green ? 'font-bold' : 'text-ink-2')}>
                  <bdi>{green ? [t.now, next || meta?.label].filter(Boolean).join(' · ') : [head, next || meta?.label].filter(Boolean).join(' · ')}</bdi>
                </p>
                <span role="timer" className={cn('shrink-0 text-[24px] leading-none font-extrabold', !green && (clock.paused || finished ? 'text-ink-2' : 'text-ink'))}>
                  {green ? <Overtime sec={over ?? 0} condensed="compressed" /> : <RestCount leftSec={clock.remainingSec} totalSec={clock.totalSec} />}
                </span>
                {(clock.active || green) && (
                  <IconButton
                    variant="ghost"
                    label={green ? t.dismiss : t.skip}
                    icon={green ? <XIcon weight="bold" /> : <SkipForwardIcon weight="fill" />}
                    className={cn('shrink-0', green && 'text-go-ink')}
                    onClick={(e) => {
                      e.stopPropagation()
                      tap()
                      skipRest()
                    }}
                  />
                )}
              </div>
            ) : green ? (
              <div className={cn('mx-auto max-w-xl px-4', log ? 'py-2' : 'pt-1 pb-3')}>
                {/* With the log bar right above ("✓ סט 3 · …", green too) the set is said once: the
                    dock keeps the late count, "עוד 30 שנ׳" and ×. */}
                {!log && (
                  <div className="flex items-center gap-2">
                    <p className="flex min-w-0 flex-1 items-center gap-1.5 text-[18px] leading-tight font-bold">
                      <PlayIcon aria-hidden size={18} weight="fill" className="shrink-0" />
                      <bdi className="min-w-0">{[t.now, next || meta?.label].filter(Boolean).join(' · ')}</bdi>
                    </p>
                    <IconButton
                      label={t.dismiss}
                      icon={<XIcon weight="bold" />}
                      className="-me-2 shrink-0 text-go-ink"
                      onClick={(e) => {
                        e.stopPropagation()
                        tap()
                        skipRest()
                      }}
                    />
                  </div>
                )}
                <div className="flex items-center gap-3">
                  <p className="flex min-w-0 flex-1 items-baseline gap-2 whitespace-nowrap" data-rest-late="">
                    <span role="timer" className="text-[26px] leading-none font-extrabold">
                      <Overtime sec={over ?? 0} condensed="compressed" />
                    </span>
                    <span className="text-[16px] font-medium">{t.sinceEnd}</span>
                  </p>
                  {meta && (
                    <AdjustButton
                      delta={30}
                      label={t.more}
                      className="border-go-ink/40 bg-transparent text-go-ink active:bg-go-ink/10"
                      onPress={() => startRest(30, meta)}
                    />
                  )}
                  {log && (
                    <IconButton
                      label={t.dismiss}
                      icon={<XIcon weight="bold" />}
                      className="-me-2 shrink-0 text-go-ink"
                      onClick={(e) => {
                        e.stopPropagation()
                        tap()
                        skipRest()
                      }}
                    />
                  )}
                </div>
              </div>
            ) : compact ? (
              <div className="mx-auto flex max-w-xl items-center gap-2 px-4 py-2">
                {digits}
                <p className={cn('min-w-0 flex-1 truncate text-caption', finished ? 'text-label text-ink' : 'text-ink-2')}>
                  {status}
                </p>
                {clock.active && clock.paused && resume}
                {clock.active && skip}
              </div>
            ) : (
              <div className="mx-auto max-w-xl px-4 pb-3 pt-2">
                <div className="flex min-h-6 items-start gap-2">
                  <div className={cn('min-w-0 flex-1 text-caption', finished ? 'text-label text-ink' : 'text-ink-2')}>
                    {next && !nextExercise ? (
                      <p>
                        {head} · <bdi className="whitespace-nowrap font-medium text-ink">{next}</bdi>
                      </p>
                    ) : (
                      <p className="truncate">
                        <bdi>{nameLine}</bdi>
                      </p>
                    )}
                    {nextExercise && (
                      <p className="font-medium text-ink">
                        <bdi>{next}</bdi>
                      </p>
                    )}
                  </div>
                  {clock.active && <CaretUpIcon aria-hidden size={16} className="mt-0.5 shrink-0 text-ink-3" />}
                  {/* v3: skip moves up here, so the digits and the two word pills share one row at 360 px. */}
                  {clock.active && (
                    <IconButton
                      variant="ghost"
                      label={t.skip}
                      icon={<SkipForwardIcon weight="fill" />}
                      className="-my-2 -me-2 shrink-0"
                      onClick={(e) => {
                        e.stopPropagation()
                        tap()
                        skipRest()
                      }}
                    />
                  )}
                </div>

                {/* Wraps the buttons onto a second line instead of clipping (large text). */}
                <div className="mt-1 flex flex-wrap items-center gap-2">
                  {digits}
                  {clock.active && !clock.paused && (
                    <span dir="ltr" className="flex items-center gap-2">
                      <AdjustButton delta={-15} label={t.less} className="px-3 text-[15px]" />
                      <AdjustButton delta={30} label={t.more} className="px-3 text-[15px]" />
                    </span>
                  )}
                  {clock.active && clock.paused && resume}
                </div>
              </div>
            )}
          </m.div>
        )}
      </AnimatePresence>

      <span className="sr-only-live" aria-live="assertive">
        {finished ? t.restOver : ''}
      </span>

      <RestScoreboard open={expanded} onOpenChange={setExpanded} clock={clock} finishedShown={finishedShown} log={log} />
    </>
  )
}

/**
 * Seconds since the rest ended while the green "rest is over" state shows (1 Hz), else null:
 * a rest ended (`finishedAt`), its meta is still held (not skipped or dismissed), under 30 min ago.
 */
function useRestOver(finishedAt: number | null, held: boolean): number | null {
  // The interval only re-renders; the count is read against the wall clock of the render (as in
  // useRestClock): a kept value is as old as the rest that just ran when a finish arrives late.
  const [, setNow] = useState(() => Date.now())
  const now = Date.now()
  const on = finishedAt != null && held && now - finishedAt < REST_OVER_MAX_MS
  useEffect(() => {
    if (finishedAt == null || !held) return
    setNow(Date.now())
    const id = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(id)
  }, [finishedAt, held])
  return on ? Math.max(0, Math.floor((now - finishedAt) / 1000)) : null
}
