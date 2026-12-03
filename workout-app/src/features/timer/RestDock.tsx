/**
 * CONTRACT (owned by the timer module): the docked rest-timer bar shown at the
 * bottom of the active-workout screen. Renders nothing when no rest is running
 * (except for ~2.6 s after a rest ends: the chalk flash and "Rest over").
 *
 *   <RestDock />   // last child of the workout screen; it positions itself (fixed, bottom, z-timer, safe area)
 *
 * While visible it publishes its height as the CSS variable `--rest-dock-h` on <html>
 * (0px otherwise), so the workout screen can keep its last row clear:
 *   <div className="pb-[calc(var(--rest-dock-h,0px)+1.5rem)]">…</div>
 *
 * Layout (thumb zone): label line, then the scoreboard digits and −15 / +15 / skip (56 px).
 * The label line is "Rest · Set 3 · 80 kg × 8"; when the rest moves on to another exercise its
 * name gets a line of its own (truncated) above the set line, which wraps but is never cut, so an
 * ellipsis can never land inside a number.
 * Tap anywhere outside the buttons to open the full-height scoreboard (pause/resume there).
 * Large text (useLargeText): one compact row, digits + status + skip; ±15 live in the scoreboard.
 * `hidden`: the workout screen folds the dock into the keypad header while typing at large
 * text (the scoreboard and the "rest over" announcement keep working).
 * Digits update once per second from `endsAt` and do not roll (no NumberFlow: a rolling digit
 * every second is exactly the motion design-principles §4 rules out; the tabular, compressed
 * face keeps the width steady, and ±15 is acknowledged by the bar jump + a haptic).
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Duration, IconButton } from '@/ui'
import { cn } from '@/ui/cn'
import { CaretUpIcon, PlayIcon, SkipForwardIcon } from '@/ui/icons'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'
import { resumeRest, skipRest } from './api'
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

export function RestDock({ className, hidden = false }: { className?: string; hidden?: boolean }) {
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
  const visible = (clock.active || finished) && !hidden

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
        <Duration seconds={clock.remainingSec} size={compact ? 'num' : 'num-lg'} condensed="compressed" />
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
            className={cn(
              'fixed inset-x-0 bottom-0 z-timer border-t border-line bg-surface pb-safe',
              clock.active && 'cursor-pointer',
              className,
            )}
          >
            <FinishFlash at={finished ? finishedShown : null} />
            <DrainBar clock={clock} finished={finished} className="h-1" />
            {compact ? (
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
                </div>

                {/* Wraps the buttons onto a second line instead of clipping (narrow screens). */}
                <div className="mt-1 flex flex-wrap items-center gap-2">
                  {digits}
                  {clock.active && !clock.paused && (
                    <>
                      <AdjustButton delta={-15} label={t.minus15} />
                      <AdjustButton delta={15} label={t.plus15} />
                      {skip}
                    </>
                  )}
                  {clock.active && clock.paused && (
                    <>
                      {resume}
                      {skip}
                    </>
                  )}
                </div>
              </div>
            )}
          </m.div>
        )}
      </AnimatePresence>

      <span className="sr-only-live" aria-live="assertive">
        {finished ? t.restOver : ''}
      </span>

      <RestScoreboard open={expanded} onOpenChange={setExpanded} clock={clock} finishedShown={finishedShown} />
    </>
  )
}
