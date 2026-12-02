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
 * Tap anywhere outside the buttons to open the full-height scoreboard (pause/resume there).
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
import { DrainBar } from './DrainBar'
import { FinishFlash } from './FinishFlash'
import { AdjustButton, RestScoreboard } from './RestScoreboard'
import { timerStrings } from './strings'
import { initRestTimerSync } from './sync'
import { useFinishFlash } from './useFinishFlash'
import { useKeepAwake } from './useKeepAwake'
import { useRestClock } from './useRestClock'

export function RestDock({ className }: { className?: string }) {
  const t = useStrings(timerStrings)
  const clock = useRestClock()
  const finishedShown = useFinishFlash(clock.finishedAt)
  const [expanded, setExpanded] = useState(false)
  const dock = useRef<HTMLDivElement>(null)

  useEffect(() => {
    initRestTimerSync() // idempotent; main.tsx normally did it already
  }, [])
  useKeepAwake(clock.active)

  const finished = !clock.active && finishedShown != null
  const visible = clock.active || finished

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
  const label = [finished ? t.restOver : clock.paused ? t.paused : t.rest, bidiSafe(meta?.next || meta?.label || '')]
    .filter(Boolean)
    .join(' · ')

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
            <div className="mx-auto max-w-xl px-4 pb-3 pt-2">

              <div className="flex min-h-6 items-center gap-2">
                <p className={cn('min-w-0 flex-1 truncate text-caption', finished ? 'text-label text-ink' : 'text-ink-2')}>
                  <bdi>{label}</bdi>
                </p>
                {clock.active && <CaretUpIcon aria-hidden size={16} className="shrink-0 text-ink-3" />}
              </div>

              {/* Wraps the buttons onto a second line instead of clipping (narrow screens, 200 % text). */}
              <div className="mt-1 flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  disabled={!clock.active}
                  aria-label={`${t.expand}, ${t.timeLeft}`}
                  onClick={(e) => {
                    e.stopPropagation()
                    open()
                  }}
                  className={cn(
                    'flex h-14 shrink-0 grow basis-auto items-center rounded-md text-start outline-offset-2',
                    clock.paused || finished ? 'text-ink-2' : 'text-ink',
                  )}
                >
                  <span role="timer" className="font-extrabold">
                    <Duration seconds={clock.remainingSec} size="num-lg" condensed="compressed" />
                  </span>
                </button>

                {clock.active && !clock.paused && (
                  <>
                    <AdjustButton delta={-15} label={t.minus15} />
                    <AdjustButton delta={15} label={t.plus15} />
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
                  </>
                )}
                {clock.active && clock.paused && (
                  <>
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
                  </>
                )}
              </div>
            </div>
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
