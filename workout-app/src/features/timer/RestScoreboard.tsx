/**
 * Expanded rest timer: a full-height sheet with the scoreboard countdown (the one fluid size,
 * `text-num-timer`) and the draining bar; the controls are pinned in the footer (thumb zone,
 * always on screen, also at 200 % text): −15 · pause/resume · +15, then "skip rest".
 * Closes itself shortly after the rest ends (after the flash) or when it is skipped.
 */
import { useEffect } from 'react'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Button, Duration, IconButton, Num, Sheet } from '@/ui'
import { cn } from '@/ui/cn'
import { PauseIcon, PlayIcon, SkipForwardIcon } from '@/ui/icons'
import { AnimatePresence, iconSwap, m } from '@/ui/motion'
import { adjustRest, pauseRest, resumeRest, skipRest } from './api'
import { bidiSafe } from './bidi'
import { DrainBar, WARN_SECONDS } from './DrainBar'
import { FinishFlash } from './FinishFlash'
import { timerStrings } from './strings'
import { useLargeText } from './useLargeText'
import type { RestClock } from './useRestClock'

export interface RestScoreboardProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  clock: RestClock
  /** finishedAt of a fresh finish being shown (flash + "rest over"), else null. */
  finishedShown: number | null
}

export function RestScoreboard({ open, onOpenChange, clock, finishedShown }: RestScoreboardProps) {
  const t = useStrings(timerStrings)
  const large = useLargeText()
  const finished = !clock.active && finishedShown != null
  const meta = clock.meta

  // Nothing left to show: close (skip, or the finish hold ended).
  useEffect(() => {
    if (open && !clock.active && finishedShown == null) onOpenChange(false)
  }, [open, clock.active, finishedShown, onOpenChange])

  const title = meta?.label ? t.restWith(meta.label) : t.rest
  const warn = clock.running && clock.remainingSec <= WARN_SECONDS
  const status = finished ? t.restOver : clock.paused ? t.paused : warn ? t.lastSeconds : null

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={<span className="line-clamp-2">{title}</span>}
      description={meta?.next ? <bdi>{bidiSafe(meta.next)}</bdi> : undefined}
      fullHeight
      contentClassName="flex flex-col"
      footer={
        <div className="flex flex-col gap-3">
          {/* −15 / +15 may shrink (to 44 px) so the row never clips at large text. */}
          <div className={cn('flex items-center justify-center', large ? 'gap-[12px]' : 'gap-6')}>
            <AdjustButton delta={-15} label={t.minus15} disabled={!clock.active} />
            <IconButton
              size="lg"
              variant="primary"
              disabled={!clock.active}
              label={clock.paused ? t.resume : t.pause}
              onClick={() => {
                tap()
                if (clock.paused) resumeRest()
                else pauseRest()
              }}
              icon={
                <AnimatePresence initial={false} mode="popLayout">
                  <m.span key={clock.paused ? 'play' : 'pause'} {...iconSwap} className="grid place-items-center">
                    {clock.paused ? <PlayIcon weight="fill" /> : <PauseIcon weight="fill" />}
                  </m.span>
                </AnimatePresence>
              }
            />
            <AdjustButton delta={15} label={t.plus15} disabled={!clock.active} />
          </div>
          <Button
            variant="secondary"
            size="lg"
            block
            disabled={!clock.active}
            icon={<SkipForwardIcon weight="bold" />}
            onClick={() => {
              tap()
              skipRest()
            }}
          >
            {t.skip}
          </Button>
        </div>
      }
    >
      {/* Large text: the fluid timer size has a 5 rem floor, so it steps down to num-lg and the
          spacing tightens; the countdown stays visible between the pinned header and footer. */}
      <div className={cn('relative flex flex-1 flex-col justify-center', large ? 'gap-2 py-2' : 'gap-6 py-6')}>
        <FinishFlash at={finishedShown} className="-inset-x-4 rounded-md" />
        <div className={cn('flex flex-col items-center', large ? 'gap-1' : 'gap-3')}>
          <div role="timer" aria-label={t.timeLeft} className={cn('font-extrabold leading-none', clock.paused ? 'text-ink-2' : 'text-ink')}>
            <Duration seconds={clock.remainingSec} size={large ? 'num-lg' : 'timer'} condensed="compressed" />
          </div>
          <p
            className={cn('text-body', large ? (status ? '' : 'sr-only') : 'min-h-6', finished || warn ? 'text-ink' : 'text-ink-2')}
            aria-live="polite"
          >
            {status}
          </p>
        </div>
        <DrainBar clock={clock} finished={finished} className="h-2 rounded-full" />
      </div>
    </Sheet>
  )
}

/** −15 / +15: 56 px, tabular signed number (never mirrored: "−15" stays "−15" in Hebrew). */
export function AdjustButton({
  delta,
  label,
  disabled,
  className,
}: {
  delta: number
  label: string
  disabled?: boolean
  className?: string
}) {
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      disabled={disabled}
      onClick={(e) => {
        e.stopPropagation()
        tap()
        adjustRest(delta)
      }}
      className={cn(
        'press grid h-14 w-14 min-w-[44px] shrink place-items-center rounded-md bg-tonal text-label text-ink active:bg-press disabled:opacity-40',
        className,
      )}
    >
      <Num value={delta} sign condensed className="text-title font-bold" />
    </button>
  )
}
