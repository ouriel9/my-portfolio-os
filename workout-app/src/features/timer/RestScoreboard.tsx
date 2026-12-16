/**
 * Expanded rest timer: a full-height sheet with the scoreboard countdown (the one fluid size,
 * `text-num-timer`) and the rest bar; the controls are pinned in the footer (thumb zone,
 * always on screen, also at 200 % text). v3 (V3-WORKOUT-UX §3.11): "פחות 15 שנ׳ · עוד 30 שנ׳ · ⋯",
 * then the one action "✓ סט 3 בוצע" (`log`, from the workout screen); pause / resume and skip
 * live behind ⋯. Without `log` the skip button takes the action's place.
 * Closes itself shortly after the rest ends (after the flash) or when it is skipped.
 */
import { useEffect, useState, type ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Button, IconButton, Sheet } from '@/ui'
import { cn } from '@/ui/cn'
import { CheckIcon, DotsThreeIcon, PauseIcon, PlayIcon, SkipForwardIcon } from '@/ui/icons'
import { adjustRest, pauseRest, resumeRest, skipRest } from './api'
import { bidiSafe } from './bidi'
import { DrainBar, WARN_SECONDS } from './DrainBar'
import { FinishFlash } from './FinishFlash'
import { timerStrings } from './strings'
import { useLargeText } from './useLargeText'
import type { RestClock } from './useRestClock'
import { RestCount } from './RestCount'

export interface RestScoreboardProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  clock: RestClock
  /** finishedAt of a fresh finish being shown (flash + "rest over"), else null. */
  finishedShown: number | null
  /** The workout screen's one action: ticks the next set ("✓ סט 3 בוצע"). */
  log?: { label: ReactNode; onLog: () => void } | null
}

export function RestScoreboard({ open, onOpenChange, clock, finishedShown, log }: RestScoreboardProps) {
  const t = useStrings(timerStrings)
  const [more, setMore] = useState(false)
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
          {/* The words wrap onto a second line instead of clipping at large text. */}
          <div className={cn('flex flex-wrap items-center justify-center', large ? 'gap-[12px]' : 'gap-3')}>
            {/* Time words keep their order in both languages: less on the left (D5). */}
            <span dir="ltr" className="flex items-center gap-3">
              <AdjustButton delta={-15} label={t.less} disabled={!clock.active} />
              <AdjustButton delta={30} label={t.more} disabled={!clock.active} />
            </span>
            <IconButton
              size="lg"
              variant="secondary"
              label={t.moreActions}
              aria-expanded={more}
              className="rounded-full"
              icon={<DotsThreeIcon weight="bold" />}
              onClick={() => setMore((v) => !v)}
            />
          </div>
          {more && (
            <div className="grid grid-cols-2 gap-3" data-rest-more="">
              <Button
                variant="secondary"
                size="lg"
                block
                disabled={!clock.active}
                icon={clock.paused ? <PlayIcon weight="fill" /> : <PauseIcon weight="fill" />}
                onClick={() => {
                  tap()
                  if (clock.paused) resumeRest()
                  else pauseRest()
                }}
              >
                {clock.paused ? t.resumeShort : t.pauseShort}
              </Button>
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
                {t.skipShort}
              </Button>
            </div>
          )}
          {log ? (
            <Button
              size="lg"
              block
              icon={<CheckIcon weight="bold" />}
              className="min-h-16 text-[20px]"
              data-scoreboard-log=""
              onClick={() => {
                onOpenChange(false)
                log.onLog()
              }}
            >
              {log.label}
            </Button>
          ) : (
            !more && (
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
            )
          )}
        </div>
      }
    >
      {/* Large text: the fluid timer size has a 5 rem floor, so it steps down to num-lg and the
          spacing tightens; the countdown stays visible between the pinned header and footer. */}
      <div className={cn('relative flex flex-1 flex-col justify-center', large ? 'gap-2 py-2' : 'gap-6 py-6')}>
        <FinishFlash at={finishedShown} className="-inset-x-4 rounded-md" />
        <div className={cn('flex flex-col items-center', large ? 'gap-1' : 'gap-3')}>
          <div role="timer" aria-label={t.timeLeft} className={cn('font-extrabold leading-none', clock.paused ? 'text-ink-2' : 'text-ink')}>
            <RestCount leftSec={clock.remainingSec} totalSec={clock.totalSec} size={large ? 'num-lg' : 'timer'} totalBelow />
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

/**
 * "פחות 15 שנ׳" / "עוד 30 שנ׳": a 48 px pill with words (v3: no signed number in Hebrew; the same
 * words as the workout screen). `label` is the visible text and so the accessible name.
 */
export function AdjustButton({
  delta,
  label,
  disabled,
  className,
  onPress,
}: {
  delta: number
  label: string
  disabled?: boolean
  className?: string
  /** Instead of adjusting the running rest (the dock's "rest is over" state starts a fresh one). */
  onPress?: () => void
}) {
  return (
    <button
      type="button"
      disabled={disabled}
      data-rest-adjust={delta}
      onClick={(e) => {
        e.stopPropagation()
        tap()
        if (onPress) onPress()
        else adjustRest(delta)
      }}
      className={cn(
        'press inline-flex h-12 min-w-[44px] shrink-0 items-center justify-center rounded-full border border-line bg-tonal px-4 text-[16px] font-semibold whitespace-nowrap text-ink active:bg-press disabled:opacity-40',
        className,
      )}
    >
      {label}
    </button>
  )
}
