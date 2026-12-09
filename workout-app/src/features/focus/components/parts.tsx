/**
 * Small building blocks of the focus main screen: top bar, segmented progress, set dots, the
 * auto-fitting exercise name, the rest bar, the undo chip and the big tap target.
 */
import { useEffect, useLayoutEffect, useRef, useState, type CSSProperties, type ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { tap as tapHaptic } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { IconButton } from '@/ui/IconButton'
import { ArrowCounterClockwiseIcon, CaretDownIcon, CaretUpIcon, DirIcon, DotsThreeIcon } from '@/ui/icons'
import { AnimatePresence, exit, m, spring, useReducedMotion } from '@/ui/motion'
import { Num } from '@/ui/Num'
import { tpl, tplText } from '@/features/workout/tpl'
import { useNow } from '@/features/workout/hooks'
import type { FocusProgress } from '../machine'
import { focusStrings } from '../strings'
import type { Segment, SetDot } from '../view'

/* ───────────────────────── Top bar ───────────────────────── */

export function TopBar({
  startedAt,
  progress,
  segments,
  onMinimise,
  onMenu,
}: {
  startedAt: number
  progress: FocusProgress
  segments: Segment[]
  onMinimise: () => void
  onMenu: () => void
}) {
  const t = useStrings(focusStrings)
  const now = useNow(1000)
  const pos = `${progress.exerciseNo}/${progress.exerciseCount}`
  const count = `${progress.setsDone}/${progress.setsTotal}`
  const label = `${t.progress}: ${tplText(t.exerciseOf, { pos })}, ${tplText(t.setsOf, { count })}`
  return (
    <header className="relative z-10 flex flex-col gap-2 px-2 pt-1">
      <div className="flex h-12 items-center gap-1">
        <IconButton label={t.minimise} icon={<CaretDownIcon weight="bold" />} onClick={onMinimise} />
        <div className="flex min-w-0 flex-1 flex-col items-center leading-tight">
          <span role="timer" aria-label={t.elapsed} className="text-label text-ink">
            <Duration seconds={(now - startedAt) / 1000} />
          </span>
          <span className="truncate text-caption text-ink-2" aria-hidden>
            {tpl(t.exerciseOf, { pos: <Num value={pos} /> })}
            {' · '}
            {tpl(t.setsOf, { count: <Num value={count} /> })}
          </span>
        </div>
        <IconButton label={t.more} icon={<DotsThreeIcon weight="bold" />} onClick={onMenu} />
      </div>
      <ProgressSegments segments={segments} label={label} />
    </header>
  )
}

/** One thin segment per exercise (in reading order), filled by its logged sets; a skipped exercise is a hairline. */
export function ProgressSegments({ segments, label }: { segments: Segment[]; label: string }) {
  const done = segments.reduce((n, s) => n + s.done, 0)
  const total = segments.reduce((n, s) => n + s.total, 0)
  return (
    <div
      role="progressbar"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={total}
      aria-valuenow={done}
      className="flex h-1 gap-1 px-2"
    >
      {segments.map((s, i) =>
        s.total === 0 ? (
          <span key={i} data-skipped="" className="h-px min-w-0 flex-1 self-center bg-ink/25" />
        ) : (
          <span
            key={i}
            className={cn('relative h-full min-w-0 flex-1 overflow-hidden rounded-full', s.current ? 'bg-ink/30' : 'bg-ink/15')}
          >
            <span
              className="absolute inset-y-0 start-0 rounded-full bg-ink transition-[width] duration-moderate"
              style={{ width: `${(s.done / s.total) * 100}%` }}
            />
          </span>
        ),
      )}
    </div>
  )
}

/* ───────────────────────── Set dots ───────────────────────── */

export function SetDots({ dots }: { dots: SetDot[] }) {
  return (
    <span aria-hidden className="flex flex-wrap items-center gap-1.5">
      {dots.map((d) => (
        <span
          key={d.setId}
          data-dot={d.status}
          className={cn(
            'shrink-0 rounded-full transition-colors duration-moderate',
            d.warmup ? 'size-1.5' : 'size-2.5',
            d.status === 'done' && 'bg-ink',
            d.status === 'open' && 'bg-ink/25',
            d.status === 'skipped' && 'border border-ink-3 bg-transparent',
            d.status === 'current' && 'bg-transparent ring-2 ring-ink ring-inset',
          )}
        />
      ))}
    </span>
  )
}

/* ───────────────────────── Exercise name (auto-fit, max 2 lines) ───────────────────────── */

const NAME_SIZES = ['2rem', '1.75rem', '1.5rem', '1.3125rem'] as const

export function ExerciseName({ name, className, id }: { name: string; className?: string; id?: string }) {
  const ref = useRef<HTMLHeadingElement>(null)
  const [step, setStep] = useState(0)
  const [width, setWidth] = useState(0)
  useLayoutEffect(() => setStep(0), [name, width])
  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    const lh = parseFloat(getComputedStyle(el).lineHeight) || 0
    // Clamped to two lines: a hidden third line adds a whole line height to scrollHeight. Glyphs
    // that only overhang the line box (2–3 px at leading 1.15) do not count.
    if (lh && el.scrollHeight - el.clientHeight > lh * 0.5 && step < NAME_SIZES.length - 1) setStep((s) => s + 1)
  }, [step, name, width])
  useEffect(() => {
    const el = ref.current
    if (!el || typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(([e]) => setWidth(Math.round(e.contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  return (
    <h1
      ref={ref}
      id={id}
      style={{ fontSize: NAME_SIZES[step] }}
      className={cn('line-clamp-2 font-condensed leading-[1.15] font-bold text-ink [overflow-wrap:anywhere]', className)}
    >
      {name}
    </h1>
  )
}

/* ───────────────────────── Rest bar ───────────────────────── */

/**
 * Remaining share of the rest. TIME: anchored to the physical left in both languages and never
 * mirrored (design-principles D5, like the rest dock). Steps once per second with a 1 s linear
 * transition (none with reduced motion).
 */
export function RestBar({ fraction, className }: { fraction: number; className?: string }) {
  const reduced = useReducedMotion()
  return (
    <div dir="ltr" aria-hidden className={cn('relative h-1.5 shrink-0 overflow-hidden rounded-full bg-ink/15', className)}>
      <div
        className="absolute inset-0 origin-left bg-ink"
        style={{ transform: `scaleX(${fraction})`, transition: reduced ? 'none' : 'transform 1s linear' }}
      />
    </div>
  )
}

/* ───────────────────────── Undo chip ───────────────────────── */

/**
 * One tap undoes the last step (spec §5: always one tap away). It stays until the next step
 * replaces it or an undo clears it; no timeout. It sits in the bottom row, so it never covers
 * content. `text` names the step; empty (a step from before a reload) = the plain "Undo".
 */
export function UndoChip({ id, text, onUndo }: { id: number | null; text: string; onUndo: () => void }) {
  const t = useStrings(focusStrings)
  return (
    <AnimatePresence initial={false} mode="popLayout">
      {id != null && (
        <m.button
          key={id}
          type="button"
          onClick={() => {
            tapHaptic()
            onUndo()
          }}
          aria-label={text ? t.undoA11y(text) : t.undoLast}
          initial={{ opacity: 0, y: 6 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, transition: exit.fast }}
          transition={spring.moderate}
          className="press inline-flex h-11 min-w-0 max-w-full items-center gap-2 rounded-full border border-line bg-raised ps-3 pe-4 text-label text-ink active:bg-press"
        >
          <DirIcon icon={ArrowCounterClockwiseIcon} size={20} weight="bold" aria-hidden className="shrink-0" />
          <span className="shrink-0">{t.undo}</span>
          {text && (
            <>
              <span aria-hidden className="text-ink-3">
                ·
              </span>
              <span className="min-w-0 truncate font-normal text-ink-2">{text}</span>
            </>
          )}
        </m.button>
      )}
    </AnimatePresence>
  )
}

/* ───────────────────────── Details handle ───────────────────────── */

/** "^ Details" (`compact`: the caret alone, 44 px, for large text on a narrow phone). */
export function DetailsHandle({ onOpen, compact }: { onOpen: () => void; compact?: boolean }) {
  const t = useStrings(focusStrings)
  return (
    <button
      type="button"
      onClick={onOpen}
      aria-label={t.openDetails}
      className={cn(
        'press inline-flex h-11 shrink-0 items-center gap-1.5 rounded-full text-label text-ink-2 active:bg-press',
        compact ? 'w-11 justify-center' : 'px-3',
      )}
    >
      <CaretUpIcon size={18} weight="bold" aria-hidden />
      {!compact && t.details}
    </button>
  )
}

/* ───────────────────────── The tap target ───────────────────────── */

export function MainButton({
  label,
  sub,
  onPress,
  emphasis,
  disabled,
  className,
  style,
}: {
  label: ReactNode
  sub?: ReactNode
  onPress: () => void
  /** Rest over: the accent fill ("ready"). */
  emphasis?: boolean
  disabled?: boolean
  className?: string
  style?: CSSProperties
}) {
  return (
    <button
      type="button"
      disabled={disabled}
      data-focus-main=""
      style={style}
      onClick={() => {
        tapHaptic()
        onPress()
      }}
      className={cn(
        'flex w-full select-none flex-col items-center justify-center gap-1 rounded-lg px-6 text-center outline-offset-4',
        'transition-[transform,opacity,background-color,color] duration-fast ease-spring active:opacity-85 motion-safe:active:scale-[0.98]',
        'disabled:opacity-40',
        emphasis ? 'bg-day-b text-on-day-b' : 'bg-primary text-on-primary',
        className,
      )}
    >
      <span className="text-[1.75rem] leading-tight font-bold [overflow-wrap:anywhere]">{label}</span>
      {sub && <span className="line-clamp-1 max-w-full text-body font-medium opacity-80">{sub}</span>}
    </button>
  )
}
