/**
 * Toggle chip: THE chip of the app (filters, muscle pickers, weight steps, the
 * plates in your gym). 44 px tall (control height). One language everywhere:
 *   selected   = inverted fill (bg-primary / text-on-primary)
 *   unselected = tonal fill (bg-tonal / text-ink)
 * so selection shows as a fill change, never as a hue alone.
 *
 *   <Chip selected={on} onToggle={toggle}>Chest</Chip>
 *   <Chip role="radio" selected={v === 2.5} onToggle={…}><Num value={2.5} unit="kg" unitClassName={CHIP_UNIT} /></Chip>
 *   <Chip selected leading={<Swatch />} locked block>…</Chip>      // can't be turned off (last plate)
 *
 * A <Num> inside a chip must pass `unitClassName={CHIP_UNIT}`: Num paints its unit
 * text-ink-2, which disappears on the inverted (selected) fill.
 *
 * `ChipGroup` wraps its chips onto as many lines as they need; `scroll` keeps them on one line
 * that scrolls sideways (History's filter row, up to 10 chips at 360 px).
 * (Moved here from features/exercises/components/Chip, which re-exports it.)
 */
import { useEffect, useRef, useState, type ReactNode } from 'react'
import { select } from '@/native/haptics'
import { cn } from './cn'

/** Unit colour for a <Num> inside a chip: takes its tint from the chip's own text colour. */
export const CHIP_UNIT = 'text-current! opacity-80'

export interface ChipProps {
  selected: boolean
  onToggle: () => void
  children: ReactNode
  /** Small element before the text (e.g. a plate swatch). */
  leading?: ReactNode
  disabled?: boolean
  /** Shown and focusable, but the toggle is refused (e.g. the last plate size). */
  locked?: boolean
  /** Fill the grid cell instead of hugging the label (with tighter side padding). */
  block?: boolean
  className?: string
  /** Single-choice groups announce as radios. */
  role?: 'radio' | 'checkbox'
  'aria-label'?: string
}

export function Chip({
  selected,
  onToggle,
  children,
  leading,
  disabled,
  locked,
  block,
  className,
  role,
  'aria-label': ariaLabel,
}: ChipProps) {
  return (
    <button
      type="button"
      role={role}
      aria-checked={role ? selected : undefined}
      aria-pressed={role ? undefined : selected}
      aria-disabled={locked || undefined}
      aria-label={ariaLabel}
      disabled={disabled}
      onClick={() => {
        if (locked) return
        select()
        onToggle()
      }}
      className={cn(
        'press inline-flex h-11 max-w-full items-center justify-center gap-2 rounded-full text-label',
        'outline-offset-2 transition-colors duration-fast select-none disabled:opacity-40',
        // Grid cells are narrow (4 plates a row at 360 px): tighter side padding.
        block ? 'w-full min-w-0 px-2' : 'shrink-0 px-4',
        selected ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
        className,
      )}
    >
      {leading}
      <span className="min-w-0 truncate">{children}</span>
    </button>
  )
}

export function ChipGroup({
  label,
  children,
  single,
  scroll,
  className,
}: {
  label: string
  children: ReactNode
  single?: boolean
  /** One line that scrolls sideways (no scrollbar) instead of wrapping; an edge with more chips past it fades. */
  scroll?: boolean
  className?: string
}) {
  const ref = useRef<HTMLDivElement>(null)
  const fade = useEdgeFade(ref, !!scroll)
  return (
    <div
      ref={ref}
      role={single ? 'radiogroup' : 'group'}
      aria-label={label}
      onScroll={scroll ? fade.update : undefined}
      style={
        scroll && (fade.left || fade.right)
          ? {
              maskImage: `linear-gradient(to right, transparent 0, #000 ${fade.left ? FADE : '0px'}, #000 calc(100% - ${fade.right ? FADE : '0px'}), transparent 100%)`,
            }
          : undefined
      }
      className={cn('flex gap-2', scroll ? 'flex-nowrap overflow-x-auto [scrollbar-width:none] [&::-webkit-scrollbar]:hidden' : 'flex-wrap', className)}
    >
      {children}
    </div>
  )
}

const FADE = '2rem'

/** Which physical edges of a sideways scroller have more content past them (RTL-aware). */
function useEdgeFade(ref: React.RefObject<HTMLDivElement | null>, on: boolean) {
  const [edges, setEdges] = useState({ left: false, right: false })
  const update = () => {
    const el = ref.current
    if (!el) return
    const max = el.scrollWidth - el.clientWidth
    // RTL scrollers count scrollLeft from 0 down to −max; LTR from 0 up to max.
    const rtl = getComputedStyle(el).direction === 'rtl'
    const pos = Math.abs(el.scrollLeft)
    const fromStart = pos > 1
    const beforeEnd = max > 1 && pos < max - 1
    const next = rtl ? { left: beforeEnd, right: fromStart } : { left: fromStart, right: beforeEnd }
    setEdges((cur) => (cur.left === next.left && cur.right === next.right ? cur : next))
  }
  useEffect(() => {
    if (!on) return
    update()
    const el = ref.current
    if (!el || typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(update)
    ro.observe(el)
    return () => ro.disconnect()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [on])
  // Chips added or removed change the content width, not the box: check after every render.
  useEffect(() => {
    if (on) update()
  })
  return { ...edges, update }
}
