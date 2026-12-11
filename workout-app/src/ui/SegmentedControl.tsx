/**
 * SegmentedControl — one choice out of 2–5 (A/B/C switcher, kg/lb, chart metric, range).
 * Base UI ToggleGroup + a sliding pill (motion layoutId, moderate spring). RTL-correct:
 * segments follow the reading direction, arrow keys follow DirectionProvider.
 *
 *   <SegmentedControl
 *     label="יחידות"
 *     value={units}
 *     onValueChange={setUnits}
 *     options={[{ value: 'kg', label: 'ק״ג' }, { value: 'lb', label: 'ליב׳' }]}
 *   />
 *
 * Selection changes colour only (no weight change → no reflow, T8). For more than
 * 5 options, or long labels, use a Sheet with a ListGroup instead.
 *
 * Large text (`adaptive`, default on): while every label fits an equal share of
 * the width it is the plain control. When one does not but all of them fit side by
 * side (one long word, "Technique"), each segment gets its natural width plus an
 * equal share of the room left. When even that does not fit (200 % text) but every
 * label's longest word fits an equal share, the segments keep equal shares and the
 * labels wrap onto more lines ("Fixed / days"), the row growing taller. Only when a
 * single word is too wide for that (long words at 320 px) do segments keep their
 * natural width and the row scrolls sideways inside itself, with the selected
 * segment kept in view. Labels are never cut to "ט…" and the page never scrolls
 * horizontally. The decision uses each label's own one-line and longest-word widths,
 * so it is the same in every layout and cannot flip back and forth.
 */
import { useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from 'react'
import { Toggle } from '@base-ui/react/toggle'
import { ToggleGroup } from '@base-ui/react/toggle-group'
import { select } from '@/native/haptics'
import { cn } from './cn'
import { LayoutGroup, m, spring, useReducedMotion } from './motion'

export interface SegmentOption<V extends string = string> {
  value: V
  label: ReactNode
  /** Optional icon shown before the label (or alone, then `ariaLabel` is required). */
  icon?: ReactNode
  ariaLabel?: string
  disabled?: boolean
}

export interface SegmentedControlProps<V extends string = string> {
  value: V
  onValueChange: (value: V) => void
  options: SegmentOption<V>[]
  /** Accessible name of the group. */
  label: string
  /** md = 44 (default), lg = 56 (logging path). */
  size?: 'md' | 'lg'
  /** Stretch to the container width (default true). */
  block?: boolean
  disabled?: boolean
  /** Scroll sideways instead of truncating when labels do not fit (default true). */
  adaptive?: boolean
  className?: string
}

export function SegmentedControl<V extends string = string>({
  value,
  onValueChange,
  options,
  label,
  size = 'md',
  block = true,
  disabled,
  adaptive = true,
  className,
}: SegmentedControlProps<V>) {
  const id = useId()
  const ref = useRef<HTMLDivElement>(null)
  const labelsKey = options.map((o) => (typeof o.label === 'string' ? o.label : o.value)).join('|')
  const fit = useFit(ref, adaptive, labelsKey, value)
  const scroll = fit === 'scroll'
  const wrapped = fit === 'wrap'
  return (
    <div
      ref={ref}
      data-scroll={scroll || undefined}
      data-base-ui-swipe-ignore={scroll ? 'x' : undefined}
      className={cn(
        'min-w-0',
        block ? 'w-full' : 'w-fit max-w-full',
        scroll && 'overflow-x-auto overscroll-x-contain [scrollbar-width:none] [&::-webkit-scrollbar]:hidden',
        className,
      )}
    >
      <LayoutGroup id={id}>
        <ToggleGroup
          aria-label={label}
          value={[value]}
          disabled={disabled}
          onValueChange={(group) => {
            const next = group[0] as V | undefined
            if (next && next !== value) {
              select()
              onValueChange(next)
            }
          }}
          className={cn(
            'grid grid-flow-col rounded-lg bg-sunk',
            scroll ? 'w-max auto-cols-auto' : cn(fit === 'content' ? 'auto-cols-auto' : 'auto-cols-fr', block || wrapped ? 'w-full' : 'w-fit'),
            disabled && 'opacity-40',
          )}
        >
          {options.map((o) => {
            const selected = o.value === value
            return (
              <Toggle
                key={o.value}
                value={o.value}
                disabled={o.disabled}
                aria-label={o.ariaLabel}
                className={cn(
                  'relative flex min-w-0 items-center justify-center gap-1.5 rounded-lg px-2.5 outline-offset-[-2px]',
                  'text-label transition-colors duration-fast select-none',
                  'data-disabled:opacity-40',
                  // Wrapped labels: at least the usual height, taller as the lines need.
                  wrapped ? cn('py-1.5', size === 'md' ? 'min-h-11' : 'min-h-14') : size === 'md' ? 'h-11' : 'h-14',
                  selected ? 'text-ink' : 'text-ink-2 active:text-ink',
                )}
              >
                {selected && (
                  <m.span
                    layoutId="segment-pill"
                    transition={spring.moderate}
                    aria-hidden
                    className="absolute inset-1 rounded-md bg-pill light:ring-1 light:ring-line"
                  />
                )}
                {o.icon && <span className="relative inline-flex [&_svg]:size-5">{o.icon}</span>}
                {o.label != null && (
                  <span
                    data-segment-label=""
                    className={cn('relative', scroll ? 'whitespace-nowrap' : wrapped ? 'text-center leading-tight text-balance' : 'truncate')}
                  >
                    {o.label}
                  </span>
                )}
              </Toggle>
            )
          })}
        </ToggleGroup>
      </LayoutGroup>
    </div>
  )
}

/**
 * How the segments share the row: `equal` while the widest label × segment count fits;
 * `content` (natural widths, the rest shared out) while the labels side by side fit;
 * `wrap` (equal shares, labels on several lines) while the widest single word × segment count
 * fits; otherwise `scroll` (natural widths + row scroll).
 */
type Fit = 'equal' | 'content' | 'wrap' | 'scroll'

function useFit(ref: RefObject<HTMLDivElement | null>, enabled: boolean, labelsKey: string, value: string): Fit {
  const [fit, setFit] = useState<Fit>('equal')
  const scroll = fit === 'scroll'
  const reduced = useReducedMotion()

  useLayoutEffect(() => {
    const wrap = ref.current
    if (!enabled || !wrap || typeof ResizeObserver === 'undefined') return setFit('equal')
    let raf = 0
    const measure = () => {
      raf = 0
      const buttons = [...wrap.querySelectorAll<HTMLElement>('button')]
      if (!buttons.length || !wrap.clientWidth) return
      const widths = buttons.map((b) => segmentWidth(b, 'max-content'))
      const room = wrap.clientWidth + 0.5
      const n = widths.length
      if (Math.max(...widths) * n <= room) return setFit('equal')
      if (widths.reduce((a, b) => a + b, 0) <= room) return setFit('content')
      setFit(Math.max(...buttons.map((b) => segmentWidth(b, 'min-content'))) * n <= room ? 'wrap' : 'scroll')
    }
    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(measure)
    }
    measure()
    // The wrapper tracks width changes; the label spans track text-size changes.
    const ro = new ResizeObserver(schedule)
    ro.observe(wrap)
    wrap.querySelectorAll('[data-segment-label]').forEach((el) => ro.observe(el))
    void document.fonts?.ready.then(schedule)
    return () => {
      ro.disconnect()
      cancelAnimationFrame(raf)
    }
  }, [ref, enabled, labelsKey])

  // Keep the selected segment in view (horizontal only: the page never moves).
  useEffect(() => {
    const wrap = ref.current
    if (!scroll || !wrap) return
    const sel = wrap.querySelector<HTMLElement>('[aria-pressed="true"]')
    if (!sel) return
    const w = wrap.getBoundingClientRect()
    const r = sel.getBoundingClientRect()
    const pad = 16
    const delta = r.left < w.left ? r.left - w.left - pad : r.right > w.right ? r.right - w.right + pad : 0
    if (delta) wrap.scrollBy({ left: delta, behavior: reduced ? 'auto' : 'smooth' })
  }, [ref, scroll, value, reduced])

  return fit
}

/**
 * Width a segment needs: padding + in-flow children + gaps, with its label on one line
 * (`max-content`) or wrapped at every space (`min-content`, its longest word). The label is
 * measured with that sizing forced for the moment of the read, so the answer does not depend on
 * how the control is laid out now.
 */
function segmentWidth(btn: HTMLElement, sizing: 'max-content' | 'min-content'): number {
  const cs = getComputedStyle(btn)
  const kids = [...btn.children].filter((k) => getComputedStyle(k).position !== 'absolute') as HTMLElement[]
  const gap = parseFloat(cs.columnGap) || 0
  let w = (parseFloat(cs.paddingLeft) || 0) + (parseFloat(cs.paddingRight) || 0) + gap * Math.max(0, kids.length - 1)
  for (const k of kids) {
    if (!('segmentLabel' in k.dataset)) {
      w += k.scrollWidth
      continue
    }
    const { width, whiteSpace, overflow, flexShrink } = k.style
    Object.assign(k.style, { width: sizing, whiteSpace: sizing === 'max-content' ? 'nowrap' : 'normal', overflow: 'visible', flexShrink: '0' })
    w += k.getBoundingClientRect().width
    Object.assign(k.style, { width, whiteSpace, overflow, flexShrink })
  }
  return Math.ceil(w)
}
