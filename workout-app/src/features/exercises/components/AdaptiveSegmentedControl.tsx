/**
 * The shared `SegmentedControl` with a large-text plan, so a label is never cut
 * mid-word ("Hist", "היס") in a sideways-scrolling strip:
 *
 *   1. the labels fit side by side → the plain labelled control (equal segments, or
 *      natural widths with the rest shared out when one long label needs more than a share);
 *   2. it does not, and every option has an icon → icons only, each named by its
 *      label (aria-label + tooltip), still one row (fits a sticky tab bar);
 *   3. otherwise → single-choice chips that wrap onto more lines, whole labels.
 *
 * The decision measures each label's natural width in a hidden row, which tracks
 * the text size (rem) and the container width, and does not depend on the layout
 * it picks, so it cannot flip back and forth.
 *
 *   <AdaptiveSegmentedControl label="Tabs" value={tab} onValueChange={go}
 *     options={[{ value: 'technique', label: 'Technique', icon: <BookOpenTextIcon /> }, …]} />
 */
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { SegmentedControl, type SegmentOption } from '@/ui/SegmentedControl'
import { cn } from '@/ui/cn'
import { Chip, ChipGroup } from './Chip'

export interface AdaptiveOption<V extends string> extends Omit<SegmentOption<V>, 'label'> {
  label: string
  /** Shown alone (with the label as its name) when the labels do not fit. */
  icon?: ReactNode
}

export type AdaptiveMode = 'labels' | 'icons' | 'chips'

/**
 * Icon size in icon-only mode: grows with the text up to 28 px, so four icons fit at 360 px
 * and 200 %. Literal class strings (Tailwind only generates classes it finds in the source).
 */
const ICON_SIZE = 'size-[min(1.25rem,28px)]'
const ICON_SIZE_SVG = '[&>svg]:size-[min(1.25rem,28px)]!'
type Mode = AdaptiveMode

export function AdaptiveSegmentedControl<V extends string>({
  value,
  onValueChange,
  options,
  label,
  size,
  className,
  onModeChange,
}: {
  value: V
  onValueChange: (value: V) => void
  options: AdaptiveOption<V>[]
  label: string
  size?: 'md' | 'lg'
  className?: string
  /** Told which layout the control picked (e.g. to stop pinning it at large text). */
  onModeChange?: (mode: AdaptiveMode) => void
}) {
  const wrapRef = useRef<HTMLDivElement>(null)
  const measureRef = useRef<HTMLDivElement>(null)
  const [mode, setMode] = useState<Mode>('labels')
  const allIcons = options.every((o) => o.icon != null)
  const key = options.map((o) => o.label).join('|')
  const report = useRef(onModeChange)
  report.current = onModeChange
  useEffect(() => report.current?.(mode), [mode])

  useLayoutEffect(() => {
    const wrap = wrapRef.current
    const measure = measureRef.current
    if (!wrap || !measure) return
    let raf = 0
    const decide = () => {
      raf = 0
      const width = wrap.clientWidth
      if (!width) return
      const spans = [...measure.children] as HTMLElement[]
      const n = options.length
      const labels = spans.slice(0, n).map((s) => s.getBoundingClientRect().width)
      const icon = spans[n]?.getBoundingClientRect().width ?? Infinity
      const fits = (w: number) => w * n <= width + 0.5
      const labelsFit = labels.reduce((a, b) => a + b, 0) <= width + 0.5
      setMode(labelsFit ? 'labels' : allIcons && fits(icon) ? 'icons' : 'chips')
    }
    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(decide)
    }
    decide()
    if (typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(schedule)
    ro.observe(wrap)
    for (const el of measure.children) ro.observe(el)
    void document.fonts?.ready.then(schedule)
    return () => {
      ro.disconnect()
      cancelAnimationFrame(raf)
    }
  }, [key, allIcons, options.length]) // `key` stands for the labels (options' identity changes every render)

  return (
    <div ref={wrapRef} className={cn('relative w-full min-w-0', className)}>
      {/* Natural widths: each label as a segment would need it, plus one icon-only segment.
          Clipped to the wrapper's box (h-0, overflow hidden) so it never widens the page. */}
      <div aria-hidden className="pointer-events-none invisible absolute inset-x-0 top-0 h-0 overflow-hidden">
        <div ref={measureRef} className="flex w-max">
          {options.map((o) => (
            <span key={o.value} className="shrink-0 whitespace-nowrap px-2.5 text-label">
              {o.label}
            </span>
          ))}
          <span className="inline-flex shrink-0 px-2.5">
            <span className={ICON_SIZE} />
          </span>
        </div>
      </div>

      {mode === 'chips' ? (
        <ChipGroup label={label} single>
          {options.map((o) => (
            <Chip
              key={o.value}
              role="radio"
              selected={o.value === value}
              disabled={o.disabled}
              aria-label={o.ariaLabel}
              onToggle={() => o.value !== value && onValueChange(o.value)}
            >
              {o.label}
            </Chip>
          ))}
        </ChipGroup>
      ) : (
        <SegmentedControl<V>
          label={label}
          value={value}
          onValueChange={onValueChange}
          size={size}
          options={options.map((o) =>
            mode === 'icons'
              ? {
                  value: o.value,
                  label: null,
                  icon: (
                    <span title={o.label} className={cn('inline-flex', ICON_SIZE_SVG)}>
                      {o.icon}
                    </span>
                  ),
                  ariaLabel: o.ariaLabel ?? o.label,
                  disabled: o.disabled,
                }
              : { value: o.value, label: o.label, ariaLabel: o.ariaLabel, disabled: o.disabled },
          )}
        />
      )}
    </div>
  )
}
