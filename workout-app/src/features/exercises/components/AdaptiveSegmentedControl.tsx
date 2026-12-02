/**
 * A SegmentedControl that never cuts its labels to "ט…".
 *
 * While every label fits an equal share of the width it is the plain control.
 * When one does not (200 % text, long words at 320 px) the same control keeps
 * each label at its natural width and scrolls sideways inside its own row, with
 * the selected segment kept in view. The page never scrolls horizontally.
 *
 *   <AdaptiveSegmentedControl label="חלקי התרגיל" value={tab} onValueChange={go} options={…} />
 *
 * Same props as SegmentedControl. Measures natural label widths (scrollWidth of
 * the truncating label span), so the decision is the same in both layouts and
 * cannot flip back and forth.
 */
import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { cn } from '@/ui/cn'
import { useReducedMotion } from '@/ui/motion'
import { SegmentedControl, type SegmentedControlProps } from '@/ui/SegmentedControl'

export function AdaptiveSegmentedControl<V extends string = string>({ className, ...props }: SegmentedControlProps<V>) {
  const ref = useRef<HTMLDivElement>(null)
  const [scroll, setScroll] = useState(false)
  const reduced = useReducedMotion()
  const labelsKey = props.options.map((o) => (typeof o.label === 'string' ? o.label : o.value)).join('|')

  useLayoutEffect(() => {
    const wrap = ref.current
    if (!wrap) return
    let raf = 0
    const measure = () => {
      raf = 0
      const buttons = [...wrap.querySelectorAll<HTMLElement>('button')]
      if (!buttons.length || !wrap.clientWidth) return
      const widest = Math.max(...buttons.map(naturalWidth))
      setScroll(widest * buttons.length > wrap.clientWidth + 0.5)
    }
    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(measure)
    }
    measure()
    // The wrapper tracks width changes; the label spans track text-size changes.
    const ro = new ResizeObserver(schedule)
    ro.observe(wrap)
    wrap.querySelectorAll('button > span:last-child').forEach((el) => ro.observe(el))
    void document.fonts?.ready.then(schedule)
    return () => {
      ro.disconnect()
      cancelAnimationFrame(raf)
    }
  }, [labelsKey])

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
  }, [scroll, props.value, reduced])

  return (
    <div
      ref={ref}
      data-scroll={scroll || undefined}
      data-base-ui-swipe-ignore={scroll ? 'x' : undefined}
      className={cn(
        'min-w-0',
        scroll && 'overflow-x-auto overscroll-x-contain [scrollbar-width:none] [&::-webkit-scrollbar]:hidden',
        className,
      )}
    >
      <SegmentedControl<V> {...props} className={scroll ? 'w-max! auto-cols-auto!' : undefined} />
    </div>
  )
}

/** Width a segment needs to show its whole label: padding + in-flow children + gaps. */
function naturalWidth(btn: HTMLElement): number {
  const cs = getComputedStyle(btn)
  const kids = [...btn.children].filter((k) => getComputedStyle(k).position !== 'absolute') as HTMLElement[]
  const gap = parseFloat(cs.columnGap) || 0
  let w = (parseFloat(cs.paddingLeft) || 0) + (parseFloat(cs.paddingRight) || 0) + gap * Math.max(0, kids.length - 1)
  for (const k of kids) w += k.scrollWidth
  return Math.ceil(w)
}
