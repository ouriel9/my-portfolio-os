/**
 * NumberPad docked above the bottom chrome (tab bar / active-workout bar), in the
 * thumb zone, while a tool field is being edited. Android back closes it first
 * (overlay stack). A spacer of the same height keeps the page scrollable above it.
 *
 * Large text: the keys stop growing at 56 px (PAD_FIT), and whenever the field
 * being edited is hidden (behind the header or the pad, or scrolled away) the
 * pad repeats its label and value above the keys, so typing is never blind.
 */
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { useOverlay } from '@/app/overlays'
import { cn } from '@/ui/cn'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'
import { Num } from '@/ui/Num'

/**
 * Caps the NumberPad inside the dock so it stops scaling with the text size:
 * keys at 56 px (7 % of a tall viewport), digits at 36 px, ± and Next/Done labels
 * at 20 px. Identical to the defaults at 100 % text. Targets NumberPad's own key
 * classes; a stop-gap until NumberPad caps its keys itself (then these match nothing).
 */
const PAD_FIT = cn(
  '[&_button.h-14]:h-[min(3.5rem,max(56px,7dvh))]',
  '[&_button.text-screen-title]:text-[length:min(1.625rem,36px)] [&_button.text-screen-title]:leading-none',
  '[&_button.text-label]:text-[length:min(0.9375rem,20px)]',
)

export interface PadEcho {
  /** Field label, e.g. "Target weight". */
  label: string
  value: string
  unit?: string
}

export function DockedPad({
  open,
  onClose,
  echo,
  field,
  children,
}: {
  open: boolean
  onClose: () => void
  /** What is being typed; shown above the keys only while `field` is out of sight. */
  echo?: PadEcho
  /** The field being edited (its visibility decides whether the echo shows). */
  field?: HTMLElement | null
  children: ReactNode
}) {
  useOverlay(open, onClose)
  const ref = useRef<HTMLDivElement>(null)
  const [h, setH] = useState(0)
  const hidden = useFieldHidden(open && !!echo, field ?? null, ref)

  useLayoutEffect(() => {
    const el = ref.current
    if (!open || !el) return
    const apply = () => setH(el.offsetHeight)
    apply()
    const ro = new ResizeObserver(apply)
    ro.observe(el)
    return () => ro.disconnect()
  }, [open])

  return (
    <>
      {open && <div aria-hidden style={{ height: h }} />}
      <AnimatePresence initial={false}>
        {open && (
          <m.div
            ref={ref}
            key="pad"
            initial={{ y: '100%', opacity: 0 }}
            animate={{ y: 0, opacity: 1, transition: spring.moderate }}
            exit={{ y: '100%', opacity: 0, transition: exit.moderate }}
            className={cn('fixed inset-x-0 z-sticky mx-auto max-w-xl border-t border-line bg-bg px-4 pb-3 pt-3', PAD_FIT)}
            style={{ bottom: 'var(--shell-bottom)' }}
          >
            {echo && hidden && (
              <div aria-hidden className="mb-2 flex flex-wrap items-baseline justify-between gap-x-3 px-1">
                <span className="min-w-0 text-label text-ink-2">{echo.label}</span>
                <Num
                  value={echo.value || null}
                  unit={echo.value ? echo.unit : undefined}
                  condensed
                  className="ms-auto text-[length:min(1.25rem,32px)] leading-tight font-bold text-ink"
                />
              </div>
            )}
            {children}
          </m.div>
        )}
      </AnimatePresence>
    </>
  )
}

/**
 * True while `field` is not fully in sight above the pad: scrolled off, under the
 * sticky header (hit-tested at its top edge) or under the pad's resting position
 * (geometry, so the pad's slide-in never counts). Rechecked on scroll and resize.
 */
function useFieldHidden(active: boolean, field: HTMLElement | null, pad: React.RefObject<HTMLDivElement | null>): boolean {
  const [hidden, setHidden] = useState(false)
  useEffect(() => {
    if (!active || !field) return
    let raf = 0
    const check = () => {
      raf = 0
      const el = pad.current
      if (!el) return
      const r = field.getBoundingClientRect()
      const bottom = parseFloat(getComputedStyle(el).bottom) || 0
      const padTop = window.innerHeight - bottom - el.offsetHeight
      const x = Math.min(window.innerWidth - 1, Math.max(0, r.left + r.width / 2))
      const atTop = r.top >= 0 ? document.elementFromPoint(x, r.top + 2) : null
      setHidden(!atTop || !field.contains(atTop) || r.bottom > padTop + 1)
    }
    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(check)
    }
    schedule()
    const ro = new ResizeObserver(schedule)
    if (pad.current) ro.observe(pad.current)
    ro.observe(field)
    addEventListener('scroll', schedule, { passive: true })
    addEventListener('resize', schedule, { passive: true })
    return () => {
      cancelAnimationFrame(raf)
      ro.disconnect()
      removeEventListener('scroll', schedule)
      removeEventListener('resize', schedule)
    }
  }, [active, field, pad])
  return active && !!field && hidden
}
