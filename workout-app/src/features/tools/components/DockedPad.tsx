/**
 * NumberPad docked above the bottom chrome (tab bar / active-workout bar), in the
 * thumb zone, while a tool field is being edited. Android back closes it first
 * (overlay stack). A spacer of the same height keeps the page scrollable above it.
 */
import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { useOverlay } from '@/app/overlays'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'

export function DockedPad({ open, onClose, children }: { open: boolean; onClose: () => void; children: ReactNode }) {
  useOverlay(open, onClose)
  const ref = useRef<HTMLDivElement>(null)
  const [h, setH] = useState(0)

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
            className="fixed inset-x-0 z-sticky mx-auto max-w-xl border-t border-line bg-bg px-4 pb-3 pt-3"
            style={{ bottom: 'var(--shell-bottom)' }}
          >
            {children}
          </m.div>
        )}
      </AnimatePresence>
    </>
  )
}
