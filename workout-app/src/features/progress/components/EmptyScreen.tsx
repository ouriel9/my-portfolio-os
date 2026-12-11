/**
 * The one empty-state shape of the progress and history screens, the same as Train and
 * Programs: a short title (no full stop), one line, and one full-width action in the
 * bottom (thumb) zone.
 *  - In a page (a direct child of <main>), it fills the rest of <main>.
 *  - `embedded`: inside a panel that does not stretch (the exercise page's tabs), it
 *    measures the space left down to the bottom chrome, so the action still lands in the
 *    thumb zone. With little room (large text) it simply flows.
 */
import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { EmptyState } from '@/ui/EmptyState'

export interface EmptyScreenProps {
  title: ReactNode
  description?: ReactNode
  action?: { label: ReactNode; onClick: () => void; icon?: ReactNode; loading?: boolean }
  embedded?: boolean
  /** Content between the message and the action (e.g. existing bodyweight entries). */
  children?: ReactNode
}

export function EmptyScreen({ title, description, action, embedded, children }: EmptyScreenProps) {
  const [ref, minHeight] = useRestOfViewport(!!embedded)
  return (
    <div ref={ref} className={cn('flex flex-col', !embedded && 'flex-1')} style={embedded ? { minHeight } : undefined}>
      <EmptyState title={title} description={description} className={cn('justify-center', !children && 'flex-1')} />
      {children}
      {action && (
        <div className="mt-auto px-4 pb-4 pt-6">
          <Button size="lg" block icon={action.icon} loading={action.loading} onClick={action.onClick}>
            {action.label}
          </Button>
        </div>
      )}
    </div>
  )
}

/** Height from the element's top (in the document) down to <main>'s bottom padding, in px. */
function useRestOfViewport(enabled: boolean) {
  const ref = useRef<HTMLDivElement>(null)
  const [height, setHeight] = useState<number | undefined>(undefined)
  useLayoutEffect(() => {
    const el = ref.current
    if (!enabled || !el) return
    const measure = () => {
      const main = el.closest('main')
      const bottom = main ? parseFloat(getComputedStyle(main).paddingBottom) || 0 : 0
      const top = el.getBoundingClientRect().top + window.scrollY
      setHeight(Math.max(0, Math.floor(window.innerHeight - top - bottom)))
    }
    measure()
    // Text size, header wrapping and the measured tab bar all move the top or the bottom.
    const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(measure) : null
    ro?.observe(document.documentElement)
    window.addEventListener('resize', measure)
    return () => {
      ro?.disconnect()
      window.removeEventListener('resize', measure)
    }
  }, [enabled])
  return [ref, height] as const
}
