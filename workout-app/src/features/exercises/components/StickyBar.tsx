/**
 * A bar that sticks under the PageHeader's compact bar (search field, tabs).
 * It covers the header's own hairline and draws one below itself once content
 * scrolls underneath, so there is a single divider.
 */
import { useEffect, useRef, useState, type ReactNode } from 'react'
import { cn } from '@/ui/cn'

export function StickyBar({ children, className }: { children: ReactNode; className?: string }) {
  const ref = useRef<HTMLDivElement>(null)
  const [stuck, setStuck] = useState(false)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    let raf = 0
    const check = () => {
      raf = 0
      const top = parseFloat(getComputedStyle(el).top) || 0
      setStuck(window.scrollY > 0 && el.getBoundingClientRect().top <= top + 0.5)
    }
    const onScroll = () => {
      if (!raf) raf = requestAnimationFrame(check)
    }
    check()
    addEventListener('scroll', onScroll, { passive: true })
    addEventListener('resize', onScroll, { passive: true })
    return () => {
      cancelAnimationFrame(raf)
      removeEventListener('scroll', onScroll)
      removeEventListener('resize', onScroll)
    }
  }, [])
  return (
    <div
      ref={ref}
      data-stuck={stuck || undefined}
      className={cn(
        'sticky top-[calc(var(--safe-top)+3rem)] z-sticky border-b border-transparent bg-bg px-4 pb-3',
        'transition-colors duration-moderate data-stuck:border-line',
        className,
      )}
    >
      {children}
    </div>
  )
}
