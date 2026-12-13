/**
 * PageHeader — large condensed screen title + a sticky top bar (back, actions).
 * As soon as the large title starts under the bar, the bar shows a compact title and a hairline,
 * and the large title fades out, so no sliver of it shows below the bar (the plates tool scrolled
 * to its end used to show the glyphs' feet as stray marks).
 * Solid background, no blur (component-libs: no backdrop-filter on sticky headers).
 *
 *   <PageHeader title={t.nav.history} actions={<IconButton label="סינון" icon={<FunnelIcon />} />} />
 *   <PageHeader title="לחיצת חזה במוט" back="/exercises" subtitle="חזה · יד אחורית" />
 *   <PageHeader title="אימון B" back leading={<DayTag index={1} label="B" />} compactTitleShort="B" />
 *
 * `back`: true → in-app history back (falls back to "/"), a path → back with that fallback,
 * a function → custom. The chevron mirrors in RTL.
 */
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { goBack } from '@/app/navigation'
import { useStrings } from '@/i18n'
import { cn } from './cn'
import { IconButton } from './IconButton'
import { BackIcon } from './icons'
import { uiStrings } from './strings'
import { useTopBarInset } from './useStickyActionInset'

export interface PageHeaderProps {
  title: ReactNode
  /** Plain-text title for the compact bar when `title` is not a string. */
  compactTitle?: ReactNode
  /**
   * Shorter compact title shown when the full one would be cut (large text, long names):
   * e.g. just the day letter "A" for "Workout A". Without it the compact title ellipsizes.
   */
  compactTitleShort?: ReactNode
  back?: boolean | string | (() => void)
  backLabel?: string
  /** Trailing actions (IconButtons / ghost Buttons), at most 2. */
  actions?: ReactNode
  /** One line under the large title (ink-2). */
  subtitle?: ReactNode
  /** Element before the large title on the same line (e.g. <DayTag size="lg">). */
  leading?: ReactNode
  /** Only the compact bar (no large title), e.g. full-screen flows. */
  compact?: boolean
  className?: string
}

export function PageHeader({
  title,
  compactTitle,
  compactTitleShort,
  back,
  backLabel,
  actions,
  subtitle,
  leading,
  compact,
  className,
}: PageHeaderProps) {
  const t = useStrings(uiStrings)
  const barRef = useRef<HTMLDivElement>(null)
  const titleRef = useRef<HTMLDivElement>(null)
  const titleRowRef = useRef<HTMLDivElement>(null)
  const rowRef = useRef<HTMLDivElement>(null)
  const [collapsed, setCollapsed] = useState(!!compact)
  const tight = useTightRow(rowRef)
  useTopBarInset(barRef)
  const fullTitleRef = useRef<HTMLSpanElement>(null)
  const short = useCutOff(fullTitleRef, compactTitleShort != null)

  useEffect(() => {
    if (compact) return setCollapsed(true)
    let raf = 0
    const check = () => {
      raf = 0
      const bar = barRef.current
      const big = titleRowRef.current ?? titleRef.current
      if (!bar || !big) return
      setCollapsed(big.getBoundingClientRect().top < bar.getBoundingClientRect().bottom - 1)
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
  }, [compact])

  const onBack = () => {
    if (typeof back === 'function') back()
    else goBack(typeof back === 'string' ? back : '/')
  }

  return (
    <header className={cn('contents', className)}>
      <div
        ref={barRef}
        data-collapsed={collapsed || undefined}
        className={cn(
          'sticky top-0 z-sticky bg-bg pt-safe',
          'border-b border-transparent transition-colors duration-moderate data-collapsed:border-line',
        )}
      >
        {/* Three columns: back · compact title · actions. The sides get their full width first; the title takes
            what is left (centred on the screen when it fits, truncated when it does not), so it is never drawn
            over the actions (e.g. the workout clock). When even the sides do not fit (very large text on a
            small phone) the row turns `data-tight`: the actions may wrap onto two lines instead of overflowing. */}
        <div
          ref={rowRef}
          data-tight={tight || undefined}
          className={cn(
            'grid min-h-12 items-center gap-x-2 px-1',
            tight
              ? 'grid-cols-[auto_minmax(0,1fr)_auto]'
              : 'grid-cols-[minmax(max-content,1fr)_minmax(0,max-content)_minmax(max-content,1fr)]',
          )}
        >
          <div className="flex items-center justify-start">
            {back ? (
              <IconButton label={backLabel ?? t.back} icon={<BackIcon />} onClick={onBack} />
            ) : (
              <span className="w-3" aria-hidden />
            )}
          </div>
          <div
            aria-hidden={!collapsed}
            className={cn(
              'pointer-events-none relative min-w-0 text-center',
              'transition-[opacity,translate] duration-moderate ease-spring',
              collapsed ? 'translate-y-0 opacity-100' : 'translate-y-1 opacity-0',
            )}
          >
            {/* The full title stays in flow (it sizes the column and is measured); when it would be cut,
                the short form is drawn over it instead. */}
            <span ref={fullTitleRef} className={cn('block truncate text-label text-ink', short && 'invisible')}>
              {compactTitle ?? title}
            </span>
            {short && <span className="absolute inset-0 truncate text-label text-ink">{compactTitleShort}</span>}
          </div>
          <div className={cn('flex min-w-0 items-center justify-end gap-1', tight && 'flex-wrap py-1')}>{actions}</div>
        </div>
      </div>
      {!compact && (
        <div ref={titleRef} className="px-4 pb-4 pt-1">
          {/* Large text: a leading plate takes its own line and long words break instead of overflowing. */}
          <div
            ref={titleRowRef}
            className={cn('flex flex-wrap items-center gap-3 transition-opacity duration-moderate', collapsed && 'opacity-0')}
          >
            {leading}
            <h1 className="min-w-0 text-screen-title font-condensed text-ink [overflow-wrap:anywhere]">{title}</h1>
          </div>
          {subtitle != null && <p className="mt-1 text-body text-ink-2">{subtitle}</p>}
        </div>
      )}
    </header>
  )
}

/** True while the text of `ref` is wider than its box (it would show an ellipsis). */
function useCutOff(ref: React.RefObject<HTMLElement | null>, enabled: boolean) {
  const [cut, setCut] = useState(false)
  useLayoutEffect(() => {
    const el = ref.current
    if (!enabled || !el || typeof ResizeObserver === 'undefined') return setCut(false)
    const check = () => setCut(el.scrollWidth > el.clientWidth + 1)
    check()
    const ro = new ResizeObserver(check)
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref, enabled])
  return cut
}

/**
 * True while the header row cannot fit its back button and actions side by side
 * (their natural width is remembered so the row only relaxes once it fits again).
 */
function useTightRow(ref: React.RefObject<HTMLDivElement | null>) {
  const [tight, setTight] = useState(false)
  const need = useRef(0)
  useLayoutEffect(() => {
    const row = ref.current
    if (!row || typeof ResizeObserver === 'undefined') return
    const check = () => {
      if (!tight) {
        if (row.scrollWidth > row.clientWidth + 1) {
          need.current = row.scrollWidth
          setTight(true)
        }
      } else if (row.clientWidth >= need.current) setTight(false)
    }
    check()
    const ro = new ResizeObserver(check)
    ro.observe(row)
    for (const child of Array.from(row.children)) ro.observe(child)
    return () => ro.disconnect()
  }, [ref, tight])
  return tight
}
