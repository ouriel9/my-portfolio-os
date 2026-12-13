/**
 * Collapsible — one row of an accordion: a 56 px+ header button (title, a one-line summary while
 * closed, an optional trailing count, a chevron) over a panel whose height animates open and shut.
 * Rows sit on the page background separated by hairlines; wrap a run of them in <CollapsibleGroup>
 * (the hairline above the first row).
 *
 *   <CollapsibleGroup>
 *     <Collapsible title="דגשים" summary="השכמות לאחור ולמטה" meta={<Num value={9} />}>…</Collapsible>
 *     <Collapsible title="סטים" defaultOpen>…</Collapsible>
 *     <Collapsible title="הדגמה" open={o} onOpenChange={setO} leading={<Thumb />}>…</Collapsible>
 *   </CollapsibleGroup>
 *
 * - The panel's children mount on the first open (`lazy`, default true: a closed 3D viewer or chart
 *   costs nothing) and stay mounted afterwards, so closing keeps their state for the visit.
 * - The button is named by the title alone; the summary and the count are its description.
 * - Closed, the panel is `visibility: hidden` (out of the accessibility tree and the tab order) once
 *   the height has animated to zero. Open, it is a region named by the title.
 * - Reduced motion: the height and the chevron snap.
 * - `id` lands on the <section> (scrolled into view, it stops under the sticky top bar: the root's
 *   scroll padding).
 */
import { useId, useState, type ReactNode } from 'react'
import { cn } from './cn'
import { CaretDownIcon } from './icons'
import { useReducedMotion } from './motion'

export interface CollapsibleProps {
  title: ReactNode
  /** One line under the title while closed (truncated). */
  summary?: ReactNode
  /** Trailing element before the chevron, e.g. a count. */
  meta?: ReactNode
  /** Element at the row's start, e.g. a thumbnail. */
  leading?: ReactNode
  open?: boolean
  defaultOpen?: boolean
  onOpenChange?: (open: boolean) => void
  /** Mount the children only once first opened (default true). */
  lazy?: boolean
  /** Heading level of the header (default 2). */
  level?: 2 | 3
  id?: string
  className?: string
  /** Classes of the panel's content box (default: 16 px below the content). */
  panelClassName?: string
  children: ReactNode
}

export function Collapsible({
  title,
  summary,
  meta,
  leading,
  open: openProp,
  defaultOpen = false,
  onOpenChange,
  lazy = true,
  level = 2,
  id,
  className,
  panelClassName,
  children,
}: CollapsibleProps) {
  const [own, setOwn] = useState(defaultOpen)
  const open = openProp ?? own
  const [mounted, setMounted] = useState(open || !lazy)
  // The content is clipped while the height animates; once open and settled it may overflow
  // (focus rings, hit areas that reach past the panel).
  const reduced = useReducedMotion()
  const [settled, setSettled] = useState(open)
  const [was, setWas] = useState(open)
  if (open !== was) {
    // Opened or closed (by a tap or by the parent): clip until the height transition ends.
    setWas(open)
    setSettled(!!reduced && open)
  }
  if (open && !mounted) setMounted(true)
  const uid = useId()
  const titleId = `${uid}-title`
  const panelId = `${uid}-panel`
  const summaryId = `${uid}-summary`
  const metaId = `${uid}-meta`
  const hasMeta = meta != null && meta !== false
  const showSummary = !!summary && !open
  const described = [showSummary && summaryId, hasMeta && metaId].filter(Boolean).join(' ') || undefined
  const Heading = level === 3 ? 'h3' : 'h2'

  const toggle = () => {
    const next = !open
    if (openProp === undefined) setOwn(next)
    onOpenChange?.(next)
  }

  return (
    <section
      id={id}
      data-collapsible=""
      data-open={open || undefined}
      className={cn('border-b border-line', className)}
    >
      <Heading className="m-0">
        <button
          type="button"
          aria-expanded={open}
          aria-controls={panelId}
          aria-labelledby={titleId}
          aria-describedby={described}
          onClick={toggle}
          className="flex min-h-14 w-full select-none items-center gap-3 px-4 py-2 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
        >
          {leading}
          <span className="flex min-w-0 flex-1 flex-col">
            <span id={titleId} className="text-body font-semibold text-ink [overflow-wrap:anywhere]">
              {title}
            </span>
            {showSummary && (
              <span id={summaryId} className="truncate text-caption text-ink-2">
                {summary}
              </span>
            )}
          </span>
          {hasMeta && (
            <span id={metaId} className="shrink-0 text-label text-ink-2">
              {meta}
            </span>
          )}
          <CaretDownIcon
            aria-hidden
            size={20}
            className={cn('shrink-0 text-ink-3 transition-transform duration-moderate motion-reduce:transition-none', open && 'rotate-180')}
          />
        </button>
      </Heading>
      <div
        id={panelId}
        role="region"
        aria-labelledby={titleId}
        data-collapsible-panel=""
        onTransitionEnd={(e) => {
          if (e.target === e.currentTarget && e.propertyName === 'grid-template-rows') setSettled(open)
        }}
        className={cn(
          'grid transition-[grid-template-rows,visibility] duration-moderate motion-reduce:transition-none',
          open ? 'visible grid-rows-[1fr]' : 'invisible grid-rows-[0fr]',
        )}
      >
        <div className={cn('min-h-0', !(open && settled) && 'overflow-hidden')}>
          {mounted && <div className={panelClassName ?? 'pb-4'}>{children}</div>}
        </div>
      </div>
    </section>
  )
}

/** A run of Collapsible rows: the hairline above the first one. */
export function CollapsibleGroup({ className, children }: { className?: string; children: ReactNode }) {
  return <div className={cn('flex flex-col border-t border-line', className)}>{children}</div>
}
