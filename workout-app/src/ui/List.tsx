/**
 * ListGroup + ListRow — settings rows, pickers inside sheets, navigation lists.
 * Plain rows on the page background separated by hairlines (no cards, no boxes, L3).
 *
 *   <ListGroup title="אימון" footer="הטיימר מתחיל אחרי כל סט שסומן.">
 *     <ListRow icon={<TimerIcon />} label="מנוחה ברירת מחדל" detail={<Duration seconds={120} />} onClick={openRest} />
 *     <ListRow icon={<VibrateIcon />} label="רטט בסוף מנוחה" switch={{ checked, onCheckedChange }} />
 *     <ListRow label="תוכניות" href={routes.programs} />                 // chevron mirrors in RTL
 *     <ListRow label="מחיקת כל הנתונים" destructive onClick={confirm} />
 *   </ListGroup>
 *
 *   // single-choice picker inside a Sheet
 *   <ListRow label="חימום" selected={kind === 'warmup'} onClick={() => pick('warmup')} />
 *
 * A row is a <button> (onClick), a wouter <Link> (href), a <label> (switch) or static.
 * Rows are 56 px (two-line or default) or 44 px (size="md"); the whole row is the target.
 *
 * Geometry is the same everywhere: the group spans its container edge to edge, rows pad 16 px,
 * so labels line up with the page title / sheet title. Inside a <Sheet> a ListGroup placed directly
 * in the sheet bleeds through the sheet's gutter by itself (no -mx-4 needed).
 */
import { createContext, useContext, useId, type ReactNode } from 'react'
import { Link } from 'wouter'
import { cn } from './cn'
import { CheckIcon, ForwardIcon } from './icons'
import { Switch } from './Switch'

const GroupCtx = createContext<{ inset: boolean }>({ inset: true })

/**
 * Inside a Collapsible whose header already names the group (Settings): a ListGroup with that same
 * title drops its heading and its hairlines, so the panel does not repeat itself.
 *
 *   <Collapsible title={t.data}><ListGroupTitleScope title={t.data}><DataSection /></ListGroupTitleScope></Collapsible>
 */
const TitleScope = createContext<ReactNode>(null)

export function ListGroupTitleScope({ title, children }: { title: ReactNode; children: ReactNode }) {
  return <TitleScope.Provider value={title}>{children}</TitleScope.Provider>
}

export interface ListGroupProps {
  /** Short group heading (sentence case, no caps, no kicker styling). */
  title?: ReactNode
  /** Help text below the group. */
  footer?: ReactNode
  /** Trailing element on the title line (e.g. a ghost "Edit" button). */
  action?: ReactNode
  /** Dividers start after the leading icon column (default true). */
  insetDividers?: boolean
  /** No hairlines above and below the group (inside a Collapsible panel, whose row draws them). */
  bare?: boolean
  className?: string
  children: ReactNode
}

export function ListGroup({ title: ownTitle, footer, action, insetDividers = true, bare: ownBare, className, children }: ListGroupProps) {
  const id = useId()
  const scoped = useContext(TitleScope)
  const named = scoped != null && ownTitle != null && ownTitle === scoped
  const title = named ? undefined : ownTitle
  const bare = ownBare || named
  return (
    <section data-list-group="" aria-labelledby={title ? id : undefined} className={cn('flex flex-col', className)}>
      {(title || action) && (
        <div className="flex min-h-11 items-end justify-between gap-3 px-4 pb-1">
          {title && (
            <h2 id={id} className="text-label text-ink-2">
              {title}
            </h2>
          )}
          {action}
        </div>
      )}
      <GroupCtx.Provider value={{ inset: insetDividers }}>
        <ul role="list" className={cn('flex flex-col', !bare && 'border-y border-line')}>
          {children}
        </ul>
      </GroupCtx.Provider>
      {footer && <p className="px-4 pt-2 text-caption text-ink-3">{footer}</p>}
    </section>
  )
}

export interface ListRowProps {
  label: ReactNode
  /** Second line under the label (ink-2). */
  description?: ReactNode
  /** Trailing value text (ink-2), e.g. "2:00" or "ק״ג". */
  detail?: ReactNode
  /** Leading icon (24, regular weight). */
  icon?: ReactNode
  onClick?: () => void
  /** Navigates with wouter (hash routing). */
  href?: string
  /** Show the forward chevron. Default: true for href, false otherwise. */
  chevron?: boolean
  /** Renders a Switch and makes the whole row toggle it. */
  switch?: { checked: boolean; onCheckedChange: (v: boolean) => void }
  /** Arbitrary trailing element (badge, button). Ignored when `switch` is set. */
  trailing?: ReactNode
  /** Single-choice pickers: shows a check and sets aria-checked. */
  selected?: boolean
  destructive?: boolean
  disabled?: boolean
  size?: 'lg' | 'md'
  className?: string
}

export function ListRow({
  label,
  description,
  detail,
  icon,
  onClick,
  href,
  chevron,
  switch: sw,
  trailing,
  selected,
  destructive,
  disabled,
  size = 'lg',
  className,
}: ListRowProps) {
  const { inset } = useContext(GroupCtx)
  const interactive = !!(onClick || href || sw)
  const showChevron = chevron ?? !!href

  const body = (
    <>
      {icon && (
        <span
          aria-hidden
          className={cn('grid size-6 shrink-0 place-items-center [&_svg]:size-6', destructive ? 'text-danger' : 'text-ink-2')}
        >
          {icon}
        </span>
      )}
      {/* Label + detail share one wrapping line: the detail sits at the end while the label keeps at least
          7rem, and drops under the label (still end-aligned) when it cannot, e.g. at 200 % text. */}
      <span className="flex min-w-0 flex-1 flex-wrap items-center gap-x-3 py-2">
        <span className="flex min-w-0 grow basis-28 flex-col">
          <span className={cn('text-body break-words', destructive ? 'text-danger' : 'text-ink')}>{label}</span>
          {description && <span className="text-caption text-ink-2 break-words">{description}</span>}
        </span>
        {detail != null && <span className="ms-auto max-w-full shrink-0 text-end text-body text-ink-2 break-words">{detail}</span>}
      </span>
      {sw ? (
        <Switch checked={sw.checked} onCheckedChange={sw.onCheckedChange} disabled={disabled} />
      ) : (
        trailing
      )}
      {selected !== undefined && (
        <CheckIcon aria-hidden weight="bold" className={cn('size-5 shrink-0 text-ink', !selected && 'invisible')} />
      )}
      {showChevron && <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />}
    </>
  )

  const rowClass = cn(
    'relative flex w-full items-center gap-3 px-4 text-start outline-offset-[-2px]',
    size === 'lg' ? 'min-h-14' : 'min-h-11',
    interactive && !disabled && 'transition-colors duration-fast active:bg-press',
    disabled && 'opacity-40',
    className,
  )

  // Hairline between rows, starting after the icon column when inset.
  const divider = cn(
    "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:h-px after:bg-line after:content-['']",
    inset && icon ? 'after:start-13' : inset ? 'after:start-4' : 'after:start-0',
  )

  let row: ReactNode
  if (sw) {
    row = (
      <label className={cn(rowClass, 'cursor-pointer select-none')} aria-disabled={disabled || undefined}>
        {body}
      </label>
    )
  } else if (href && !disabled) {
    row = (
      <Link href={href} className={cn(rowClass, 'select-none')}>
        {body}
      </Link>
    )
  } else if (onClick) {
    row = (
      <button
        type="button"
        onClick={onClick}
        disabled={disabled}
        aria-pressed={selected}
        className={cn(rowClass, 'select-none')}
      >
        {body}
      </button>
    )
  } else {
    row = <div className={rowClass}>{body}</div>
  }

  return <li className={cn('relative', divider, 'last:after:hidden')}>{row}</li>
}
