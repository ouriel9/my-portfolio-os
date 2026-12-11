/**
 * Sheet — the bottom sheet used for EVERY picker, menu, editor and "more" action
 * (Base UI Drawer; never Menu/Popover/Select). Swipe down to dismiss, Escape,
 * tap outside, and the Android back button (via the overlay stack) all close it.
 *
 *   const [open, setOpen] = useState(false)
 *   <Sheet open={open} onOpenChange={setOpen} title="סוג סט" description="סט 3 · לחיצת חזה">
 *     <ListGroup>…</ListGroup>
 *   </Sheet>
 *
 *   // Uncontrolled with a trigger, a pinned footer action and snap points:
 *   <Sheet
 *     trigger={<Button variant="secondary">עריכת סט</Button>}
 *     title="עריכת סט"
 *     snapPoints={['22rem', 1]}
 *     keyboardAware
 *     footer={<SheetClose render={<Button size="lg" block>שמירת סט</Button>} />}
 *   >…</Sheet>
 *
 * Notes
 *  - Put the ONE primary action in `footer` (pinned, safe-area aware, lifts above the keyboard).
 *  - `keyboardAware` wraps the sheet in Drawer.VirtualKeyboardProvider (use with real <input>s;
 *    prefer <NumberPad> for numbers so the OS keyboard never appears).
 *  - Children that scroll horizontally (carousels, swipeable rows) need data-base-ui-swipe-ignore="x".
 *  - Nested sheets work: open another <Sheet> from inside; back closes the top one first.
 *  - Content is a motion layoutRoot, so <SegmentedControl> pills animate correctly inside.
 *  - Lists: a <ListGroup> placed directly in the sheet runs edge to edge (rows, hairlines and
 *    pressed state span the sheet; labels line up with the title at 16 px). Don't add -mx-4.
 *    `contentClassName="px-0"` drops the 16 px gutter for sheets whose children bring their own.
 *  - While open it tells the Toaster whether a toast fits above it (topRoom.ts).
 */
import { useState, type ReactElement, type ReactNode } from 'react'
import { Drawer } from '@base-ui/react/drawer'
import { useOverlay } from '@/app/overlays'
import { useStrings } from '@/i18n'
import { cn } from './cn'
import { IconButton } from './IconButton'
import { XIcon } from './icons'
import { m } from './motion'
import { uiStrings } from './strings'
import { useReportTopRoom } from './topRoom'

export type SheetSnapPoint = number | string

export interface SheetProps {
  /** Controlled open state. Omit to let the sheet manage itself (use `trigger`). */
  open?: boolean
  defaultOpen?: boolean
  onOpenChange?: (open: boolean) => void
  /** Called after the open/close animation finishes. */
  onOpenChangeComplete?: (open: boolean) => void
  /** Element that opens the sheet (must forward ref + props, e.g. <Button/>). */
  trigger?: ReactElement
  /** Labels the dialog. Required; use `hideTitle` to keep it for screen readers only. */
  title: ReactNode
  description?: ReactNode
  hideTitle?: boolean
  /** Close (X) button in the header. Default true. Replaced by `headerEnd` when given. */
  showClose?: boolean
  /** Trailing header slot (e.g. a ghost "Done" button). */
  headerEnd?: ReactNode
  /** Pinned below the scroll area: the sheet's primary action. */
  footer?: ReactNode
  /** Fractions of viewport height (0–1), px numbers (> 1) or 'px'/'rem' strings. */
  snapPoints?: SheetSnapPoint[]
  snapPoint?: SheetSnapPoint | null
  defaultSnapPoint?: SheetSnapPoint | null
  onSnapPointChange?: (snapPoint: SheetSnapPoint | null) => void
  /** Keep focused inputs above the Android/iOS soft keyboard. */
  keyboardAware?: boolean
  /** false = ignore taps on the backdrop (still closable by swipe, back and Escape). */
  dismissible?: boolean
  /** Make the popup fill the available height (lists, pickers with search). */
  fullHeight?: boolean
  /** Element to focus on open. Default: the sheet itself (no soft keyboard pops up). */
  initialFocus?: boolean | React.RefObject<HTMLElement | null>
  className?: string
  contentClassName?: string
  children?: ReactNode
}

export const SheetClose = Drawer.Close

export function Sheet({
  open,
  defaultOpen,
  onOpenChange,
  onOpenChangeComplete,
  trigger,
  title,
  description,
  hideTitle,
  showClose = true,
  headerEnd,
  footer,
  snapPoints,
  snapPoint,
  defaultSnapPoint,
  onSnapPointChange,
  keyboardAware,
  dismissible = true,
  fullHeight,
  initialFocus,
  className,
  contentClassName,
  children,
}: SheetProps) {
  const t = useStrings(uiStrings)
  const [innerOpen, setInnerOpen] = useState(defaultOpen ?? false)
  const isOpen = open ?? innerOpen

  const setOpen = (next: boolean) => {
    if (open === undefined) setInnerOpen(next)
    onOpenChange?.(next)
  }

  useOverlay(isOpen, () => setOpen(false))
  const [popup, setPopup] = useState<HTMLDivElement | null>(null)
  useReportTopRoom(isOpen, popup)

  // cn() does not merge classes, so a caller's own inline padding replaces the gutter instead of fighting it.
  const ownGutter = /(^|\s)(px|ps|pe)-/.test(contentClassName ?? '')

  const snapProps =
    snapPoints && snapPoints.length
      ? {
          snapPoints,
          ...(snapPoint !== undefined ? { snapPoint } : {}),
          ...(defaultSnapPoint !== undefined ? { defaultSnapPoint } : {}),
          onSnapPointChange: onSnapPointChange ? (p: SheetSnapPoint | null) => onSnapPointChange(p) : undefined,
        }
      : {}

  const portal = (
    <Drawer.Portal>
      <Drawer.Backdrop
        forceRender
        className={cn(
          'fixed inset-0 z-sheet min-h-dvh bg-scrim',
          'opacity-[calc(1-var(--drawer-swipe-progress,0))] transition-opacity duration-moderate ease-spring',
          'data-swiping:duration-0 data-starting-style:opacity-0',
          'data-ending-style:opacity-0 data-ending-style:duration-moderate-exit data-ending-style:ease-exit',
        )}
      />
      <Drawer.Viewport className="fixed inset-0 z-sheet flex items-end justify-center">
        <Drawer.Popup
          ref={setPopup}
          {...(initialFocus !== undefined ? { initialFocus } : {})}
          className={cn(
            'group/sheet relative flex w-full max-w-xl min-h-0 flex-col outline-none',
            'max-h-[calc(100dvh-var(--safe-top)-0.75rem)] rounded-t-lg bg-raised text-ink shadow-overlay',
            fullHeight && 'h-[calc(100dvh-var(--safe-top)-0.75rem)]',
            // Bleed below the sheet so an upward over-drag never shows a gap.
            "after:pointer-events-none after:absolute after:inset-x-0 after:top-full after:h-12 after:bg-inherit after:content-['']",
            // Motion: moderate spring in, quicker tween out (scaled by swipe velocity).
            '[transform:translateY(calc(var(--drawer-snap-point-offset,0px)+var(--drawer-swipe-movement-y,0px)))]',
            'transition-[transform,opacity] duration-moderate ease-spring',
            'data-swiping:select-none data-swiping:duration-0',
            'data-starting-style:[transform:translateY(100%)] data-ending-style:[transform:translateY(100%)]',
            'data-ending-style:ease-exit data-ending-style:duration-[calc(var(--drawer-swipe-strength,1)*var(--motion-moderate-exit))]',
            // Reduced motion: fade, no slide.
            'motion-reduce:data-starting-style:[transform:none] motion-reduce:data-starting-style:opacity-0',
            'motion-reduce:data-ending-style:[transform:none] motion-reduce:data-ending-style:opacity-0',
            snapPoints?.length &&
              '[padding-bottom:max(0px,calc(var(--drawer-snap-point-offset,0px)+var(--drawer-swipe-movement-y,0px)))]',
            className,
          )}
        >
          <div className="shrink-0 touch-none select-none px-4 pt-2">
            <div aria-hidden className="mx-auto h-1 w-9 rounded-full bg-control/70" />
            <div className={cn('flex items-start gap-2', hideTitle ? 'pb-1' : 'pb-3 pt-2')}>
              <div className={cn('min-w-0 flex-1', !hideTitle && 'pt-2')}>
                <Drawer.Title className={cn('text-title text-ink', hideTitle && 'sr-only')}>{title}</Drawer.Title>
                {description != null && (
                  <Drawer.Description className={cn('mt-1 text-body text-ink-2', hideTitle && 'sr-only')}>
                    {description}
                  </Drawer.Description>
                )}
              </div>
              {headerEnd ??
                (showClose && (
                  <Drawer.Close
                    render={<IconButton label={t.close} icon={<XIcon />} className="-me-2 text-ink-2" />}
                  />
                ))}
            </div>
          </div>
          <Drawer.Content
            render={<m.div layoutRoot />}
            className={cn(
              'min-h-0 flex-1 touch-auto overflow-y-auto overscroll-contain',
              // One list geometry in every sheet: ListGroups directly inside bleed to the sheet's edges.
              !ownGutter && 'px-4 [&>[data-list-group]]:-mx-4',
              footer ? 'pb-4' : 'pb-[calc(1.5rem+var(--safe-bottom))]',
              contentClassName,
            )}
          >
            {children}
          </Drawer.Content>
          {footer != null && (
            <div
              className={cn(
                'shrink-0 border-t border-line bg-raised px-4 pt-3',
                'pb-[calc(0.75rem+var(--safe-bottom)+var(--drawer-keyboard-inset,0px))]',
              )}
            >
              {footer}
            </div>
          )}
        </Drawer.Popup>
      </Drawer.Viewport>
    </Drawer.Portal>
  )

  return (
    <Drawer.Root
      open={isOpen}
      onOpenChange={(next) => setOpen(next)}
      onOpenChangeComplete={onOpenChangeComplete}
      disablePointerDismissal={!dismissible}
      swipeDirection="down"
      {...snapProps}
    >
      {trigger && <Drawer.Trigger render={trigger} />}
      {keyboardAware ? <Drawer.VirtualKeyboardProvider>{portal}</Drawer.VirtualKeyboardProvider> : portal}
    </Drawer.Root>
  )
}
