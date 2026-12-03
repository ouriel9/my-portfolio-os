/**
 * ConfirmDialog — the ONLY modal: irreversible, destructive actions (K6, W4).
 * Deleting a set or an exercise uses an undo toast instead (toastUndo).
 * Anchored to the bottom (thumb zone), stacked full-width buttons, names the object.
 *
 *   <ConfirmDialog
 *     open={open} onOpenChange={setOpen}
 *     title="מחיקת התוכנית A/B?"
 *     description="האימונים שכבר נרשמו יישארו בהיסטוריה."
 *     confirmLabel="מחיקת התוכנית"
 *     onConfirm={() => deleteProgram(id)}
 *   />
 *
 *   // or uncontrolled with a trigger:
 *   <ConfirmDialog trigger={<Button variant="destructive">מחיקת אימון</Button>} … />
 */
import { useRef, useState, type ReactElement, type ReactNode } from 'react'
import { AlertDialog } from '@base-ui/react/alert-dialog'
import { useOverlay } from '@/app/overlays'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { warning } from '@/native/haptics'
import { buttonClass } from './Button'
import { cn } from './cn'

export interface ConfirmDialogProps {
  open?: boolean
  defaultOpen?: boolean
  onOpenChange?: (open: boolean) => void
  trigger?: ReactElement
  /** A question that names the object: "מחיקת אימון B?" */
  title: ReactNode
  /** Consequence in one sentence (what stays, what is lost). */
  description?: ReactNode
  /** Verb + object, never "OK": "מחיקת אימון B". */
  confirmLabel: ReactNode
  cancelLabel?: ReactNode
  /** Called when the confirm button is pressed. The dialog closes right after. */
  onConfirm: () => void | Promise<void>
  /** Red confirm text (default). false = neutral confirm (rare). */
  destructive?: boolean
}

export function ConfirmDialog({
  open,
  defaultOpen,
  onOpenChange,
  trigger,
  title,
  description,
  confirmLabel,
  cancelLabel,
  onConfirm,
  destructive = true,
}: ConfirmDialogProps) {
  const t = useStrings(common)
  const [innerOpen, setInnerOpen] = useState(defaultOpen ?? false)
  const isOpen = open ?? innerOpen
  const setOpen = (next: boolean) => {
    if (open === undefined) setInnerOpen(next)
    onOpenChange?.(next)
  }
  useOverlay(isOpen, () => setOpen(false))
  // Destructive confirms open on Cancel (WAI-ARIA alertdialog): Enter or Space right away never deletes.
  const cancelRef = useRef<HTMLButtonElement>(null)

  return (
    <AlertDialog.Root
      open={isOpen}
      onOpenChange={(next) => {
        if (next && destructive) warning()
        setOpen(next)
      }}
    >
      {trigger && <AlertDialog.Trigger render={trigger} />}
      <AlertDialog.Portal>
        <AlertDialog.Backdrop
          className={cn(
            'fixed inset-0 z-modal min-h-dvh bg-scrim transition-opacity duration-moderate ease-spring',
            'data-starting-style:opacity-0 data-ending-style:opacity-0 data-ending-style:duration-moderate-exit data-ending-style:ease-exit',
          )}
        />
        <AlertDialog.Viewport className="fixed inset-0 z-modal flex items-end justify-center px-2 pb-[calc(0.5rem+var(--safe-bottom))]">
          <AlertDialog.Popup
            {...(destructive ? { initialFocus: cancelRef } : {})}
            className={cn(
              'w-full max-w-md rounded-lg bg-raised p-1 text-ink shadow-overlay outline-none',
              'transition-[transform,opacity] duration-moderate ease-spring',
              'data-starting-style:translate-y-4 data-starting-style:opacity-0',
              'data-ending-style:translate-y-2 data-ending-style:opacity-0 data-ending-style:duration-moderate-exit data-ending-style:ease-exit',
              'motion-reduce:data-starting-style:translate-y-0 motion-reduce:data-ending-style:translate-y-0',
            )}
          >
            <div className="px-4 pb-4 pt-5">
              <AlertDialog.Title className="text-title text-ink">{title}</AlertDialog.Title>
              {description != null && (
                <AlertDialog.Description className="mt-2 text-body text-ink-2">{description}</AlertDialog.Description>
              )}
            </div>
            <div className="flex flex-col gap-1">
              <AlertDialog.Close
                className={buttonClass({
                  variant: destructive ? 'destructive' : 'primary',
                  size: 'lg',
                  block: true,
                })}
                onClick={() => void onConfirm()}
              >
                {confirmLabel}
              </AlertDialog.Close>
              <AlertDialog.Close ref={cancelRef} className={buttonClass({ variant: 'ghost', size: 'lg', block: true })}>
                {cancelLabel ?? t.cancel}
              </AlertDialog.Close>
            </div>
          </AlertDialog.Popup>
        </AlertDialog.Viewport>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  )
}
