/**
 * Toaster + toast helpers (sonner). RTL-aware, themed from tokens, the region is
 * named in the UI language. Mounted once in App.
 *
 * Placement follows what the toast asks of the user:
 *  - toasts with an action (`toastUndo`, `toastAction`) sit at the BOTTOM, just above
 *    whatever is docked there (tab bar + active-workout bar, rest timer, workout
 *    keypad), so Undo is in the thumb zone and never covers the dock;
 *  - plain notices (`toast`, `toastError`) stay at the TOP, below the status bar,
 *    so they never cover the primary action in the bottom 40 %.
 *
 *   import { toast, toastUndo } from '@/ui/Toaster'
 *   toastUndo('הסט נמחק', () => restoreSet(set))      // 6 s, "ביטול פעולה" action, bottom
 *   toast('הגיבוי נשמר')                                // one line, routine success, top
 *   toast.error('הקובץ לא נקרא. יש לבחור קובץ גיבוי של Forma.')
 *
 * Copy: one line, no exclamation marks; errors say what failed and how to fix it (W4, W7).
 */
import { Toaster as Sonner, toast as sonnerToast, type ExternalToast } from 'sonner'
import { getLocale, isRTL, useLocale } from '@/i18n'
import { common } from '@/i18n/common'
import { uiStrings } from './strings'

const TOP = 'calc(var(--safe-top) + 8px)'
/**
 * Clears the measured bottom chrome (--shell-bottom, which already includes the tab bar's
 * safe-area padding) and the workout docks; at least the safe area when nothing is docked.
 */
const BOTTOM =
  'calc(max(var(--shell-bottom, 0px) + var(--rest-dock-h, 0px) + var(--pad-dock-h, 0px), var(--safe-bottom, 0px)) + 8px)'
const ACTION_POSITION = 'bottom-center' as const

export function Toaster() {
  const locale = useLocale()
  return (
    <Sonner
      position="top-center"
      dir={isRTL(locale) ? 'rtl' : 'ltr'}
      containerAriaLabel={uiStrings[locale].notifications}
      offset={{ top: TOP, bottom: BOTTOM }}
      mobileOffset={{ top: TOP, bottom: BOTTOM, left: '8px', right: '8px' }}
      swipeDirections={['top', 'bottom']}
      visibleToasts={3}
      duration={4000}
      gap={8}
      style={{ zIndex: 'var(--z-toast)' as unknown as number, fontFamily: 'inherit' }}
      toastOptions={{
        unstyled: true,
        classNames: {
          toast:
            'flex w-full items-center gap-3 rounded-md bg-snackbar px-4 py-2 min-h-14 text-on-snackbar shadow-overlay',
          title: 'text-body font-medium',
          description: 'text-caption opacity-80',
          content: 'flex min-w-0 flex-1 flex-col',
          icon: 'shrink-0 [&_svg]:size-5',
          actionButton:
            'press -me-2 h-11 shrink-0 rounded-md px-3 text-label text-on-snackbar underline underline-offset-4 decoration-2 active:bg-press',
          cancelButton: 'press h-11 shrink-0 rounded-md px-3 text-label text-on-snackbar opacity-80',
          error: '',
          success: '',
        },
      }}
    />
  )
}

export const toast = sonnerToast

/** Snackbar with an Undo action (K6: deletes of sets/exercises use this, not a confirm). */
export function toastUndo(message: string, onUndo: () => void, options: ExternalToast = {}) {
  const t = common[getLocale()]
  return sonnerToast(message, {
    duration: 6000,
    position: ACTION_POSITION,
    ...options,
    action: { label: t.undo, onClick: () => onUndo() },
  })
}

/** Toast with one action (e.g. "Reload"): bottom, in the thumb zone, like Undo. */
export function toastAction(message: string, action: { label: string; onClick: () => void }, options: ExternalToast = {}) {
  return sonnerToast(message, { position: ACTION_POSITION, ...options, action })
}

/** Error notice. With an `action` it moves to the bottom like every actionable toast. */
export function toastError(message: string, options?: ExternalToast) {
  return sonnerToast.error(message, options?.action ? { position: ACTION_POSITION, ...options } : options)
}
