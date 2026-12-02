/**
 * Toaster + toast helpers (sonner). Top-centre (keeps the bottom thumb zone free),
 * below the status bar, RTL-aware, themed from tokens. Mounted once in App.
 *
 *   import { toast, toastUndo } from '@/ui/Toaster'
 *   toastUndo('הסט נמחק', () => restoreSet(set))      // 6 s, "ביטול פעולה" action
 *   toast('הגיבוי נשמר')                                // one line, routine success
 *   toast.error('הקובץ לא נקרא. יש לבחור קובץ גיבוי של Forma.')
 *
 * Copy: one line, no exclamation marks; errors say what failed and how to fix it (W4, W7).
 */
import { Toaster as Sonner, toast as sonnerToast, type ExternalToast } from 'sonner'
import { getLocale, isRTL, useLocale } from '@/i18n'
import { common } from '@/i18n/common'

export function Toaster() {
  const locale = useLocale()
  return (
    <Sonner
      position="top-center"
      dir={isRTL(locale) ? 'rtl' : 'ltr'}
      offset={{ top: 'calc(var(--safe-top) + 8px)' }}
      mobileOffset={{ top: 'calc(var(--safe-top) + 8px)', left: '8px', right: '8px' }}
      swipeDirections={['top']}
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
    ...options,
    action: { label: t.undo, onClick: () => onUndo() },
  })
}

export function toastError(message: string, options?: ExternalToast) {
  return sonnerToast.error(message, options)
}
