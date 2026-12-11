/**
 * Toaster + toast helpers (sonner). RTL-aware, themed from tokens, the region is
 * named in the UI language. Mounted once in App.
 *
 * Placement follows what the toast asks of the user, and never covers a control:
 *  - plain notices (`toast`, `toast.success`, `toastError` without an action) sit at the TOP,
 *    below the status bar and the screen's top bar (back, header actions), so they never cover
 *    the primary action in the bottom 40 % nor the header;
 *  - toasts with an action (`toastUndo`, `toastAction`, `toastError` with an action) sit at the
 *    BOTTOM in the thumb zone, just above whatever is docked there (tab bar + active-workout bar,
 *    rest timer, a sticky screen action that publishes --sticky-action-h, see useStickyActionInset);
 *  - while any layer is open (Sheet, ConfirmDialog, a docked keypad, a flow step: anything
 *    registered in app/overlays) action toasts move to the TOP, so a sheet's last row or footer
 *    button is never under a toast. When a sheet is too tall to leave room above it, the toasts
 *    drop behind the sheet layer instead of covering its title and close button;
 *  - `toastPinned` (the "new version" prompt): top, never times out, closes with "Not now".
 *
 *   import { toast, toastUndo } from '@/ui/Toaster'
 *   toastUndo('הסט נמחק', () => restoreSet(set))      // 6 s, "ביטול פעולה" action
 *   toast('הגיבוי נשמר')                                // one line, routine success, top
 *   toast.error('הקובץ לא נקרא. יש לבחור קובץ גיבוי של Spotter.')
 *
 * Copy: one line, no exclamation marks; errors say what failed and how to fix it (W4, W7).
 */
import { useEffect, type ReactNode } from 'react'
import { Toaster as Sonner, toast as sonnerToast, type ExternalToast } from 'sonner'
import { anyOverlayOpen, useAnyOverlayOpen } from '@/app/overlays'
import { getLocale, isRTL, useLocale } from '@/i18n'
import { common } from '@/i18n/common'
import { uiStrings } from './strings'
import { useTopCrowded } from './topRoom'

type Position = 'top-center' | 'bottom-center'
const TOP_POSITION: Position = 'top-center'
const BOTTOM_POSITION: Position = 'bottom-center'
const DEFAULT_DURATION = 4000

/** Below the status bar and the screen's sticky top bar (PageHeader publishes --top-bar-h): never over back or "Finish". */
const TOP = 'calc(max(var(--top-bar-h, 0px), var(--safe-top, 0px)) + 8px)'
/**
 * Clears the measured bottom chrome (--shell-bottom, which already includes the tab bar's
 * safe-area padding), the workout docks and a sticky screen action; at least the safe area.
 */
const BOTTOM =
  'calc(max(var(--shell-bottom, 0px) + var(--rest-dock-h, 0px) + var(--pad-dock-h, 0px) + var(--sticky-action-h, 0px), var(--safe-bottom, 0px)) + 8px)'

/**
 * A layer that closes in the same tap that raises the toast (delete from a sheet) is still
 * registered for a moment; action toasts wait this long so they appear where they will stay.
 */
const SETTLE_MS = 50

/* ───────────────────────── Action-toast bookkeeping ───────────────────────── */

type Create = (message: ReactNode, data?: ExternalToast) => string | number

interface Live {
  message: ReactNode
  create: Create
  /** Wall-clock end, so a toast that moves keeps its remaining time. */
  endsAt: number
}

/** Action toasts on screen (they follow the layers); pinned and plain toasts never move. */
const live = new Map<string | number, Live>()
/** Pinned prompts (the update toast): only the user closes them, never `toast.dismiss()`. */
const pinned = new Set<string | number>()
const pending = new Map<string | number, ReturnType<typeof setTimeout>>()
let seq = 0

const actionPosition = (): Position => (anyOverlayOpen() ? TOP_POSITION : BOTTOM_POSITION)

function showAction(create: Create, message: ReactNode, data: ExternalToast = {}): string | number {
  const id = data.id ?? `forma-toast-${++seq}`
  clearTimeout(pending.get(id))
  pending.set(
    id,
    setTimeout(() => {
      pending.delete(id)
      const duration = data.duration ?? DEFAULT_DURATION
      const forget = () => live.delete(id)
      live.set(id, { message, create, endsAt: Date.now() + duration })
      create(message, {
        ...data,
        id,
        duration,
        position: actionPosition(),
        onDismiss: (t) => {
          forget()
          data.onDismiss?.(t)
        },
        onAutoClose: (t) => {
          forget()
          data.onAutoClose?.(t)
        },
      })
    }, SETTLE_MS),
  )
  return id
}

/** Move live action toasts to where they belong now (a layer opened or closed). */
function placeActionToasts() {
  const position = actionPosition()
  const now = Date.now()
  const onScreen = new Map(sonnerToast.getToasts().map((t) => [t.id, t]))
  for (const [id, t] of live) {
    const shown = onScreen.get(id)
    const left = t.endsAt - now
    if (!shown || left < 400) {
      if (!shown) live.delete(id)
      continue
    }
    if ('position' in shown && shown.position === position) continue
    // Same id = an update of the same toast: its action and text stay, it re-enters at the new spot.
    t.create(t.message, { id, position, duration: Number.isFinite(left) ? Math.max(left, 1500) : left })
  }
}

/* ───────────────────────── Toaster ───────────────────────── */

export function Toaster() {
  const locale = useLocale()
  const overlayOpen = useAnyOverlayOpen()
  const crowded = useTopCrowded()

  useEffect(() => {
    // Wait for the layer stack to settle (a sheet closing while another opens) before moving toasts.
    const timer = setTimeout(placeActionToasts, SETTLE_MS)
    return () => clearTimeout(timer)
  }, [overlayOpen])

  return (
    <Sonner
      position={TOP_POSITION}
      dir={isRTL(locale) ? 'rtl' : 'ltr'}
      containerAriaLabel={uiStrings[locale].notifications}
      offset={{ top: TOP, bottom: BOTTOM }}
      mobileOffset={{ top: TOP, bottom: BOTTOM, left: '8px', right: '8px' }}
      swipeDirections={['top', 'bottom']}
      visibleToasts={3}
      duration={DEFAULT_DURATION}
      gap={8}
      style={{
        // Above sheets (z-sheet) so Undo stays reachable over a short sheet. Under a sheet that
        // leaves no room above itself the toasts wait out of sight (still timing), so its title
        // and close button are never covered; they show again when it closes.
        zIndex: (crowded ? 'calc(var(--z-sheet) - 1)' : 'var(--z-toast)') as unknown as number,
        ...(crowded ? { opacity: 0, pointerEvents: 'none' as const } : null),
        fontFamily: 'inherit',
      }}
      toastOptions={{
        unstyled: true,
        classNames: {
          // Large text: when the message would get less than ~12 characters beside the buttons, the
          // buttons wrap under it (end-aligned) instead of squeezing it into one word per line.
          toast:
            'flex w-full flex-wrap items-center gap-x-3 rounded-md bg-snackbar px-4 py-2 min-h-14 text-on-snackbar shadow-overlay',
          title: 'text-body font-medium',
          description: 'text-caption opacity-80',
          content: 'flex min-w-0 flex-1 basis-[12ch] flex-col py-1',
          icon: 'shrink-0 [&_svg]:size-5',
          actionButton:
            'press ms-auto -me-2 min-h-11 shrink-0 rounded-md px-3 text-label text-on-snackbar underline underline-offset-4 decoration-2 active:bg-press',
          cancelButton:
            'press ms-auto min-h-11 shrink-0 rounded-md px-3 text-label text-on-snackbar opacity-80 active:bg-press [&+button]:ms-0',
          error: '',
          success: '',
        },
      }}
    />
  )
}

/* ───────────────────────── API ───────────────────────── */

const hasAction = (data?: ExternalToast) => !!(data?.action || data?.cancel)

/** Plain notices go to the top; a call that brings an action is placed like toastAction. */
function placed<F extends Create>(fn: F) {
  return ((message: ReactNode, data?: ExternalToast) =>
    hasAction(data) ? showAction(fn, message, data) : fn(message, { position: TOP_POSITION, ...data })) as unknown as F
}

/** `toast(msg)`, `toast.success(msg)`, `toast.error(msg)`, `toast.dismiss()` — sonner's API, placed as above. */
export const toast = Object.assign(placed(sonnerToast as unknown as Create), sonnerToast, {
  success: placed(sonnerToast.success as unknown as Create),
  info: placed(sonnerToast.info as unknown as Create),
  warning: placed(sonnerToast.warning as unknown as Create),
  error: placed(sonnerToast.error as unknown as Create),
  message: placed(sonnerToast.message as unknown as Create),
  /**
   * Also cancels action toasts that are about to appear. Never closes a pinned prompt (the
   * "new version" toast): without an id it dismisses every other toast, one by one; with a
   * pinned id it does nothing. Prefer dismissing the ids you raised.
   */
  dismiss: (id?: string | number) => {
    if (id !== undefined) {
      if (pinned.has(id)) return id
      clearTimeout(pending.get(id))
      pending.delete(id)
      live.delete(id)
      return sonnerToast.dismiss(id)
    }
    for (const timer of pending.values()) clearTimeout(timer)
    pending.clear()
    live.clear()
    for (const t of sonnerToast.getToasts()) if (!pinned.has(t.id)) sonnerToast.dismiss(t.id)
    return undefined as unknown as string | number
  },
})

/** Snackbar with an Undo action (K6: deletes of sets/exercises use this, not a confirm). */
export function toastUndo(message: string, onUndo: () => void, options: ExternalToast = {}) {
  const t = common[getLocale()]
  return showAction(sonnerToast as unknown as Create, message, {
    duration: 6000,
    ...options,
    action: { label: t.undo, onClick: () => onUndo() },
  })
}

/** Toast with one action: bottom, in the thumb zone, like Undo (top while a layer is open). */
export function toastAction(message: string, action: { label: string; onClick: () => void }, options: ExternalToast = {}) {
  return showAction(sonnerToast as unknown as Create, message, { ...options, action })
}

/** Error notice: top. With an `action` it is placed like every actionable toast. */
export function toastError(message: string, options?: ExternalToast) {
  return toast.error(message, options)
}

/**
 * A prompt that waits for the user (e.g. "A new version is ready · Reload"): top, never times
 * out, never moves, and closes with "Not now" (or a swipe) so it does not keep covering the header.
 */
export function toastPinned(message: string, action: { label: string; onClick: () => void }, options: ExternalToast = {}) {
  const t = uiStrings[getLocale()]
  const id = options.id ?? `forma-pinned-${++seq}`
  pinned.add(id)
  const release = () => pinned.delete(id)
  return sonnerToast(message, {
    duration: Number.POSITIVE_INFINITY,
    ...options,
    id,
    position: TOP_POSITION,
    action,
    cancel: { label: t.notNow, onClick: () => undefined },
    onDismiss: (x) => {
      release()
      options.onDismiss?.(x)
    },
    onAutoClose: (x) => {
      release()
      options.onAutoClose?.(x)
    },
  })
}
