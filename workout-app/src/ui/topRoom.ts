/**
 * Room above open sheets, for top toasts.
 *
 * While a layer is open the Toaster shows action toasts at the TOP of the screen, above
 * the sheet. A tall sheet (pickers, long menus, large text) reaches almost to the status
 * bar, so a toast there would sit on the sheet's title and close button. Each open
 * <Sheet> reports whether it leaves room for one toast above it; while one does not,
 * the Toaster drops below the sheet layer instead of covering it.
 *
 *   const crowded = useTopCrowded()          // Toaster
 *   useReportTopRoom(open, popupElement)     // Sheet
 */
import { useEffect, useSyncExternalStore } from 'react'

const crowding = new Set<symbol>()
const listeners = new Set<() => void>()

function set(key: symbol, crowded: boolean) {
  const had = crowding.has(key)
  if (crowded === had) return
  if (crowded) crowding.add(key)
  else crowding.delete(key)
  for (const l of listeners) l()
}

function subscribe(listener: () => void) {
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

/** True while an open sheet leaves no room for a toast between the status bar and its top edge. */
export function useTopCrowded(): boolean {
  return useSyncExternalStore(subscribe, () => crowding.size > 0, () => false)
}

/**
 * Measures `el` (a bottom-anchored popup whose max-height leaves `gap` above it) while
 * `open`, and reports whether a toast (3.5 rem, 8 px around it) still fits between the top
 * bar and the popup.
 */
export function useReportTopRoom(open: boolean, el: HTMLElement | null, gapRem = 0.75) {
  useEffect(() => {
    if (!open || !el) return
    const key = Symbol('sheet')
    const check = () => {
      const root = document.documentElement
      const rem = parseFloat(getComputedStyle(root).fontSize) || 16
      const maxH = parseFloat(getComputedStyle(el).maxHeight)
      if (!Number.isFinite(maxH)) return set(key, false)
      // Where top toasts start: below the safe area (the popup's max-height leaves it + `gap`)
      // and below the screen's top bar (--top-bar-h, see Toaster).
      const safeTop = innerHeight - maxH - gapRem * rem
      const bar = parseFloat(root.style.getPropertyValue('--top-bar-h')) || 0
      const toastBottom = Math.max(bar, safeTop) + 8 + 3.5 * rem
      // The popup's resting top edge (offsetHeight ignores the open/swipe transforms).
      set(key, innerHeight - el.offsetHeight < toastBottom + 8)
    }
    check()
    const ro = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(check)
    ro?.observe(el)
    addEventListener('resize', check)
    return () => {
      ro?.disconnect()
      removeEventListener('resize', check)
      set(key, false)
    }
  }, [open, el, gapRem])
}
