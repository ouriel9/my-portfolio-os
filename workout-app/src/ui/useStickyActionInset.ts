/**
 * Measured insets published on <html> as CSS variables, so floating layers (toasts) can keep
 * clear of fixed chrome they don't own.
 *
 *  - `useStickyActionInset(ref)`: a screen's pinned bottom action bar (Train's "Start workout",
 *    the summary's "Done", onboarding's "Continue") → `--sticky-action-h`; bottom toasts (Undo)
 *    sit above it instead of on it.
 *  - `useTopBarInset(ref)`: the sticky top bar (PageHeader does this) → `--top-bar-h`; top toasts
 *    sit below it, so they never cover back, "Finish" or other header actions.
 *
 *   const ref = useRef<HTMLDivElement>(null)
 *   useStickyActionInset(ref)
 *   <div ref={ref} className="sticky bottom-[var(--shell-bottom)] …"><Button …/></div>
 *
 * Several elements at once publish the tallest. The tab bar and the workout docks are already
 * accounted for (--shell-bottom, --rest-dock-h, --pad-dock-h); don't add them here.
 */
import { useLayoutEffect, type RefObject } from 'react'

const registries = new Map<string, Map<symbol, number>>()

function publish(name: string) {
  const h = Math.max(0, ...(registries.get(name)?.values() ?? []))
  document.documentElement.style.setProperty(name, `${h}px`)
}

/** Publishes the element's height (border box) as `name` on <html> while mounted and `active`. */
export function usePublishedHeight(ref: RefObject<HTMLElement | null>, name: `--${string}`, active = true) {
  useLayoutEffect(() => {
    const el = ref.current
    if (!active || !el) return
    const key = Symbol(name)
    const heights = registries.get(name) ?? new Map<symbol, number>()
    registries.set(name, heights)
    const apply = () => {
      heights.set(key, el.offsetHeight)
      publish(name)
    }
    apply()
    const ro = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(apply)
    ro?.observe(el)
    return () => {
      ro?.disconnect()
      heights.delete(key)
      publish(name)
    }
  }, [ref, name, active])
}

export function useStickyActionInset(ref: RefObject<HTMLElement | null>, active = true) {
  usePublishedHeight(ref, '--sticky-action-h', active)
}

export function useTopBarInset(ref: RefObject<HTMLElement | null>, active = true) {
  usePublishedHeight(ref, '--top-bar-h', active)
}
