/**
 * Measured insets published on <html> as CSS variables, so floating layers (toasts) can keep
 * clear of fixed chrome they don't own.
 *
 *  - `useStickyActionInset(ref)`: a screen's pinned bottom action bar (Train's "Start workout",
 *    the summary's "Done", onboarding's "Continue") → `--sticky-action-h`; bottom toasts (Undo)
 *    sit above it instead of on it. A `position: fixed` bar publishes its height. A
 *    `position: sticky` one publishes how far its top edge is above the bottom chrome, so it
 *    is cleared while it is still in the page flow (short page, not stuck yet) but within a
 *    toast's reach of the bottom too; scrolled further up, out of the toast's way, it publishes 0.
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
import { useLayoutEffect, useState, type RefObject } from 'react'

const registries = new Map<string, Map<symbol, number>>()

function publish(name: string) {
  const h = Math.max(0, ...(registries.get(name)?.values() ?? []))
  document.documentElement.style.setProperty(name, `${h}px`)
}

/**
 * The element behind `ref`, as state: a ref filled in a later render (a page that first shows a
 * skeleton, then the content) re-runs the effects that depend on it.
 */
function useTrackedElement(ref: RefObject<HTMLElement | null>): HTMLElement | null {
  const [el, setEl] = useState<HTMLElement | null>(null)
  useLayoutEffect(() => {
    if (ref.current !== el) setEl(ref.current)
  })
  return el
}

/** Publishes the element's height (border box) as `name` on <html> while mounted and `active`. */
export function usePublishedHeight(ref: RefObject<HTMLElement | null>, name: `--${string}`, active = true) {
  const el = useTrackedElement(ref)
  useLayoutEffect(() => {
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
  }, [el, name, active])
}

/** Height a bottom toast may take (two lines at the current text size), for the reach test below. */
const TOAST_ROOM_REM = 5

/** Space between stacked toasts (the Toaster's `gap`). */
const TOAST_GAP = 8
/** The Toaster keeps toasts this far from the bottom chrome and from the top bar (TOP/BOTTOM). */
const TOAST_EDGE_GAP = 8

/**
 * Height of the bottom toast stack once expanded (px). Several Undo toasts stack, and the stack
 * fans out upward while a finger or pointer rests on it, so the whole stack must clear the action,
 * not just the front toast. At large text one toast alone can be far taller than two lines.
 */
function bottomToastStack(): number {
  let h = 0
  let n = 0
  for (const t of document.querySelectorAll<HTMLElement>('[data-sonner-toast][data-y-position="bottom"]')) {
    if (t.dataset.removed === 'true' || t.dataset.visible === 'false') continue
    // A collapsed toast behind the front one takes the front's height; its own is --initial-height.
    h += parseFloat(t.style.getPropertyValue('--initial-height')) || t.offsetHeight
    n++
  }
  return n ? h + TOAST_GAP * (n - 1) : 0
}
const px = (root: HTMLElement, name: string) => parseFloat(root.style.getPropertyValue(name)) || 0

export function useStickyActionInset(ref: RefObject<HTMLElement | null>, active = true) {
  const name = '--sticky-action-h'
  const el = useTrackedElement(ref)
  useLayoutEffect(() => {
    if (!active || !el) return
    const key = Symbol(name)
    const heights = registries.get(name) ?? new Map<symbol, number>()
    registries.set(name, heights)
    let frame = 0
    const apply = () => {
      frame = 0
      if (getComputedStyle(el).position === 'fixed') {
        heights.set(key, el.offsetHeight)
        return publish(name)
      }
      const root = document.documentElement
      // Where bottom toasts start (the Toaster stacks the same insets under --sticky-action-h).
      const edge = innerHeight - px(root, '--shell-bottom') - px(root, '--rest-dock-h') - px(root, '--pad-dock-h')
      const r = el.getBoundingClientRect()
      const above = edge - r.top
      const rem = parseFloat(getComputedStyle(root).fontSize) || 16
      const stack = Math.max(TOAST_ROOM_REM * rem, bottomToastStack())
      // A toast below the action (inset 0) clears it once its top is this far above the edge.
      const reach = r.height + 16 + stack
      let inset = above > 0 && above < reach ? Math.ceil(above) : 0
      // A lifted toast never rises over the top bar (back, title, "Finish"): it keeps the same
      // 8px below it that top toasts keep. Where it can't fit between the bar and the action
      // (very large text), it goes wherever it covers less of the action: lifted as high as the
      // bar allows, or left at the bottom.
      const room = Math.max(0, Math.floor(edge - TOAST_EDGE_GAP - stack - (px(root, '--top-bar-h') + TOAST_EDGE_GAP)))
      if (inset > room) {
        const cover = (lift: number) => {
          const bottom = edge - TOAST_EDGE_GAP - lift
          return Math.max(0, Math.min(r.bottom, bottom) - Math.max(r.top, bottom - stack))
        }
        inset = cover(room) < cover(0) ? room : 0
      }
      heights.set(key, inset)
      publish(name)
    }
    const schedule = () => {
      if (!frame) frame = requestAnimationFrame(apply)
    }
    apply()
    schedule() // again once the shell has measured its own insets (parents' effects run after ours)
    const ro = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(schedule)
    ro?.observe(el)
    ro?.observe(document.body)
    // The action also moves without resizing anything observable: rows removed above it on a page
    // that still fills the screen (body keeps its min-height). A toast appearing is a DOM change
    // too, so the inset is always fresh, and sized to the real toast, when one shows.
    const mo = typeof MutationObserver === 'undefined' ? null : new MutationObserver(schedule)
    mo?.observe(document.body, { childList: true, subtree: true })
    addEventListener('scroll', schedule, { passive: true })
    addEventListener('resize', schedule)
    return () => {
      cancelAnimationFrame(frame)
      ro?.disconnect()
      mo?.disconnect()
      removeEventListener('scroll', schedule)
      removeEventListener('resize', schedule)
      heights.delete(key)
      publish(name)
    }
  }, [el, active])
}

export function useTopBarInset(ref: RefObject<HTMLElement | null>, active = true) {
  usePublishedHeight(ref, '--top-bar-h', active)
}
