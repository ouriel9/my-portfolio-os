/**
 * True when the screen is narrow *in text units*: the viewport is less than
 * `maxRem` root-ems wide. Normal phones at 100 % text are 22.5–24.5 rem wide,
 * so the default (21 rem) switches on from roughly 110–115 % text scale (and
 * at 200 % everywhere). The docked timer and keypad use it to fold into a
 * compact layout, so the value being typed and the countdown both stay on screen.
 *
 * Re-evaluates on resize and when the root font size changes (OS / browser text
 * scale, or `document.documentElement.style.fontSize` in tests): one shared
 * 1 rem probe element is watched with a ResizeObserver.
 */
import { useSyncExternalStore } from 'react'

const listeners = new Set<() => void>()
let detach: (() => void) | null = null

function attach() {
  const notify = () => listeners.forEach((l) => l())
  window.addEventListener('resize', notify)
  let probe: HTMLSpanElement | null = null
  let ro: ResizeObserver | null = null
  if (typeof ResizeObserver !== 'undefined') {
    probe = document.createElement('span')
    probe.setAttribute('aria-hidden', 'true')
    probe.style.cssText = 'position:fixed;top:0;left:0;width:1rem;height:0;visibility:hidden;pointer-events:none'
    document.body.appendChild(probe)
    ro = new ResizeObserver(notify)
    ro.observe(probe)
  }
  detach = () => {
    window.removeEventListener('resize', notify)
    ro?.disconnect()
    probe?.remove()
    detach = null
  }
}

function subscribe(cb: () => void) {
  listeners.add(cb)
  if (listeners.size === 1 && typeof window !== 'undefined') attach()
  return () => {
    listeners.delete(cb)
    if (!listeners.size) detach?.()
  }
}

/** Viewport width in root ems. */
function widthRem(): number {
  if (typeof window === 'undefined') return 100
  const rem = parseFloat(getComputedStyle(document.documentElement).fontSize) || 16
  return Math.round((window.innerWidth / rem) * 100) / 100
}

export function useLargeText(maxRem = 21): boolean {
  return useSyncExternalStore(subscribe, widthRem, () => 100) < maxRem
}
