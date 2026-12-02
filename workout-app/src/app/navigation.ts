/**
 * In-app history depth, so "back" never leaves the app (hash routing: the first
 * entry may belong to another site, or be a cold start from a notification).
 *
 *   goBack('/history')   // history.back() when there is an in-app entry behind us, else replace to fallback
 *   canGoBack()
 *   isPopNavigation()    // last location change came from back/forward (scroll restoration)
 *
 * Every history entry is stamped with its depth (`history.state.__fd`) by wrapping
 * pushState/replaceState (wouter calls them at navigation time). Plain fragment
 * navigations (location.hash = …) are stamped on hashchange. AppShell calls
 * trackNavigation() once.
 */
import { navigate } from 'wouter/use-hash-location'

type Stamped = { __fd?: number } & Record<string, unknown>

let tracking = false
let lastWasPop = false
let knownDepth = 0
let lastLength = 0

const depthOf = (state: unknown): number | undefined => {
  const d = (state as Stamped | null)?.__fd
  return typeof d === 'number' ? d : undefined
}
const withDepth = (state: unknown, d: number): Stamped =>
  state && typeof state === 'object' ? { ...(state as Stamped), __fd: d } : { __fd: d }

/** Starts tracking in-app depth. Idempotent. */
export function trackNavigation(): boolean {
  if (tracking || typeof window === 'undefined') return false
  tracking = true

  const push = history.pushState.bind(history)
  const replace = history.replaceState.bind(history)
  history.pushState = (state: unknown, unused: string, url?: string | URL | null) => {
    knownDepth = (depthOf(history.state) ?? knownDepth) + 1
    lastWasPop = false
    push(withDepth(state, knownDepth), unused, url)
    lastLength = history.length
  }
  history.replaceState = (state: unknown, unused: string, url?: string | URL | null) => {
    lastWasPop = false
    replace(withDepth(state, depthOf(history.state) ?? knownDepth), unused, url)
  }

  // Stamp the entry we started on (keeps its depth across reloads).
  knownDepth = depthOf(history.state) ?? 0
  replace(withDepth(history.state, knownDepth), '')
  lastLength = history.length

  // popstate fires before hashchange (and React may render the new route synchronously),
  // so the pop flag is decided here.
  addEventListener('popstate', (e: PopStateEvent) => {
    const d = depthOf(e.state)
    if (d !== undefined) {
      // Real back/forward to an entry we stamped.
      lastWasPop = true
      knownDepth = d
    } else {
      // Fragment navigation (location.hash = …): a new entry if history grew.
      lastWasPop = false
      knownDepth = history.length > lastLength ? knownDepth + 1 : knownDepth
      replace(withDepth(history.state, knownDepth), '')
    }
    lastLength = history.length
  })
  return true
}

/** True when the most recent location change came from history traversal (back/forward). */
export function isPopNavigation(): boolean {
  return lastWasPop
}

export function canGoBack(): boolean {
  return (depthOf(history.state) ?? knownDepth) > 0
}

export function goBack(fallback = '/') {
  if (canGoBack()) history.back()
  else navigate(fallback, { replace: true })
}
