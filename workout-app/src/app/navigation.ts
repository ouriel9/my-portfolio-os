/**
 * In-app history depth, so "back" never leaves the app (hash routing: the first
 * entry may belong to another site, or be a cold start from a notification).
 *
 *   goBack('/history')   // history.back() when we navigated here in-app, else replace to fallback
 *   canGoBack()
 *
 * AppShell calls trackNavigation() once.
 */
import { navigate } from 'wouter/use-hash-location'

let depth = 0
let popping = false
let tracking = false
let lastPath = ''
let lastLength = 0
let lastWasPop = false

const currentPath = () => '/' + location.hash.replace(/^#?\/?/, '')

/** Starts tracking in-app depth. Idempotent. Returns true if this call started it. */
export function trackNavigation(): boolean {
  if (tracking || typeof window === 'undefined') return false
  tracking = true
  lastPath = currentPath()
  lastLength = history.length
  addEventListener('popstate', () => {
    popping = true
  })
  addEventListener('hashchange', () => {
    const p = currentPath()
    if (p === lastPath) return
    lastPath = p
    // pop → one level up; push (history grew) → one level down; replace → unchanged.
    if (popping) depth = Math.max(0, depth - 1)
    else if (history.length > lastLength) depth += 1
    lastLength = history.length
    lastWasPop = popping
    popping = false
  })
  return true
}

/** True when the most recent location change came from history traversal (back/forward). */
export function isPopNavigation(): boolean {
  return lastWasPop
}

export function canGoBack(): boolean {
  return depth > 0
}

export function goBack(fallback = '/') {
  if (depth > 0) history.back()
  else navigate(fallback, { replace: true })
}
