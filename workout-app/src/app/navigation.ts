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
 *
 * Overlay entries (web / installed PWA only). The system back gesture there is
 * the browser's history.back(), so while any layer from overlays.ts is open
 * (sheet, dialog, docked keypad) ONE extra same-URL entry (`__fo`) sits on top
 * of the page:
 *   - back pops that entry → the top layer closes, the page stays;
 *   - a layer closed from the UI (X, scrim, swipe, a choice) consumes its entry
 *     with history.back() (that pop is ours and ignored);
 *   - navigating from inside a layer replaces the entry instead of pushing past
 *     it, and a replace waits until the entry is gone, so history never keeps a
 *     dead "page with a sheet" step;
 *   - the overlay entry does not count as in-app depth (canGoBack/goBack skip it);
 *   - a fragment navigation that lands while our own back is still in flight (a deep link or
 *     typed URL right after a reload left a stale overlay entry) is not undone: the back drops
 *     or pops the new entry, so once it lands that URL is navigated to again.
 * On Android (Capacitor) the native back button is handled by backButton.ts and
 * no overlay entries are used.
 */
import { Capacitor } from '@capacitor/core'
import { navigate } from 'wouter/use-hash-location'

type Stamped = { __fd?: number; __fo?: number } & Record<string, unknown>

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

/** True for the extra history entry that stands for open overlays (see header). */
export const isOverlayEntry = (state: unknown): boolean => typeof (state as Stamped | null)?.__fo === 'number'

/* ───────────────────────── Overlay entries (web) ───────────────────────── */

interface OverlayApi {
  /** Open layers that have not been asked to close yet. */
  count: () => number
  /** Close the top-most layer; false when there is none. */
  closeTop: () => boolean
}

let overlays: OverlayApi | null = null
let native: boolean | null = null
/** Our own history.back() is in flight; its popstate is not a user gesture. */
let pendingBack = false
let pendingTimer: ReturnType<typeof setTimeout> | undefined
/** Navigations that arrived while our back was in flight, run once it lands. */
let queued: Array<() => void> = []
/** A fragment navigation landed while our back was in flight: its URL, navigated to again once the back lands. */
let redirectTo: string | null = null
let syncQueued = false

const isNative = () => {
  if (native == null) {
    try {
      native = Capacitor.isNativePlatform()
    } catch {
      native = false
    }
  }
  return native
}

const overlayEntriesOn = () => tracking && overlays != null && !isNative()

/** overlays.ts registers its stack here (keeps the import one-way). */
export function connectOverlays(api: OverlayApi) {
  overlays = api
}

/** Re-check (in a microtask) that an overlay entry exists exactly while a layer is open. */
export function syncOverlayEntry() {
  if (syncQueued) return
  syncQueued = true
  queueMicrotask(() => {
    syncQueued = false
    if (!overlayEntriesOn() || pendingBack) return
    const open = overlays!.count() > 0
    const onTop = isOverlayEntry(history.state)
    if (open && !onTop) history.pushState({ __fo: 1 }, '')
    else if (!open && onTop) ownBack()
  })
}

function ownBack(then?: () => void) {
  if (then) queued.push(then)
  if (pendingBack) return
  pendingBack = true
  history.back()
  armSafetyNet()
}

/** If the traversal never reports back, do not hold navigations forever. */
function armSafetyNet() {
  clearTimeout(pendingTimer)
  pendingTimer = setTimeout(landed, 600)
}

function landed() {
  clearTimeout(pendingTimer)
  pendingBack = false
  redirectTo = null
  const run = queued
  queued = []
  for (const fn of run) fn()
  syncOverlayEntry()
}

/** Run a wouter navigation after the fact and tell wouter (it only listens to hashchange). */
function replay(apply: () => void) {
  const oldURL = location.href
  apply()
  const newURL = location.href
  if (oldURL !== newURL) dispatchEvent(new HashChangeEvent('hashchange', { oldURL, newURL }))
}

/* ───────────────────────── Tracking ───────────────────────── */

/** Starts tracking in-app depth. Idempotent. */
export function trackNavigation(): boolean {
  if (tracking || typeof window === 'undefined') return false
  tracking = true

  const push = history.pushState.bind(history)
  const replace = history.replaceState.bind(history)

  const doPush = (state: unknown, unused: string, url?: string | URL | null) => {
    knownDepth = (depthOf(history.state) ?? knownDepth) + 1
    lastWasPop = false
    push(withDepth(state, knownDepth), unused, url)
    lastLength = history.length
  }
  const doReplace = (state: unknown, unused: string, url?: string | URL | null) => {
    lastWasPop = false
    replace(withDepth(state, depthOf(history.state) ?? knownDepth), unused, url)
  }

  history.pushState = (state: unknown, unused: string, url?: string | URL | null) => {
    if (overlayEntriesOn() && !isOverlayEntry(state)) {
      if (pendingBack) return void queued.push(() => replay(() => history.pushState(state, unused, url)))
      if (isOverlayEntry(history.state)) {
        // Navigating from inside a layer: the new page takes the layer's entry (same depth as a push).
        knownDepth = depthOf(history.state) ?? knownDepth + 1
        lastWasPop = false
        replace(withDepth(state, knownDepth), unused, url)
        return
      }
    }
    doPush(state, unused, url)
  }
  history.replaceState = (state: unknown, unused: string, url?: string | URL | null) => {
    if (overlayEntriesOn() && !isOverlayEntry(state)) {
      // Replace the PAGE, not the layer's entry above it: drop that entry first, then replace.
      if (pendingBack || isOverlayEntry(history.state)) {
        return void ownBack(() => replay(() => history.replaceState(state, unused, url)))
      }
    }
    doReplace(state, unused, url)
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
    onOverlayPop(e.state, d === undefined)
  })

  // A reload while a sheet was open leaves us on a stale overlay entry.
  syncOverlayEntry()
  return true
}

/** `fresh`: the entry has no depth stamp yet, i.e. a fragment navigation just created it. */
function onOverlayPop(state: unknown, fresh: boolean) {
  if (pendingBack) {
    // A fragment navigation (a deep link, a typed URL, location.hash = …) landed while our own
    // back was in flight. The back then wins (Chrome drops the new entry; others pop it), so
    // once it lands the user's URL is navigated to again, as a new entry. If the browser
    // cancelled the back instead, the safety net lands and the URL is already right.
    if (fresh) return void (redirectTo = location.href)
    const target = redirectTo
    landed()
    if (target && location.href !== target) replay(() => history.pushState(null, '', target))
    return
  }
  if (!overlayEntriesOn()) return
  if (isOverlayEntry(state)) {
    // Forward onto an overlay entry whose layer is gone: step back off it.
    if (overlays!.count() === 0) ownBack()
    return
  }
  // The user went back off the overlay entry: close the top layer instead of leaving the page.
  if (overlays!.count() > 0) overlays!.closeTop()
  syncOverlayEntry()
}

/** True when the most recent location change came from history traversal (back/forward). */
export function isPopNavigation(): boolean {
  return lastWasPop
}

/** Depth of the page we are on (an overlay entry stands one above its page). */
function pageDepth(): number {
  const d = depthOf(history.state) ?? knownDepth
  return isOverlayEntry(history.state) ? d - 1 : d
}

export function canGoBack(): boolean {
  return pageDepth() > 0
}

export function goBack(fallback = '/') {
  if (canGoBack()) history.go(isOverlayEntry(history.state) ? -2 : -1)
  else navigate(fallback, { replace: true })
}
