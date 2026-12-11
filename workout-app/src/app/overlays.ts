/**
 * Overlay stack: every open sheet / dialog / inline editor that should be
 * dismissed by "back" registers here. Back closes the top-most entry first;
 * only when the stack is empty does it navigate.
 *
 *   useOverlay(open, () => setOpen(false))          // inside any overlay component
 *   const remove = pushOverlay(() => exitEditMode()) // imperative (e.g. edit mode)
 *
 * <Sheet> and <ConfirmDialog> already do this. Use it for anything else that
 * behaves like a layer (full-screen pickers, a NumberPad docked over the page, edit mode).
 * While any layer is registered the Toaster shows action toasts (Undo) at the top, so they
 * never sit on a layer's bottom actions (`useAnyOverlayOpen`, `subscribeOverlays`).
 *
 * Back comes from the Android back button on native (backButton.ts) and from
 * the browser / PWA back gesture on the web: navigation.ts keeps one history
 * entry above the page while this stack is non-empty and closes the top layer
 * when that entry is popped.
 */
import { useEffect, useRef, useSyncExternalStore } from 'react'
import { connectOverlays, syncOverlayEntry } from './navigation'

interface Entry {
  id: number
  close: () => void
  /** Asked to close by back; not counted while its owner re-renders. */
  closing: boolean
  release?: ReturnType<typeof setTimeout>
}

const stack: Entry[] = []
let seq = 0
const listeners = new Set<() => void>()

function add(close: () => void): Entry {
  const entry: Entry = { id: ++seq, close, closing: false }
  stack.push(entry)
  syncOverlayEntry()
  notify()
  return entry
}

function remove(entry: Entry) {
  clearTimeout(entry.release)
  const i = stack.findIndex((e) => e.id === entry.id)
  if (i >= 0) stack.splice(i, 1)
  syncOverlayEntry()
  notify()
}

function notify() {
  for (const l of listeners) l()
}

/** Register a layer. Returns a function that removes it (call it when the layer closes itself). */
export function pushOverlay(close: () => void): () => void {
  const entry = add(close)
  return () => remove(entry)
}

/**
 * Close the top-most layer that is not already closing. Returns false when
 * there was nothing to close. A layer that is still registered shortly after
 * (it refused, or it only stepped back like onboarding) counts again.
 */
export function closeTopOverlay(): boolean {
  for (let i = stack.length - 1; i >= 0; i--) {
    const top = stack[i]
    if (top.closing) continue
    top.closing = true
    top.release = setTimeout(() => settle(top), 400)
    top.close()
    return true
  }
  return false
}

function settle(entry: Entry) {
  if (!entry.closing) return
  entry.closing = false
  if (stack.includes(entry)) syncOverlayEntry()
}

export function overlayCount(): number {
  return stack.reduce((n, e) => (e.closing ? n : n + 1), 0)
}

connectOverlays({ count: overlayCount, closeTop: closeTopOverlay })

/** True while any layer is registered (a sheet, a dialog, a docked keypad, a step of a flow). */
export function anyOverlayOpen(): boolean {
  return stack.length > 0
}

/** Called whenever a layer opens or closes. Returns the unsubscribe function. */
export function subscribeOverlays(listener: () => void): () => void {
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

/** Re-renders when the first layer opens or the last one closes (e.g. the Toaster moves action toasts). */
export function useAnyOverlayOpen(): boolean {
  return useSyncExternalStore(subscribeOverlays, anyOverlayOpen, () => false)
}

/** Keeps a layer registered while `open` is true. `close` may change between renders. */
export function useOverlay(open: boolean, close: () => void) {
  const closeRef = useRef(close)
  closeRef.current = close
  const entryRef = useRef<Entry | null>(null)
  useEffect(() => {
    if (!open) return
    const entry = add(() => closeRef.current())
    entryRef.current = entry
    return () => {
      entryRef.current = null
      remove(entry)
    }
  }, [open])
  // The owner re-rendered after a back press but the layer is still open (e.g. a step back
  // inside a flow): it is a live layer again.
  useEffect(() => {
    const entry = entryRef.current
    if (entry?.closing) {
      clearTimeout(entry.release)
      settle(entry)
    }
  })
}
