/**
 * Overlay stack: every open sheet / dialog / inline editor that should be
 * dismissed by the Android back button registers here. The back button closes
 * the top-most entry first; only when the stack is empty does it navigate.
 *
 *   useOverlay(open, () => setOpen(false))          // inside any overlay component
 *   const remove = pushOverlay(() => exitEditMode()) // imperative (e.g. edit mode)
 *
 * <Sheet> and <ConfirmDialog> already do this. Use it for anything else that
 * behaves like a layer (full-screen pickers, a NumberPad docked over the page, edit mode).
 */
import { useEffect, useRef } from 'react'

interface Entry {
  id: number
  close: () => void
}

const stack: Entry[] = []
let seq = 0

/** Register a layer. Returns a function that removes it (call it when the layer closes itself). */
export function pushOverlay(close: () => void): () => void {
  const entry: Entry = { id: ++seq, close }
  stack.push(entry)
  return () => {
    const i = stack.findIndex((e) => e.id === entry.id)
    if (i >= 0) stack.splice(i, 1)
  }
}

/** Close the top-most layer. Returns false when there was nothing to close. */
export function closeTopOverlay(): boolean {
  const top = stack[stack.length - 1]
  if (!top) return false
  top.close()
  return true
}

export function overlayCount(): number {
  return stack.length
}

/** Keeps a layer registered while `open` is true. `close` may change between renders. */
export function useOverlay(open: boolean, close: () => void) {
  const closeRef = useRef(close)
  closeRef.current = close
  useEffect(() => {
    if (!open) return
    return pushOverlay(() => closeRef.current())
  }, [open])
}
