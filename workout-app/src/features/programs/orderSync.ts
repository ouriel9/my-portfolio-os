/**
 * Local order vs stored order for SortableList (pure; tested in orderSync.test.ts).
 *
 * Each move is written at once, but the store reports writes back later through
 * a live query, possibly one write behind: after two quick ArrowUp presses it can
 * still report the order from the first press. Adopting that would undo the
 * second move, and the next press would start from the stale position. So while
 * a committed order is on its way, stored orders that are only an older
 * arrangement of the same rows are ignored. A stored order with different rows
 * (one was added or removed) is always adopted.
 */

export interface OrderSync {
  /** Ids in the order shown. */
  order: string[]
  /** Key of the stored order last adopted. */
  seen: string
  /** Key of the last committed order the store has not reported back yet. */
  pending: string | null
}

export const orderKey = (ids: readonly string[]) => ids.join('|')

const sameMembers = (a: readonly string[], b: readonly string[]) =>
  a.length === b.length && orderKey([...a].sort()) === orderKey([...b].sort())

export function initOrderSync(ids: readonly string[]): OrderSync {
  return { order: [...ids], seen: orderKey(ids), pending: null }
}

/**
 * Reconcile with the stored order. Returns `s` itself when nothing changes, so it
 * can run on every render. While dragging, the local order is kept.
 */
export function receiveStored(s: OrderSync, stored: readonly string[], dragging: boolean): OrderSync {
  const key = orderKey(stored)
  if (s.pending !== null && key !== s.pending) {
    // An earlier write of ours (or the order before it) catching up: wait for the last one.
    if (sameMembers(stored, s.pending.split('|'))) return s
    // Rows were added or removed meanwhile: that is newer than anything pending.
    return dragging ? { ...s, seen: key, pending: null } : { order: [...stored], seen: key, pending: null }
  }
  if (s.pending !== null) {
    // The store caught up with the last commit; the local order already matches it unless a drag is under way.
    return { order: dragging ? s.order : [...stored], seen: key, pending: null }
  }
  if (key === s.seen || dragging) return s
  return { order: [...stored], seen: key, pending: null }
}

/**
 * A local move (key press or drop). `write` says whether it must be saved: not
 * when it equals what is already stored or already on its way.
 */
export function commitOrder(s: OrderSync, next: readonly string[]): { state: OrderSync; write: boolean } {
  const key = orderKey(next)
  const base = s.pending ?? s.seen
  if (key === base) return { state: { ...s, order: [...next] }, write: false }
  return { state: { ...s, order: [...next], pending: key }, write: true }
}

/** The write of `key` failed: if it was the last one, show the stored order again. */
export function failCommit(s: OrderSync, key: string, stored: readonly string[]): OrderSync {
  if (s.pending !== key) return s
  return { order: [...stored], seen: orderKey(stored), pending: null }
}
