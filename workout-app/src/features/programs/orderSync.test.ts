import { describe, expect, it } from 'vitest'
import { commitOrder, failCommit, initOrderSync, orderKey, receiveStored, type OrderSync } from './orderSync'
import { moveItem } from './model'

/** Press ArrowUp on `id` (what SortableList.move does). */
function up(s: OrderSync, id: string) {
  const from = s.order.indexOf(id)
  return commitOrder(s, moveItem(s.order, from, from - 1))
}

describe('orderSync', () => {
  const stored0 = ['a', 'b', 'c', 'd', 'e']

  it('keeps every quick key press when the store reports writes late', () => {
    let s = initOrderSync(stored0)
    const writes: string[][] = []
    for (let i = 0; i < 4; i++) {
      const r = up(s, 'e')
      expect(r.write).toBe(true)
      writes.push(r.state.order)
      s = r.state
      // The live query answers one write behind (and once with the original order).
      s = receiveStored(s, i === 0 ? stored0 : writes[i - 1], false)
      expect(s.order).toEqual(writes[i])
    }
    expect(s.order).toEqual(['e', 'a', 'b', 'c', 'd'])
    // The last write lands: adopted, nothing pending.
    s = receiveStored(s, writes[3], false)
    expect(s).toEqual({ order: ['e', 'a', 'b', 'c', 'd'], seen: orderKey(writes[3]), pending: null })
  })

  it('returns the same state when nothing changed (safe to run on every render)', () => {
    const s = initOrderSync(stored0)
    expect(receiveStored(s, [...stored0], false)).toBe(s)
    const moved = up(s, 'b').state
    expect(receiveStored(moved, stored0, false)).toBe(moved)
  })

  it('adopts outside changes when nothing is pending, but not mid-drag', () => {
    const s = initOrderSync(stored0)
    const other = ['b', 'a', 'c', 'd', 'e']
    expect(receiveStored(s, other, true)).toBe(s)
    expect(receiveStored(s, other, false).order).toEqual(other)
  })

  it('adopts a stored order with different rows even while a move is pending', () => {
    const s = up(initOrderSync(stored0), 'c').state // a c b d e, pending
    const removed = ['a', 'c', 'b', 'd']
    expect(receiveStored(s, removed, false)).toEqual({ order: removed, seen: orderKey(removed), pending: null })
    const added = ['a', 'c', 'b', 'd', 'e', 'f']
    expect(receiveStored(s, added, false).order).toEqual(added)
  })

  it('does not write a move back to what is already stored or on its way', () => {
    const s = initOrderSync(stored0)
    expect(commitOrder(s, stored0).write).toBe(false)
    const first = up(s, 'b') // b a c d e
    expect(commitOrder(first.state, first.state.order).write).toBe(false)
    // Moving back to the stored order while a write is on its way IS a new write.
    const back = commitOrder(first.state, stored0)
    expect(back.write).toBe(true)
    expect(back.state.pending).toBe(orderKey(stored0))
  })

  it('goes back to the stored order when the last write fails', () => {
    const r = up(initOrderSync(stored0), 'b')
    const key = orderKey(r.state.order)
    expect(failCommit(r.state, key, stored0)).toEqual(initOrderSync(stored0))
    // An older failed write is ignored once a newer one is pending.
    const r2 = up(r.state, 'c')
    expect(failCommit(r2.state, key, stored0)).toBe(r2.state)
  })
})
