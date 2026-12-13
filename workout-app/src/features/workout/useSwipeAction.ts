/**
 * Horizontal swipe on a list row that reveals an action on the row's trailing
 * side: the row slides toward the inline-start edge (left in LTR, right in RTL),
 * the way mail and set lists delete on Android/iOS. Past ~35 % of the width the
 * action commits. Vertical scrolling is untouched (`touch-action: pan-y`), and a
 * click that ends a drag is swallowed so the cell under the finger doesn't fire.
 */
import { useEffect, useRef, useState, type PointerEvent as RPointerEvent, type MouseEvent as RMouseEvent } from 'react'

export function useSwipeAction(onCommit: () => void, rtl: boolean, disabled = false) {
  const [offset, setOffset] = useState(0)
  const [dragging, setDragging] = useState(false)
  const st = useRef({ id: -1, x0: 0, y0: 0, decided: false, active: false, dx: 0, width: 1, swallow: false })
  const commitTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)
  useEffect(() => () => clearTimeout(commitTimer.current), [])

  // Movement toward inline-start, as a signed screen offset.
  const clamp = (mx: number) => (rtl ? Math.max(0, mx) : Math.min(0, mx))

  const end = (el: HTMLElement) => {
    const s = st.current
    if (!s.active) {
      s.id = -1
      return
    }
    s.swallow = true
    setTimeout(() => (s.swallow = false), 0)
    setDragging(false)
    const past = Math.abs(s.dx) > s.width * 0.35
    const pointerId = s.id
    s.id = -1
    s.active = false
    if (past) {
      setOffset(rtl ? s.width : -s.width)
      commitTimer.current = setTimeout(() => {
        onCommit()
        setOffset(0)
      }, 140)
    } else setOffset(0)
    try {
      if (el.hasPointerCapture?.(pointerId)) el.releasePointerCapture(pointerId)
    } catch {
      /* already released */
    }
  }

  return {
    offset,
    dragging,
    handlers: {
      onPointerDown(e: RPointerEvent<HTMLElement>) {
        if (disabled || (e.pointerType === 'mouse' && e.button !== 0)) return
        st.current = { ...st.current, id: e.pointerId, x0: e.clientX, y0: e.clientY, decided: false, active: false, dx: 0, width: e.currentTarget.offsetWidth || 1 }
      },
      onPointerMove(e: RPointerEvent<HTMLElement>) {
        const s = st.current
        if (s.id !== e.pointerId) return
        const mx = e.clientX - s.x0
        const my = e.clientY - s.y0
        if (!s.decided) {
          if (Math.abs(mx) < 10 && Math.abs(my) < 10) return
          s.decided = true
          s.active = Math.abs(mx) > Math.abs(my) * 1.4 && clamp(mx) !== 0
          if (!s.active) return
          setDragging(true)
          try {
            e.currentTarget.setPointerCapture(e.pointerId)
          } catch {
            /* not capturable */
          }
        }
        if (!s.active) return
        s.dx = clamp(mx)
        setOffset(s.dx)
      },
      onPointerUp(e: RPointerEvent<HTMLElement>) {
        if (st.current.id === e.pointerId) end(e.currentTarget)
      },
      onPointerCancel(e: RPointerEvent<HTMLElement>) {
        const s = st.current
        if (s.id !== e.pointerId) return
        s.active = false
        s.id = -1
        setDragging(false)
        setOffset(0)
      },
      onClickCapture(e: RMouseEvent<HTMLElement>) {
        if (st.current.swallow || st.current.active) {
          e.preventDefault()
          e.stopPropagation()
        }
      },
    },
  }
}
