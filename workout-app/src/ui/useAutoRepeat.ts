/**
 * Press-and-hold auto-repeat for steppers and ±step keys (pointer based, no library).
 *
 *   const repeat = useAutoRepeat(() => setValue((v) => v + step))
 *   <button {...repeat}>+</button>
 *
 * Tap → one action on release (a scroll that starts on the button cancels it).
 * Hold → first repeat after `delay`, then every `interval`, accelerating after a few steps.
 * Keyboard (Enter/Space) → one action per press. Long-press context menus are suppressed.
 */
import { useEffect, useRef, type PointerEvent, type MouseEvent } from 'react'

export interface AutoRepeatOptions {
  delay?: number
  interval?: number
  fastInterval?: number
  accelerateAfter?: number
  disabled?: boolean
}

export function useAutoRepeat(
  action: () => void,
  { delay = 380, interval = 110, fastInterval = 50, accelerateAfter = 6, disabled }: AutoRepeatOptions = {},
) {
  const actionRef = useRef(action)
  actionRef.current = action
  const disabledRef = useRef(disabled)
  disabledRef.current = disabled
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)
  const repeats = useRef(0)
  const active = useRef(false)

  const stop = () => {
    clearTimeout(timer.current)
    timer.current = undefined
  }
  useEffect(() => stop, [])
  // A control that becomes disabled mid-hold (min/max reached) never gets its pointerup.
  useEffect(() => {
    if (disabled) {
      active.current = false
      stop()
    }
  }, [disabled])

  const tick = () => {
    if (disabledRef.current) return stop()
    actionRef.current()
    repeats.current += 1
    timer.current = setTimeout(tick, repeats.current > accelerateAfter ? fastInterval : interval)
  }

  return {
    onPointerDown(e: PointerEvent<HTMLElement>) {
      if (disabled || (e.pointerType === 'mouse' && e.button !== 0)) return
      active.current = true
      repeats.current = 0
      stop()
      timer.current = setTimeout(tick, delay)
    },
    onPointerUp() {
      if (!active.current) return
      active.current = false
      const wasRepeating = repeats.current > 0
      stop()
      if (!wasRepeating && !disabled) actionRef.current()
    },
    onPointerCancel() {
      active.current = false
      stop()
    },
    onPointerLeave() {
      if (!active.current) return
      active.current = false
      stop()
    },
    onClick(e: MouseEvent<HTMLElement>) {
      // detail === 0 → keyboard or assistive-tech activation (pointer taps are handled above).
      if (e.detail === 0 && !disabled) actionRef.current()
    },
    onContextMenu(e: MouseEvent<HTMLElement>) {
      e.preventDefault()
    },
  }
}
