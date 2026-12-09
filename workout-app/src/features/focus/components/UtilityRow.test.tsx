/**
 * The utility row (V3-WORKOUT-UX §3.1, §3.8): undo, details, more in reading order; for 4 s after a
 * step the whole row is one undo button with the caption; a step from before the screen opened, or
 * after the 4 s, shows the plain "Undo"; without anything to undo the button does nothing.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import { UNDO_CAPTION_MS, UtilityRow } from './UtilityRow'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLDivElement | null = null

function render(p: { canUndo: boolean; caption: string; stepAt: number | null }) {
  const onUndo = vi.fn()
  const onDetails = vi.fn()
  const onMore = vi.fn()
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() => root!.render(<UtilityRow {...p} onUndo={onUndo} onDetails={onDetails} onMore={onMore} haptics={false} />))
  const buttons = () => [...host!.querySelectorAll<HTMLButtonElement>('button')]
  return { onUndo, onDetails, onMore, buttons }
}

beforeAll(() => setLocale('en'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = null
  host = null
  vi.useRealTimers()
})

describe('UtilityRow', () => {
  it('is one undo button with the caption for 4 s after a step, then the three buttons', () => {
    vi.useFakeTimers()
    const { onUndo, buttons } = render({ canUndo: true, caption: 'Set 3 logged from the notification', stepAt: Date.now() })
    expect(buttons()).toHaveLength(1)
    expect(buttons()[0].textContent).toBe('Undo · Set 3 logged from the notification')
    act(() => buttons()[0].click())
    expect(onUndo).toHaveBeenCalledTimes(1)
    act(() => void vi.advanceTimersByTime(UNDO_CAPTION_MS + 50))
    expect(buttons().map((b) => b.dataset.utility)).toEqual(['undo', 'details', 'more'])
    expect(buttons()[0].textContent).toBe('Undo')
  })

  it('shows the plain row for a step from before the screen opened', () => {
    const { buttons, onDetails, onMore } = render({ canUndo: true, caption: '', stepAt: null })
    expect(buttons().map((b) => b.textContent)).toEqual(['Undo', 'Details', 'More'])
    act(() => buttons()[1].click())
    act(() => buttons()[2].click())
    expect(onDetails).toHaveBeenCalledTimes(1)
    expect(onMore).toHaveBeenCalledTimes(1)
  })

  it('does nothing without a step to undo', () => {
    const { buttons, onUndo } = render({ canUndo: false, caption: 'Set 1 logged', stepAt: Date.now() })
    expect(buttons()).toHaveLength(3)
    expect(buttons()[0].getAttribute('aria-disabled')).toBe('true')
    act(() => buttons()[0].click())
    expect(onUndo).not.toHaveBeenCalled()
  })
})
