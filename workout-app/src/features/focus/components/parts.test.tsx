/**
 * The undo chip (spec §5: undo of the last tap is always one tap away): no timeout, one tap
 * undoes, and a step from before a reload gets the plain "Undo".
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import { UndoChip } from './parts'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLDivElement | null = null

function render(id: number | null, text: string) {
  const onUndo = vi.fn()
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() => root!.render(<UndoChip id={id} text={text} onUndo={onUndo} />))
  return { onUndo, chip: () => host!.querySelector<HTMLButtonElement>('button') }
}

beforeAll(() => setLocale('en'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = null
  host = null
  vi.useRealTimers()
})

describe('UndoChip', () => {
  it('stays until it is replaced or used (no timeout), and one tap undoes', () => {
    vi.useFakeTimers()
    const { onUndo, chip } = render(1, 'Set 1 logged')
    act(() => void vi.advanceTimersByTime(10 * 60_000))
    expect(chip()?.getAttribute('aria-label')).toBe('Undo: Set 1 logged')
    act(() => chip()!.click())
    expect(onUndo).toHaveBeenCalledTimes(1)
  })

  it('names nothing for a step from before a reload: the plain "Undo"', () => {
    const { chip } = render(0, '')
    expect(chip()?.getAttribute('aria-label')).toBe('Undo the last step')
    expect(chip()?.textContent).toBe('Undo')
  })

  it('is not there without a step to undo', () => {
    const { chip } = render(null, '')
    expect(chip()).toBeNull()
  })
})
