/**
 * Rest quick entry for a loaded set logged without a weight (a press on the notification or the
 * watch): the load reads "—", not 0; − is out of the way; the first + puts in the starting load.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import { RestPanel, type RestPanelProps } from './RestPanel'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLDivElement | null = null

function render(props: Partial<RestPanelProps> = {}) {
  const onWeight = vi.fn()
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() =>
    root!.render(
      <RestPanel
        logType="weight_reps"
        perHand={false}
        number={1}
        warmup={false}
        values={{ weightKg: null, reps: 6, durationSec: null }}
        stepKg={2.5}
        startKg={20}
        onReps={() => undefined}
        onWeight={onWeight}
        onDuration={() => undefined}
        {...props}
      />,
    ),
  )
  const label = props.logType === 'bodyweight_reps' ? 'Added weight' : 'Weight'
  const weight = host.querySelector<HTMLElement>(`[role="spinbutton"][aria-label="${label}"]`)!
  const button = (name: string) => host!.querySelector<HTMLButtonElement>(`button[aria-label="${name}"]`)!
  return { onWeight, weight, minus: button(`Decrease ${label}`), plus: button(`Increase ${label}`) }
}

beforeAll(() => setLocale('en'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = null
  host = null
})

describe('RestPanel load without a weight', () => {
  it('shows a dash, speaks "No weight logged", and hides the − that has nowhere to go', () => {
    const { weight, minus } = render()
    expect(weight.textContent).toBe('—')
    expect(weight.getAttribute('aria-valuetext')).toBe('No weight logged')
    expect(weight.hasAttribute('aria-valuenow')).toBe(false)
    expect(minus.disabled).toBe(true)
    expect(minus.className).toContain('invisible')
  })

  it('first + puts in the starting load, not one step above 0', () => {
    const { plus, onWeight } = render()
    act(() => plus.click())
    expect(onWeight).toHaveBeenCalledWith(20)
  })

  it('a logged load shows its number with both buttons', () => {
    const { weight, minus } = render({ values: { weightKg: 60, reps: 6, durationSec: null } })
    expect(weight.getAttribute('aria-valuenow')).toBe('60')
    expect(minus.disabled).toBe(false)
    expect(minus.className).not.toContain('invisible')
  })

  it('bodyweight work without added load is "BW" (0), not unknown', () => {
    const { weight, minus } = render({ logType: 'bodyweight_reps', values: { weightKg: null, reps: 8, durationSec: null } })
    expect(weight.getAttribute('aria-valuenow')).toBe('0')
    expect(minus.className).not.toContain('invisible')
  })
})
