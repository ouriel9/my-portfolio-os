// @vitest-environment jsdom
/**
 * 3.2.0 (requests §1, D62): the tennis score by sets.
 *  - A stored score opens as rows and is written back only when a number changes.
 *  - One tap per side: the keypad moves on to the other side, then to the loser's tiebreak points at 7–6.
 *  - A match tiebreak after level sets: the loser's points fill the winner's 10.
 *  - A score the rows cannot hold stays text, as it was.
 */
import { act, useState } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { setLocale } from '@/i18n'
import { TennisScoreInput } from './TennisScoreInput'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLElement
let writes: string[] = []

function Harness({ initial }: { initial: string }) {
  const [v, setV] = useState(initial)
  return (
    <TennisScoreInput
      value={v}
      onChange={(s) => {
        writes.push(s)
        setV(s)
      }}
    />
  )
}

async function show(initial: string) {
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => root!.render(<Harness initial={initial} />))
}
const button = (name: RegExp | string) => {
  const b = [...host.querySelectorAll<HTMLButtonElement>('button')].find((x) =>
    typeof name === 'string' ? (x.getAttribute('aria-label') ?? x.textContent) === name : name.test(x.getAttribute('aria-label') ?? x.textContent ?? ''),
  )
  if (!b) throw new Error(`no button ${name}`)
  return b
}
const key = (n: number) => {
  const b = [...host.querySelectorAll<HTMLButtonElement>('[role="radiogroup"] button')].find((x) => x.textContent === String(n))
  if (!b) throw new Error(`no key ${n}`)
  return b
}
const click = (b: HTMLElement) => act(async () => b.click())

describe('TennisScoreInput', () => {
  beforeEach(() => {
    setLocale('en')
    writes = []
  })
  afterEach(async () => {
    await act(async () => root?.unmount())
    host?.remove()
  })

  it('a stored score opens as rows and is not written back until a number changes', async () => {
    await show('7-6(5) 6-3')
    expect(button(/^Set 1, Me: 7$/)).toBeTruthy()
    expect(button(/^Set 1, Opponent’s tiebreak points: 5$/)).toBeTruthy()
    expect(button(/^Set 2, Opponent: 3$/)).toBeTruthy()
    expect(writes).toEqual([])
    // Opening a keypad and closing it writes nothing either.
    await click(button(/^Set 2, Me/))
    await click(button(/^Set 2, Me/))
    expect(writes).toEqual([])
    await click(button(/^Set 2, Opponent/))
    await click(key(4))
    expect(writes).toEqual(['7-6(5) 6-4'])
  })

  it('one tap per side, then the loser’s tiebreak points; a match tiebreak fills the winner’s 10', async () => {
    await show('')
    await click(button(/^Set 1, Me/))
    await click(key(6))
    await click(key(7))
    // 6–7: the keypad is on my tiebreak points now.
    await click(key(4))
    expect(writes.at(-1)).toBe('6-7(4)')
    await click(button('Add a set'))
    await click(key(6))
    await click(key(3))
    expect(writes.at(-1)).toBe('6-7(4) 6-3')
    await click(button('Add a match tiebreak'))
    await click(key(8))
    expect(writes.at(-1)).toBe('6-7(4) 6-3 8-10')
    // The last row goes.
    await click(button('Remove match tiebreak'))
    expect(writes.at(-1)).toBe('6-7(4) 6-3')
  })

  it('a score the rows cannot hold stays text; typing can go back to the rows', async () => {
    await show('6-4 2-1 ret.')
    const input = host.querySelector('input')!
    expect(input.value).toBe('6-4 2-1 ret.')
    expect(() => button('By sets')).toThrow()
    expect(writes).toEqual([])
    await act(async () => root!.unmount())
    root = null
    host.remove()
    await show('6-4')
    await click(button('Type score'))
    expect(host.querySelector('input')!.value).toBe('6-4')
    await click(button('By sets'))
    expect(button(/^Set 1, Opponent: 4$/)).toBeTruthy()
  })
})
