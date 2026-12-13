// @vitest-environment jsdom
/**
 * StretchStill: the committed image(s) for an item and side, one accessible image named with the
 * side and the steps or arrows, a numbered strip in reading order, arrows in theme tokens, and
 * nothing at all for a text-only item.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { setLocale } from '@/i18n'
import { StretchStill, stretchArrowPath, stretchStillStrings } from './StretchStill'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let host: HTMLDivElement
let root: Root
beforeAll(() => setLocale('en'))
beforeEach(() => {
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  setLocale('en')
})

const render = (el: React.ReactElement) => act(() => root.render(el))

describe('StretchStill', () => {
  it('a single still for the side asked, named with that side', () => {
    render(<StretchStill item="half-kneeling-hip-flexor" side="right" label="Half-kneeling hip flexor stretch" size={280} />)
    const box = host.querySelector('[role="img"]') as HTMLElement
    expect(box.getAttribute('aria-label')).toBe('Half-kneeling hip flexor stretch, right side')
    expect(box.dataset.side).toBe('r')
    expect(box.style.width).toBe('280px')
    const imgs = host.querySelectorAll('img')
    expect(imgs).toHaveLength(1)
    expect(imgs[0].getAttribute('src')).toContain('half-kneeling-hip-flexor-r-1')
    expect(imgs[0].getAttribute('alt')).toBe('')
    expect(host.querySelector('svg')).toBeNull()
  })

  it('a strip: every frame in order, numbered, the steps said', () => {
    render(<StretchStill item={13} side="left" label="Thread the needle" />)
    const box = host.querySelector('[role="img"]') as HTMLElement
    expect(box.getAttribute('aria-label')).toBe('Thread the needle, left side, 2 steps in order')
    const frames = [...host.querySelectorAll('[data-frame]')] as HTMLElement[]
    expect(frames.map((f) => f.dataset.frame)).toEqual(['1', '2'])
    expect(frames.map((f) => f.textContent)).toEqual(['1', '2'])
    expect([...host.querySelectorAll('img')].map((i) => i.getAttribute('src'))).toEqual([
      expect.stringContaining('thread-the-needle-l-1'),
      expect.stringContaining('thread-the-needle-l-2'),
    ])
    expect(box.style.gridTemplateColumns).toContain('repeat(2')
  })

  it('an item without a side ignores it; an arrow still draws its arrows in theme tokens', () => {
    render(<StretchStill item="arm-circles" side="right" />)
    const box = host.querySelector('[role="img"]') as HTMLElement
    expect(box.dataset.side).toBe('x')
    expect(box.getAttribute('aria-label')).toBe(`${stretchStillStrings.en.still}, ${stretchStillStrings.en.arrows}`)
    const paths = [...host.querySelectorAll('svg path')]
    expect(paths.length).toBeGreaterThanOrEqual(4)
    expect(paths.map((p) => p.getAttribute('stroke'))).toContain('var(--color-ink)')
    expect(host.querySelector('svg')!.getAttribute('aria-hidden')).toBe('true')
  })

  it('a thumbnail shows the first frame alone, the name still says the steps', () => {
    render(<StretchStill item="inchworm" label="Inchworm" size={72} thumb />)
    expect(host.querySelectorAll('img')).toHaveLength(1)
    expect(host.querySelector('img')!.getAttribute('src')).toContain('inchworm-x-1')
    expect(host.querySelector('[data-frame]')!.textContent).toBe('')
    expect(host.querySelector('[role="img"]')!.getAttribute('aria-label')).toBe('Inchworm, 3 steps in order')
    render(<StretchStill item="arm-circles" thumb />)
    expect(host.querySelector('svg')).toBeNull()
  })

  it('in Hebrew', () => {
    setLocale('he')
    render(<StretchStill item="hip-90-90" label="מעבר 90/90" />)
    expect(host.querySelector('[role="img"]')!.getAttribute('aria-label')).toBe('מעבר 90/90, 3 שלבים לפי הסדר')
  })

  it('renders nothing for a text-only or unknown item', () => {
    render(<StretchStill item={16} side="left" />)
    expect(host.innerHTML).toBe('')
    render(<StretchStill item="no-such-stretch" />)
    expect(host.innerHTML).toBe('')
  })

  it('an arrow path has a head, and one at each end when it swings both ways', () => {
    const one = stretchArrowPath({ points: [[0.1, 0.5], [0.5, 0.6], [0.9, 0.5]], both: false })
    const both = stretchArrowPath({ points: [[0.1, 0.5], [0.5, 0.6], [0.9, 0.5]], both: true })
    expect(one.match(/M/g)).toHaveLength(2)
    expect(both.match(/M/g)).toHaveLength(3)
    expect(one.startsWith('M10,50L50,60L90,50')).toBe(true)
    expect(stretchArrowPath({ points: [[0.5, 0.5]], both: false })).toBe('')
  })
})
