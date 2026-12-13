// @vitest-environment jsdom
/**
 * Collapsible: closed by default with its summary, one tap opens and closes it, the header is an
 * accessible disclosure (aria-expanded / aria-controls, named by the title), the panel mounts its
 * children on the first open only and keeps them after closing.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { Collapsible, CollapsibleGroup } from './Collapsible'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
let root: ReturnType<typeof createRoot> | null = null
afterEach(() => {
  act(() => root?.unmount())
  root = null
  document.body.innerHTML = ''
})

function render(node: React.ReactNode) {
  const el = document.createElement('div')
  document.body.append(el)
  root = createRoot(el)
  act(() => root!.render(node))
  return el
}

const header = (el: HTMLElement, i = 0) => el.querySelectorAll<HTMLButtonElement>('button[aria-expanded]')[i]
const panelOf = (button: HTMLButtonElement) => document.getElementById(button.getAttribute('aria-controls')!)!

describe('Collapsible', () => {
  it('starts closed with its summary and does not mount the content', () => {
    let mounts = 0
    function Body() {
      mounts++
      return <p>body</p>
    }
    const el = render(
      <Collapsible title="דגשים" summary="השכמות לאחור" meta={9}>
        <Body />
      </Collapsible>,
    )
    const b = header(el)
    expect(b.getAttribute('aria-expanded')).toBe('false')
    expect(el.textContent).toContain('השכמות לאחור')
    expect(el.textContent).not.toContain('body')
    expect(mounts).toBe(0)
    // the panel is the region the header controls, named by the title alone
    const panel = panelOf(b)
    expect(panel.getAttribute('role')).toBe('region')
    expect(document.getElementById(panel.getAttribute('aria-labelledby')!)!.textContent).toBe('דגשים')
    expect(document.getElementById(b.getAttribute('aria-labelledby')!)!.textContent).toBe('דגשים')
    // the summary and the count describe the button
    const described = b.getAttribute('aria-describedby')!.split(' ').map((id) => document.getElementById(id)!.textContent)
    expect(described).toEqual(['השכמות לאחור', '9'])
    expect(panel.className).toContain('invisible')
  })

  it('opens and closes on one tap each, keeping the content mounted once opened', () => {
    let mounts = 0
    function Body() {
      mounts++
      return <p>body</p>
    }
    const changes: boolean[] = []
    const el = render(
      <Collapsible title="היסטוריה" summary="9 בדצמ׳" onOpenChange={(o) => changes.push(o)}>
        <Body />
      </Collapsible>,
    )
    const b = header(el)
    act(() => b.click())
    expect(b.getAttribute('aria-expanded')).toBe('true')
    expect(el.textContent).toContain('body')
    expect(el.textContent).not.toContain('9 בדצמ׳')
    expect(panelOf(b).className).toContain('visible')
    expect(panelOf(b).className).not.toContain('invisible')
    act(() => b.click())
    expect(b.getAttribute('aria-expanded')).toBe('false')
    expect(panelOf(b).className).toContain('invisible')
    expect(el.textContent).toContain('body') // still mounted, hidden
    expect(mounts).toBe(1)
    expect(changes).toEqual([true, false])
  })

  it('defaultOpen and a controlled open both start open; lazy={false} mounts a closed panel', () => {
    const el = render(
      <CollapsibleGroup>
        <Collapsible title="סטים" defaultOpen>
          <p>sets</p>
        </Collapsible>
        <Collapsible title="שיאים" open onOpenChange={() => {}}>
          <p>records</p>
        </Collapsible>
        <Collapsible title="מקורות" lazy={false}>
          <p>sources</p>
        </Collapsible>
      </CollapsibleGroup>,
    )
    expect(header(el, 0).getAttribute('aria-expanded')).toBe('true')
    expect(header(el, 1).getAttribute('aria-expanded')).toBe('true')
    expect(header(el, 2).getAttribute('aria-expanded')).toBe('false')
    expect(el.textContent).toContain('sets')
    expect(el.textContent).toContain('records')
    expect(el.textContent).toContain('sources')
    // the header is a heading (the page's outline), 56 px tall at least
    expect(header(el).parentElement!.tagName).toBe('H2')
    expect(header(el).className).toContain('min-h-14')
  })

  it('a controlled row follows its parent, not its own clicks', () => {
    const el = render(
      <Collapsible title="הדגמה" open={false} onOpenChange={() => {}}>
        <p>viewer</p>
      </Collapsible>,
    )
    act(() => header(el).click())
    expect(header(el).getAttribute('aria-expanded')).toBe('false')
    expect(el.textContent).not.toContain('viewer')
  })
})
