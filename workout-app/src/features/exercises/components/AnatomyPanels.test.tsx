// @vitest-environment jsdom
/**
 * The region sheet (V3-SPEC §8.5, §10.3 row 30): level as a word, the evidence badge, the "not EMG"
 * note and the sources, each a link that names who wrote it, or leads with its title when the
 * research could not confirm the authors.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { sourceOf } from '@/data/anatomy'
import { exerciseAnatomy } from '../anatomyModel'
import { RegionSheet, rampFor } from './AnatomyPanels'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
let root: ReturnType<typeof createRoot> | null = null
afterEach(() => {
  act(() => root?.unmount())
  root = null
  document.body.innerHTML = ''
})

describe('RegionSheet', () => {
  it('shows the level, the evidence, the not-EMG note and each source by author, or by title when none is known', () => {
    const { rows } = exerciseAnatomy(
      { id: 'barbell-bench-press', custom: false, primary: ['chest'], secondary: [] },
      { showReasoningSplits: false },
    )
    const row = rows.find((r) => r.region === 'pec-major.sternocostal')!
    expect(row.sources).toContain('jek2022')
    expect(sourceOf('jek2022').authors).toBeNull()

    const el = document.createElement('div')
    document.body.append(el)
    root = createRoot(el)
    act(() => root!.render(<RegionSheet target={{ kind: 'row', row }} ramp={rampFor('#c2410c')} onClose={() => {}} />))

    const text = document.body.textContent ?? ''
    expect(text).toMatch(/גבוה|High/)
    expect(text).toMatch(/ראיות בינוניות|Moderate evidence/)
    expect(text).toMatch(/לא מדידת EMG|not EMG/)
    const links = [...document.querySelectorAll('a[href]')].map((a) => a.textContent ?? '')
    expect(links.length).toBe(row.sources.length)
    const jek = sourceOf('jek2022')
    expect(links.some((l) => l.startsWith(`${jek.title} (${jek.year})`))).toBe(true)
    const named = sourceOf(row.sources.find((k) => sourceOf(k).authors)!)
    expect(links.some((l) => l.startsWith(`${named.authors} ${named.year}. ${named.title}`))).toBe(true)
    expect(links.some((l) => /^\d{4}\./.test(l))).toBe(false)
  })
})
