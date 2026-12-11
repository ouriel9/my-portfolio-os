import { describe, expect, it } from 'vitest'
import { STRETCH_ITEMS } from '@/data/stretches'
import { LIBRARY, selectableExercises } from '@/data/library'
import {
  availableStretchGroups,
  groupStretchByKind,
  routinesWithItem,
  sideRefText,
  STRETCH_KIND_ORDER,
  stretchedGroups,
  stretchResults,
} from './StretchModel'

describe('the Stretching chip list', () => {
  it('lists every stretch item with no query and no filter, and none is a strength item', () => {
    const all = stretchResults(STRETCH_ITEMS, 'he', '', [])
    expect(all).toHaveLength(STRETCH_ITEMS.length)
    expect(STRETCH_ITEMS.length).toBeGreaterThanOrEqual(30)
    // The strength library never sees them (nothing about it changes).
    const ids = new Set(selectableExercises([...LIBRARY, ...STRETCH_ITEMS]).map((e) => e.id))
    expect(STRETCH_ITEMS.some((e) => ids.has(e.id))).toBe(false)
  })

  it('finds an item by its Hebrew name, English name or alias', () => {
    expect(stretchResults(STRETCH_ITEMS, 'he', 'כתף', [])[0].id).toMatch(/shoulder|sleeper/)
    expect(stretchResults(STRETCH_ITEMS, 'en', 'hamstring', []).map((e) => e.id)).toContain('supine-hamstring')
    expect(stretchResults(STRETCH_ITEMS, 'he', 'hamstring', []).map((e) => e.id)).toContain('supine-hamstring')
    expect(stretchResults(STRETCH_ITEMS, 'en', 'zzzz-nothing', [])).toEqual([])
  })

  it('filters by the area stretched (OR inside the filter) and drops items with no stretched muscle', () => {
    const shoulders = stretchResults(STRETCH_ITEMS, 'he', '', ['shoulders'])
    expect(shoulders.length).toBeGreaterThan(0)
    expect(shoulders.every((e) => stretchedGroups(e).includes('shoulders'))).toBe(true)
    const two = stretchResults(STRETCH_ITEMS, 'he', '', ['shoulders', 'legs'])
    expect(two.length).toBeGreaterThan(shoulders.length)
    expect(shoulders.some((e) => e.kind === 'drill' && !e.stretched?.length)).toBe(false)
  })

  it('offers only the areas some item stretches, in the library group order', () => {
    const groups = availableStretchGroups(STRETCH_ITEMS)
    expect(groups.length).toBeGreaterThan(2)
    const order = ['chest', 'back', 'shoulders', 'arms', 'legs', 'core']
    expect(groups).toEqual(order.filter((g) => groups.includes(g as never)))
  })

  it('groups by kind in the section order and loses no item', () => {
    const grouped = groupStretchByKind(STRETCH_ITEMS)
    expect(grouped.map((g) => g.kind)).toEqual([...STRETCH_KIND_ORDER])
    expect(grouped.reduce((n, g) => n + g.items.length, 0)).toBe(STRETCH_ITEMS.length)
  })
})

describe('sideRefText', () => {
  it('lowercases the first word of an English phrase, not an acronym', () => {
    expect(sideRefText('The arm being pulled across', 'en')).toBe('the arm being pulled across')
    expect(sideRefText('PNF leg', 'en')).toBe('PNF leg')
    expect(sideRefText('היד שנמשכת', 'he')).toBe('היד שנמשכת')
  })
})

describe('routinesWithItem', () => {
  const r = (id: string, ids: string[], hidden?: boolean) => ({ id, hidden, exercises: ids.map((exerciseId) => ({ exerciseId })) })
  it('keeps the visible routines that hold the item', () => {
    const list = [r('a', ['x', 'y']), r('b', ['y'], true), r('c', ['z']), r('d', ['y'])]
    expect(routinesWithItem(list, 'y').map((x) => x.id)).toEqual(['a', 'd'])
    expect(routinesWithItem(list, 'nope')).toEqual([])
  })
})
