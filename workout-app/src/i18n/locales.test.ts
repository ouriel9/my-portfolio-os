/**
 * 3.2 (D74): every UI string exists in Hebrew, English and French with the same shape, French is
 * translated (not a copy of the English) and follows French typography, and a fresh install opens
 * in Hebrew. tsc already fails on a missing key in a `defineStrings` dict; this also covers the
 * function arities, list lengths and placeholders, and the dicts built by hand.
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Locale } from '@/core/types'

type Dict = Record<Locale, unknown>

const MODULES = import.meta.glob<Record<string, unknown>>(['/src/**/*trings.ts', '/src/i18n/common.ts'], { eager: true })

const isDict = (v: unknown): v is Dict => !!v && typeof v === 'object' && 'en' in v && 'he' in v && 'fr' in v && typeof (v as Dict).en === 'object'

/** Every exported { en, he, fr } dict: [`file › export`, dict]. */
const DICTS: Array<[string, Dict]> = Object.entries(MODULES).flatMap(([file, mod]) =>
  Object.entries(mod)
    .filter(([, v]) => isDict(v))
    .map(([name, v]) => [`${file.replace('/src/', '')} › ${name}`, v as Dict] as [string, Dict]),
)

type Leaf = { path: string; value: unknown }
function leaves(v: unknown, path = ''): Leaf[] {
  if (v && typeof v === 'object' && !Array.isArray(v)) return Object.entries(v).flatMap(([k, x]) => leaves(x, path ? `${path}.${k}` : k))
  if (Array.isArray(v)) return v.flatMap((x, i) => leaves(x, `${path}[${i}]`))
  return [{ path, value: v }]
}

/** A leaf as text: a function is called with sample arguments (numbers 1 and 3, so both plural forms show). */
function texts(value: unknown): string[] {
  if (typeof value === 'string') return [value]
  if (typeof value !== 'function') return []
  const fn = value as (...a: unknown[]) => unknown
  const out: string[] = []
  for (const n of [1, 3]) {
    try {
      const r = fn(...Array.from({ length: fn.length }, (_, i) => (i === 0 ? n : `x${i}`)))
      if (typeof r === 'string') out.push(r)
    } catch {
      /* a helper that needs real arguments: its keys and arity are still checked */
    }
  }
  return out
}

const placeholders = (s: string) => [...s.matchAll(/\{(\w+)\}/g)].map((m) => m[1]).sort()

/**
 * French that may equal the English: names, loan words a French gym uses, units and symbols.
 * Anything else that is identical is an untranslated leftover.
 */
const SAME_IN_FRENCH = new Set([
  'Spotter', 'Garmin', 'Garmin Connect', 'Health Connect', 'Android', 'Samsung', 'Google', 'PNF', 'RPE', 'RIR', 'MET', 'FIT', 'CSV', 'JSON',
  'Superset', 'superset', 'Tennis', 'tennis', 'Simple', 'Double', 'Volume', 'volume', 'Tempo', 'tempo', 'Technique', 'technique', 'Note', 'Notes', 'Total', 'Distance', 'Zone', 'Zones', 'Calories', 'Message', 'Format', 'Version', 'Mobilité', 'Machine', 'Cardio', 'Biceps', 'Triceps', 'Quadriceps', 'Abdos',
  'Effort', 'Effort (RPE)', 'Effort × minutes', 'Effort {n}', 'Minutes', 'minutes', 'Minimum', 'Maximum', 'Segment', 'Segments', 'Rounds', 'Type', 'Muscles', 'Sources',
  'Records', 'Alternatives', 'Assistance', 'Date', 'Routines', 'Notifications', 'Exact', 'Obliques', 'Smith machine', 'Miles (mi)', 'Live Update', 'MET {met}',
  'Tempo {n}', '{side} {sec}', 'Compendium of Physical Activities', 'ex. Rowing à la machine',
  'Abdominaux', 'Pause', 'Contact', 'Record', 'Rotation', 'Activation', 'Dips', 'Set', 'Sets', 'Points', 'Score', 'Badminton', 'Squash', 'Padel', 'Yoga', 'Pilates', 'Golf', 'Football', 'Rugby', 'Hockey', 'Volley-ball', 'Basket-ball', 'Handball', 'Danse', 'Ski', 'Surf', 'Escalade', 'Bootcamp', 'Kayak', 'Elliptique', 'Live Updates', 'Long', 'Standard', 'Simple', 'Minimal', 'Normal', 'Moyen', 'Max', 'Min', 'Option', 'Options', 'Initiation',
])

const SYMBOLIC = /^[\s\d\p{P}\p{S}×–—…·]*$/u
/** Short codes and units: "kg", "1RM", "PR", "km/h", "A", "e1RM", "15 s". */
const CODE = /^[\s\d.,:/×%+−-]*(?:[A-Za-z]{1,3}|1RM|e1RM|kcal|bpm|km\/h|mph|lb|kg|km|mi|min|s|h)?[\s\d.,:/×%+−-]*$/

describe('UI strings in every language (D74)', () => {
  it('finds the dicts', () => {
    expect(DICTS.length).toBeGreaterThan(25)
  })

  it.each(DICTS)('%s: he and fr have the keys, arities, list lengths and placeholders of en', (_name, dict) => {
    const en = leaves(dict.en)
    for (const l of ['he', 'fr'] as const) {
      const other = new Map(leaves(dict[l]).map((x) => [x.path, x.value]))
      expect([...other.keys()].sort(), `${l} keys`).toEqual(en.map((x) => x.path).sort())
      for (const { path, value } of en) {
        const v = other.get(path)
        expect(typeof v, `${l}.${path}`).toBe(typeof value)
        if (typeof value === 'function') expect((v as (...a: unknown[]) => unknown).length, `${l}.${path} arity`).toBe((value as (...a: unknown[]) => unknown).length)
        if (typeof value === 'string') expect(placeholders(v as string), `${l}.${path} placeholders`).toEqual(placeholders(value))
      }
    }
  })

  it('French is translated: no French text is a copy of a longer English one', () => {
    const copies: string[] = []
    for (const [name, dict] of DICTS) {
      const fr = new Map(leaves(dict.fr).map((x) => [x.path, x.value]))
      for (const { path, value } of leaves(dict.en)) {
        if (typeof value !== 'string' || value !== fr.get(path)) continue
        if (SYMBOLIC.test(value) || CODE.test(value) || SAME_IN_FRENCH.has(value) || /\p{Script=Hebrew}/u.test(value)) continue
        copies.push(`${name} › ${path}: ${value}`)
      }
    }
    expect(copies).toEqual([])
  })

  it('French typography: ’ not \', « » not "", a no-break space before : ; ? !', () => {
    const bad: string[] = []
    for (const [name, dict] of DICTS) {
      for (const { path, value } of leaves(dict.fr)) {
        for (const s of texts(value)) {
          if (/\p{Script=Hebrew}/u.test(s)) continue // a Hebrew example ("לדוגמה: …") in every language
          const problems = [
            /'/.test(s) && 'straight apostrophe',
            /"/.test(s) && 'straight quotes',
            / [:;?!](?=\s|$)/.test(s) && 'plain space before : ; ? !',
            /[^\s\u00a0\u202f\d:][:](?=\s|$)/u.test(s) && 'no space before :',
            /[^\s\u00a0\u202f][;?!](?=\s|$)/u.test(s) && 'no space before ; ? !',
          ].filter(Boolean)
          if (problems.length) bad.push(`${name} › ${path}: ${problems.join(', ')}: ${s}`)
        }
      }
    }
    expect(bad).toEqual([])
  })

  it('no Hebrew or French text starts with a stray control character', () => {
    const bad: string[] = []
    for (const [name, dict] of DICTS)
      for (const l of ['he', 'en', 'fr'] as const)
        for (const { path, value } of leaves(dict[l])) for (const s of texts(value)) if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/.test(s)) bad.push(`${name} › ${l}.${path}`)
    expect(bad).toEqual([])
  })
})

describe('the first language (D74)', () => {
  afterEach(() => {
    localStorage.clear()
    vi.unstubAllGlobals()
    vi.resetModules()
  })

  const fresh = async () => {
    vi.resetModules()
    return import('@/i18n')
  }

  it('a fresh install opens in Hebrew, even on an English or French phone', async () => {
    localStorage.clear()
    vi.stubGlobal('navigator', { ...navigator, language: 'en-US', languages: ['en-US', 'fr-FR'] })
    const i18n = await fresh()
    expect(i18n.getLocale()).toBe('he')
  })

  it('a stored choice wins', async () => {
    localStorage.setItem('forma.locale', 'fr')
    expect((await fresh()).getLocale()).toBe('fr')
    localStorage.setItem('forma.locale', 'en')
    expect((await fresh()).getLocale()).toBe('en')
  })

  it('an install from before 3.2 without a stored choice keeps the phone rule (Hebrew phone → he, else en)', async () => {
    localStorage.setItem('forma.settings.mirror', '{}')
    vi.stubGlobal('navigator', { ...navigator, language: 'en-US', languages: ['en-US'] })
    expect((await fresh()).getLocale()).toBe('en')
    vi.stubGlobal('navigator', { ...navigator, language: 'he-IL', languages: ['he-IL', 'en-US'] })
    expect((await fresh()).getLocale()).toBe('he')
  })

  it('setLocale sets the direction and the number marks', async () => {
    const i18n = await fresh()
    const units = await import('@/core/units')
    i18n.setLocale('fr')
    expect(document.documentElement.dir).toBe('ltr')
    expect(document.documentElement.lang).toBe('fr')
    expect(units.formatNumber(82.5)).toBe('82,5')
    i18n.setLocale('he')
    expect(document.documentElement.dir).toBe('rtl')
    expect(units.formatNumber(82.5)).toBe('82.5')
  })
})
