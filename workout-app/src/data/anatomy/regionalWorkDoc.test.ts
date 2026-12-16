// @vitest-environment node
/**
 * The 44 default maps against the research tables they were transcribed from
 * (docs/v3-research/regional-work.md §5, "[reg §5]"). Every level, isometric flag and cited source
 * must match, or the difference must be one this file names with its reason. The deliberate level
 * changes are the ALIGNMENTS of derived-lists.md; the rest are listed below.
 */
import { describe, expect, it } from 'vitest'
import { DEFAULT_WORK_MAPS } from './workMaps'
import { REGIONS } from './regions'
import { isSourceKey } from './sources'

const DOC = Object.values(
  import.meta.glob<string>('../../../docs/v3-research/regional-work.md', { eager: true, query: '?raw', import: 'default' }),
)[0]

/** The doc's group shorthands, as the maps expand them. */
const GROUPS: Record<string, string[]> = {
  Vasti: ['VL', 'VM', 'VI'],
  'Tri(all)': ['TriLong', 'TriLat', 'TriMed'],
  Bic: ['BicL', 'BicS'],
  Gas: ['GasM', 'GasL'],
  'Lat(all)': ['LatU', 'LatM', 'LatL'],
  RA: ['RAu', 'RAl'],
}

/** Departures from [reg §5], each with its reason. Level changes come from derived-lists.md. */
const KNOWN: Record<string, string[]> = {
  // derived-lists.md "Levels aligned to today's lists"
  'face-pull': ['TrapM 3->2', 'Infra 2->3', '+TMin3', 'DeltL iso', 'TrapM iso', 'TrapL iso', 'Rhom iso'], // + holding the elbows high is a hold; D65: the blades stay forward, so the retractors hold
  'seated-cable-row': ['TrapM 3->2', 'BicL 1->2', 'BicS 1->2', 'ErL iso'], // the trunk is held upright
  'seated-dumbbell-curl': ['BR 1->2'],
  'preacher-curl-machine': ['BR 1->2'],
  'barbell-curl': ['BR 1->2'],
  'back-extension-45': ['AddMag 2->1'],
  'side-back-extension': ['QL 3->2'],
  'conventional-deadlift': ['AddMag 3->2', 'Rhom 1->2', 'Rhom iso'],
  'standing-overhead-press': ['PecC 1->2'],
  'seated-dumbbell-shoulder-press': ['PecC 1->2'],
  'barbell-bent-over-row': ['TrapM 3->2', 'BicL 1->2', 'BicS 1->2'],
  'one-arm-dumbbell-row': ['Rhom 2->3', 'BicL 1->2', 'BicS 1->2'],
  'cable-crossover': ['DeltA 1->2'],
  'hanging-leg-raise': ['RF 2->1'],
  // the pull-up keeps chest out; infraspinatus is drawn as the posterior cuff (with teres minor)
  'pull-up': ['PecA 2->1', '+TMin2'],
  'lat-pulldown': ['+TMin2'],
  'cable-reverse-fly': ['+TMin2', 'TrapM iso', 'Rhom iso'], // D65: the blades stay forward, so the retractors hold
  // "All entries isometric" in the row's own text
  plank: ['RAu iso', 'RAl iso', 'EO iso', 'IO iso'],
}

/** Sources a row lists that its default map does not cite, with the reason. */
const UNCITED: Record<string, string[]> = {
  'lat-pulldown': ['nct07360236'], // a registered trial with no results yet
  'leg-press-calf-raise': ['nunes2020'], // foot angle: cited by the toes-in / toes-out variants
}

const GRADE: Record<string, string> = { strong: 'A', moderate: 'B', weak: 'C', 'reasoning only': 'C' }

interface Row {
  id: string
  levels: Map<string, { w: number; iso: boolean }>
  grade: string
  sources: string[]
}

function rows(): Row[] {
  const lines = DOC.split('\n')
  const start = lines.findIndex((l) => l.startsWith('## 5. First-pass map'))
  const end = lines.findIndex((l) => l.startsWith('## 6.'))
  const out: Row[] = []
  for (const l of lines.slice(start, end)) {
    const m = l.match(/^\| \d+ \| `([^`]+)`/)
    if (!m) continue
    const cells = l.split('|').map((c) => c.trim())
    const levels = new Map<string, { w: number; iso: boolean }>()
    for (const [col, w] of [[3, 3], [4, 2], [5, 1]] as const) {
      for (const raw of cells[col].split(',').map((s) => s.trim()).filter(Boolean)) {
        const iso = /\(iso\)/.test(raw)
        const code = raw.replace(/\s*\(iso\)/, '').trim()
        for (const c of GROUPS[code] ?? [code]) levels.set(c, { w, iso })
      }
    }
    const ev = (cells[7].match(/\*\*([^*]+)\*\*/)?.[1] ?? '').toLowerCase()
    const sources = cells[8].split(',').map((s) => s.trim()).filter((s) => s && s !== 'none')
    out.push({ id: m[1], levels, grade: GRADE[ev] ?? `unknown grade "${ev}"`, sources })
  }
  return out
}

const codeOf = new Map<string, string>(REGIONS.map((r) => [r.id, r.code]))

describe('work maps against [reg §5]', () => {
  const doc = rows()

  it('reads all 44 rows of the research tables', () => {
    expect(doc.length).toBe(44)
    expect(new Set(doc.map((r) => r.id)).size).toBe(44)
    expect(DEFAULT_WORK_MAPS.length).toBe(44)
  })

  it('keeps every level and isometric flag, except the named departures', () => {
    const found: Record<string, string[]> = {}
    for (const row of doc) {
      const map = DEFAULT_WORK_MAPS.find((m) => m.exerciseId === row.id)
      expect(map, row.id).toBeDefined()
      const have = new Map<string, { w: number; iso: boolean }>()
      for (const r of map!.regions) {
        const code = codeOf.get(r.region)!
        if (!have.has(code)) have.set(code, { w: r.work, iso: r.mode === 'isometric' })
      }
      const diffs: string[] = []
      for (const [c, x] of row.levels) {
        const h = have.get(c)
        if (!h) diffs.push(`-${c}${x.w}`)
        else {
          if (h.w !== x.w) diffs.push(`${c} ${x.w}->${h.w}`)
          if (h.iso !== x.iso) diffs.push(`${c} iso`)
        }
      }
      for (const [c, h] of have) if (!row.levels.has(c)) diffs.push(`+${c}${h.w}`)
      if (diffs.length) found[row.id] = diffs.sort()
    }
    expect(found).toEqual(Object.fromEntries(Object.entries(KNOWN).map(([k, v]) => [k, [...v].sort()])))
  })

  it('grades each row as the research does ("weak" and "reasoning only" are both C under X6)', () => {
    const off = doc.flatMap((row) => {
      const map = DEFAULT_WORK_MAPS.find((m) => m.exerciseId === row.id)!
      // the spot-check (derived-lists.md) may only lower a grade, never raise it
      return map.evidence < row.grade ? [`${row.id}: ${row.grade} -> ${map.evidence}`] : []
    })
    expect(off).toEqual([])
  })

  it('cites every source a row lists, except the named ones', () => {
    const missing: Record<string, string[]> = {}
    for (const row of doc) {
      for (const s of row.sources) expect(isSourceKey(s), `${row.id}: ${s} is not in sources.ts`).toBe(true)
      const map = DEFAULT_WORK_MAPS.find((m) => m.exerciseId === row.id)!
      const cited = new Set<string>(map.regions.flatMap((r) => r.sources))
      const gone = row.sources.filter((s) => !cited.has(s))
      if (gone.length) missing[row.id] = gone
    }
    expect(missing).toEqual(UNCITED)
  })
})
