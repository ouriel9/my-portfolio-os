/**
 * What the anatomy views say about one exercise, as plain data (V3-SPEC §8.2, §10.3 rows 28–30): the
 * rows of "Muscles in this exercise", and what a tap on the figure opens. Pure: no three.js, no DOM.
 *
 * The map is the one that matches the exercise's clip (§8.2 rule 3, `clipWorkMap`). A custom exercise
 * (even one that "moves like" a library exercise) and an exercise without a matching map fall back to
 * its own primary / secondary lists (rule 5), with no evidence grades.
 */
import type { ExerciseDef, LocalizedText, MuscleId } from '@/core/types'
import {
  type DisplayRegion,
  type Evidence,
  type RegionId,
  type RegionalWorkMap,
  type SourceKey,
  type WorkSide,
  REGION_IDS,
  clipWorkMap,
  displayRegions,
  fallbackDisplay,
  regionDef,
  regionsOfMuscle,
} from '@/data/anatomy'

export type EvidenceStrength = 'strong' | 'moderate' | 'limited'

/** A → strong, B → moderate, C and D → limited (§10.3 row 29). */
export const evidenceStrength = (e: Evidence): EvidenceStrength => (e === 'A' ? 'strong' : e === 'B' ? 'moderate' : 'limited')

export interface MuscleRow {
  /** Stable key: region and side. */
  key: string
  region: RegionId
  name: LocalizedText
  side: WorkSide
  level: 1 | 2 | 3
  /** Level 1, isometric: drawn as an outline only. */
  stabiliser: boolean
  /** Limited or contested evidence (or a revealed reasoning split): hatched on the figure. */
  hatched: boolean
  deep: boolean
  evidence: Evidence | null
  contested: boolean
  note?: LocalizedText
  sources: readonly SourceKey[]
  rollUp: MuscleId | null
}

export interface ExerciseAnatomy {
  /** The cited map, or null (the v2 lists on the atlas). */
  map: RegionalWorkMap | null
  /** What the figure paints (the same data the rows show). */
  display: DisplayRegion[]
  /** Highest level first; ties keep the atlas order. */
  rows: MuscleRow[]
}

/** The atlas order of the regions (ties in the list keep it). */
const REGION_ORDER = new Map<string, number>(REGION_IDS.map((id, i) => [id, i]))
const orderOf = (r: RegionId) => REGION_ORDER.get(r) ?? 1e9

/** The map the figure shows for an exercise: only a library exercise's own clip has one. */
export function exerciseWorkMap(exercise: Pick<ExerciseDef, 'id' | 'custom'>): RegionalWorkMap | null {
  return exercise.custom ? null : clipWorkMap(exercise.id)
}

export function exerciseAnatomy(
  exercise: Pick<ExerciseDef, 'id' | 'custom' | 'primary' | 'secondary'>,
  opts: { showReasoningSplits: boolean },
): ExerciseAnatomy {
  const map = exerciseWorkMap(exercise)
  const display = map ? displayRegions(map, opts) : fallbackDisplay(exercise.primary, exercise.secondary)
  const rows = display.map((d): MuscleRow => {
    const w = map?.regions.find((r) => r.region === d.region && (r.side ?? 'both') === d.side)
    const def = regionDef(d.region)
    return {
      key: `${d.region}|${d.side}`,
      region: d.region,
      name: def.name,
      side: d.side,
      level: d.level,
      stabiliser: d.stabiliser,
      hatched: d.hatched,
      deep: d.deep,
      evidence: d.evidence,
      contested: d.contested,
      note: w?.note,
      sources: w?.sources ?? [],
      rollUp: def.rollUp,
    }
  })
  rows.sort((a, b) => b.level - a.level || orderOf(a.region) - orderOf(b.region))
  return { map, display, rows }
}

/** What a tap on the figure opens. */
export type RegionTarget =
  | { kind: 'row'; row: MuscleRow }
  /** A region with no part in this exercise. */
  | { kind: 'region'; region: RegionId; name: LocalizedText; deep: boolean }

/** The minimal tap result the page needs (the engine's `AnatomyHit`). */
export interface TapLike {
  region: RegionId | null
  side: 'l' | 'r' | null
  group: MuscleId | null
}

/**
 * The row under a tap: the tapped region (on the tapped side), else the strongest row of the tapped
 * v2 group, else the region itself with no part in the exercise. Null for empty space.
 */
export function targetForTap(rows: readonly MuscleRow[], hit: TapLike | null): RegionTarget | null {
  if (!hit) return null
  if (hit.region) {
    const row = rows.find((r) => r.region === hit.region && (r.side === 'both' || r.side === hit.side))
    if (row) return { kind: 'row', row }
    const def = regionDef(hit.region)
    return { kind: 'region', region: hit.region, name: def.name, deep: def.depth === 'deep' }
  }
  if (hit.group) {
    const row = rows.find((r) => r.rollUp === hit.group && (r.side === 'both' || r.side === hit.side))
    if (row) return { kind: 'row', row }
    const region = regionsOfMuscle(hit.group)[0]
    if (region) {
      const def = regionDef(region)
      return { kind: 'region', region, name: def.name, deep: def.depth === 'deep' }
    }
  }
  return null
}

/** A link that opens a source externally, or null when the source has none. */
export function sourceUrl(s: { url?: string; doi?: string; pmid?: string; pmcid?: string }): string | null {
  if (s.url) return s.url
  if (s.doi) return `https://doi.org/${s.doi}`
  if (s.pmcid) return `https://pmc.ncbi.nlm.nih.gov/articles/${s.pmcid}/`
  if (s.pmid) return `https://pubmed.ncbi.nlm.nih.gov/${s.pmid}/`
  return null
}
