/**
 * The stretch stills (V3-SPEC §9.7): images rendered ONCE from the rig poses in clips/stretch by
 * scripts/stretch-stills.mjs and committed under src/assets/stretch-stills, so a stretch session
 * shows them offline with no WebGL. This module is the typed lookup: (item, side, frame) → image.
 *
 *   const still = stretchStill('half-kneeling-hip-flexor', 'left')
 *   still?.frames[0].url   // the image (Vite asset URL)
 *   still?.frames[0].arrows // motion arrows in image units, drawn by the app in theme colours
 *
 * Keys: the item's id (the research slug, docs/v3-research/stretching.md §6.1, which the stretch
 * catalogue uses as its exercise id), its research item number, or an alias added in
 * STRETCH_STILL_ALIASES when a catalogue id differs from the slug. Sides: the session's
 * 'left' / 'right' (WorkoutSet.side) or the still's own 'l' / 'r'; an item without a side ignores it,
 * and a sided item asked for no side shows its left.
 *
 * Every side is its own rendered pose (the right side is the mirrored POSE, never a flipped image),
 * so the stills read the same in RTL and LTR.
 */
import { STRETCH_STILL_DATA } from './stretchStills.data'

/** The side of an image: the item's side, or 'x' for an item without one. */
export type StretchStillSide = 'l' | 'r' | 'x'

/** How an item is shown (stretching.md §6.1 "Visual"): one still, a still with arrows, or a strip. */
export type StretchStillVisual = 'single' | 'arrow' | 'strip'

/** A motion arrow in image units (x, y in 0..1 of the square, y down). */
export interface StretchStillArrow {
  points: ReadonlyArray<readonly [number, number]>
  /** A head at both ends (a swing back and forth). */
  both: boolean
}

/** One generated image (the manifest row written by the generator). */
export interface StretchStillEntry {
  slug: string
  /** Item number in stretching.md §6.1. */
  item: number
  side: StretchStillSide
  /** 0-based frame of a strip (0 for a single still). */
  frame: number
  frames: number
  /** File name in src/assets/stretch-stills. */
  file: string
  /** Pixel size of the square image (CSS size × 2). */
  px: number
  bytes: number
  /** 'work' = the anatomy layer's work-map style; 'clay' = clay with the muscle tinted. */
  mode: 'work' | 'clay'
  /** What the image tints: atlas regions with their side (work) or muscles (clay). */
  tinted: readonly string[]
  arrows: readonly StretchStillArrow[]
}

export interface StretchStillFrame extends StretchStillEntry {
  url: string
}

export interface StretchStill {
  slug: string
  item: number
  visual: StretchStillVisual
  side: StretchStillSide
  frames: readonly StretchStillFrame[]
}

/**
 * Item numbers (§6.1) → slug and visual, for every item with a still. Items 16, 17 and 27–30 (the
 * on-court drills) are text only (§9.7) and have no entry. Items 3, 4, 7, 24 and 25 are drawn as the
 * owner's no-equipment versions (V3-SPEC decisions 32, 40): wall instead of the door frame, floor
 * instead of the bench, hands behind the thigh instead of a strap, a wall instead of a band.
 */
export const STRETCH_STILL_ITEMS: Readonly<Record<number, { slug: string; visual: StretchStillVisual }>> = {
  1: { slug: 'cross-body-shoulder', visual: 'single' },
  2: { slug: 'sleeper-modified', visual: 'single' },
  3: { slug: 'doorway-pec-low', visual: 'single' },
  4: { slug: 'kneeling-lat-bench', visual: 'single' },
  5: { slug: 'half-kneeling-hip-flexor', visual: 'single' },
  6: { slug: 'couch-stretch', visual: 'single' },
  7: { slug: 'supine-hamstring', visual: 'single' },
  8: { slug: 'figure-4', visual: 'single' },
  9: { slug: 'calf-wall-straight', visual: 'single' },
  10: { slug: 'calf-wall-bent', visual: 'single' },
  11: { slug: 'wrist-flexor', visual: 'single' },
  12: { slug: 'wrist-extensor', visual: 'single' },
  13: { slug: 'thread-the-needle', visual: 'strip' },
  14: { slug: 'hip-90-90', visual: 'strip' },
  15: { slug: 'cossack-squat', visual: 'strip' },
  18: { slug: 'leg-swing-sagittal', visual: 'arrow' },
  19: { slug: 'leg-swing-frontal', visual: 'arrow' },
  20: { slug: 'lunge-rotation', visual: 'strip' },
  21: { slug: 'arm-circles', visual: 'arrow' },
  22: { slug: 'worlds-greatest', visual: 'strip' },
  23: { slug: 'inchworm', visual: 'strip' },
  24: { slug: 'band-er-0', visual: 'arrow' },
  25: { slug: 'band-pull-apart', visual: 'arrow' },
  26: { slug: 'single-leg-balance', visual: 'single' },
  // 3.1.0: the items the weekly whole-body session added (docs/v31-research/stretch-40.md §5)
  31: { slug: 'neck-side', visual: 'single' },
  32: { slug: 'overhead-triceps', visual: 'single' },
  33: { slug: 'butterfly', visual: 'single' },
  34: { slug: 'supine-twist', visual: 'single' },
}

/**
 * Catalogue exercise ids that differ from the research slug → the slug. Empty while the stretch
 * catalogue uses the slugs as ids; add a row here if it renames an item (e.g. a no-equipment id).
 */
export const STRETCH_STILL_ALIASES: Readonly<Record<string, string>> = {}

const BY_SLUG = new Map<string, number>(Object.entries(STRETCH_STILL_ITEMS).map(([n, v]) => [v.slug, Number(n)]))

const URLS = import.meta.glob('../../assets/stretch-stills/*.webp', { eager: true, query: '?url', import: 'default' }) as Record<string, string>
const urlOf = (file: string) => URLS[`../../assets/stretch-stills/${file}`]

/** The research item number of an id, slug, alias or number (undefined if it has no still). */
export function stretchStillItem(key: string | number): number | undefined {
  if (typeof key === 'number') return STRETCH_STILL_ITEMS[key] ? key : undefined
  return BY_SLUG.get(STRETCH_STILL_ALIASES[key] ?? key)
}

const toSide = (side: 'left' | 'right' | 'l' | 'r' | null | undefined): 'l' | 'r' => (side === 'right' || side === 'r' ? 'r' : 'l')

/**
 * The still of an item for a side, its frames in order, or null when the item has no still (text
 * only, unknown, or not generated yet).
 */
export function stretchStill(key: string | number, side?: 'left' | 'right' | 'l' | 'r' | null): StretchStill | null {
  const item = stretchStillItem(key)
  if (item === undefined) return null
  const rows = STRETCH_STILL_DATA.filter((e) => e.item === item)
  if (!rows.length) return null
  const want: StretchStillSide = rows.some((e) => e.side === 'x') ? 'x' : toSide(side)
  const frames = rows
    .filter((e) => e.side === want)
    .sort((a, b) => a.frame - b.frame)
    .map((e) => ({ ...e, url: urlOf(e.file) }))
    .filter((f) => !!f.url)
  if (!frames.length) return null
  return { slug: STRETCH_STILL_ITEMS[item].slug, item, visual: STRETCH_STILL_ITEMS[item].visual, side: want, frames }
}

/** True when the item has a still (any side). */
export const hasStretchStill = (key: string | number) => stretchStill(key, 'l') !== null

/** Total bytes of the committed stills (for the budget test and the docs). */
export const stretchStillBytes = () => STRETCH_STILL_DATA.reduce((n, e) => n + e.bytes, 0)
