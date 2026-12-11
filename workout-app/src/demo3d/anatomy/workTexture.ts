/**
 * The anatomy data texture (V3-SPEC §8.1): ONE RGBA8 texture, 80 texels wide.
 *
 * Rows 0–31: the work map. One 8 (u) × 4 (v) tile per muscle and side, 10 tiles across and 8 down
 * (80 tiles = 40 muscles × 2 sides), tile of id k at column k % 10, row ⌊k / 10⌋.
 *   R = work level 0–3 (ordinal; the only channel that is ever filtered, read with `texture()` and the
 *       tile coordinate clamped to texel centres so nothing bleeds from a neighbouring tile);
 *   G = evidence (bits 0–2: none / A / B / C / D), contested (bit 3), hatched (bit 4);
 *   B = stabiliser (bit 0), painted by the map (bit 1);
 *   A = deep (255).
 *   G, B and A are categories and are only read with `texelFetch` (no filtering).
 * Row 32: the v2 muscle groups (22 texels, `MUSCLES` order): R = primary / work level, G = secondary,
 *   B = hatched. It replaces the old `uPrim[22]` / `uSec[22]` uniform arrays (uniform limits, §8.1).
 * Rows 33–39: static per-muscle parameters, one texel per muscle id:
 *   33: line count, tendon fractions (proximal, distal), and the layer (A): 255 deep, 128 drawn on top of
 *       the muscle it covers (`coversAnother`), 0 otherwise;
 *   34: band count, the u where bands 0 and 1 end, the border groove width;
 *   35: bulge factor, belly thickness, peak v, peak u;
 *   36–38: per band (`pattern.ts`): architecture code, signed pennation factor (128 + 16·k), raphe
 *          position or count, and whether the band uses the muscle's pattern over the whole sheet;
 *   39: the inset region's box (u0, u1, v0, v1; `insetOf`: the medial head of the triceps), all 0
 *       without one: inside it the vertex shader takes the muscle's 4th state (its own line).
 *
 * Switching exercise rewrites the work-map rows only (~10 KB); nothing is rebuilt.
 * Pure data: the view wraps the bytes in a THREE.DataTexture.
 */
import { MUSCLES, type MuscleId } from '@/core/types'
import { type MuscleDef, coversAnother, insetOf } from '@/data/anatomy/muscles'
import { regionDef, regionsOfMuscle, type RegionId } from '@/data/anatomy/regions'
import type { DisplayRegion } from '@/data/anatomy/display'
import type { Evidence } from '@/data/anatomy/workMap'
import { MAX_MUSCLE_IDS, anatId } from './ids'
import { MAX_BANDS, type SheetSize, bandsFor } from './pattern'

export { ARCH_CODE, type SheetSize } from './pattern'

export const TILE_U = 8
export const TILE_V = 4
export const TILE_COLS = 10
export const TILE_ROWS = MAX_MUSCLE_IDS / TILE_COLS // 8
export const TEX_W = TILE_U * TILE_COLS // 80
export const WORK_ROWS = TILE_V * TILE_ROWS // 32
export const GROUP_ROW = WORK_ROWS // 32
export const PARAM_ROW = GROUP_ROW + 1 // 33 … 39
/** The first of the per-band rows. */
export const BAND_ROW = PARAM_ROW + 3 // 36, 37, 38
/** The inset region's box. */
export const INSET_ROW = BAND_ROW + MAX_BANDS // 39
export const PARAM_ROWS = 4 + MAX_BANDS
export const TEX_H = PARAM_ROW + PARAM_ROWS // 40
const GRADE_CODE: Record<Evidence, number> = { A: 1, B: 2, C: 3, D: 4 }
export const G_CONTESTED = 8
export const G_HATCHED = 16
export const B_STABILISER = 1
export const B_PAINTED = 2
/** Row 33, A: a deep muscle (dashed outline), and a muscle drawn on top of the one it covers. */
export const A_DEEP = 255
export const A_COVERS = 128

/** `MuscleDef.bulge` is stored in 1/63.75 steps up to this factor. */
export const BULGE_MAX_FACTOR = 4

export const createAnatomyData = () => new Uint8Array(TEX_W * TEX_H * 4)

export const tileOrigin = (id: number): [number, number] => [(id % TILE_COLS) * TILE_U, Math.floor(id / TILE_COLS) * TILE_V]
const texel = (x: number, y: number) => (y * TEX_W + x) * 4
const levelByte = (level: number) => Math.round((Math.max(0, Math.min(3, level)) / 3) * 255)

/** Where each atlas region lives: the muscle definition and side ids that hold it. */
export interface RegionHome {
  def: MuscleDef
  defIndex: number
  box: { u: readonly [number, number]; v: readonly [number, number] }
}
export function regionHomes(defs: readonly MuscleDef[]): Map<RegionId, RegionHome> {
  const out = new Map<RegionId, RegionHome>()
  defs.forEach((def, defIndex) => {
    for (const r of def.regions) out.set(r.id, { def, defIndex, box: { u: r.u, v: r.v ?? [0, 1] } })
  })
  return out
}

/** v2 muscles whose every region is drawn by a muscle sheet (they need no group-level fallback). */
export function sheetCoveredMuscles(defs: readonly MuscleDef[]): Set<MuscleId> {
  const homes = regionHomes(defs)
  const out = new Set<MuscleId>()
  for (const m of MUSCLES) {
    const regs = regionsOfMuscle(m)
    if (regs.length && regs.every((r) => homes.has(r))) out.add(m)
  }
  return out
}

/** Level of a region at texel row j (0 = origin end) with its optional split along the muscle. */
function levelAlong(d: DisplayRegion, vc: number, box: readonly [number, number]): number {
  if (!d.along) return d.level
  const t = (vc - box[0]) / (box[1] - box[0] || 1)
  if (d.along.middle !== undefined) return t < 1 / 3 ? d.along.proximal : t < 2 / 3 ? d.along.middle : d.along.distal
  return t < 0.5 ? d.along.proximal : d.along.distal
}

/**
 * Paint the work-map tiles (rows 0–31) and the v2 group row's work levels from display regions
 * (`displayRegions` or `fallbackDisplay`). Regions without a muscle sheet go to their v2 group.
 */
export function packWorkMap(data: Uint8Array, regions: readonly DisplayRegion[], defs: readonly MuscleDef[]): void {
  data.fill(0, 0, (GROUP_ROW + 1) * TEX_W * 4)
  const homes = regionHomes(defs)
  const covered = sheetCoveredMuscles(defs)
  const group = new Map<number, { level: number; hatched: boolean }>()
  // larger boxes first: a region inside a band (the medial head of the triceps, low in the long
  // head's band) is painted over it, as `regionAt` and the tap name it there
  const area = (d: DisplayRegion) => {
    const b = homes.get(d.region)?.box
    return b ? (b.u[1] - b.u[0]) * (b.v[1] - b.v[0]) : 0
  }
  const ordered = [...regions].sort((a, b) => area(b) - area(a))
  for (const d of ordered) {
    const home = homes.get(d.region)
    if (!home) {
      const m = regionDef(d.region).rollUp
      if (!m || covered.has(m)) continue
      const gi = MUSCLES.indexOf(m)
      const g = group.get(gi) ?? { level: 0, hatched: false }
      g.level = Math.max(g.level, d.level)
      g.hatched ||= d.hatched
      group.set(gi, g)
      continue
    }
    const ids = d.side === 'both' ? [anatId(home.defIndex, 'l'), anatId(home.defIndex, 'r')] : [anatId(home.defIndex, d.side)]
    const g = (d.evidence ? GRADE_CODE[d.evidence] : 0) | (d.contested ? G_CONTESTED : 0) | (d.hatched ? G_HATCHED : 0)
    const b = (d.stabiliser ? B_STABILISER : 0) | B_PAINTED
    const a = d.deep ? 255 : 0
    for (const id of ids) {
      const [ox, oy] = tileOrigin(id)
      for (let i = 0; i < TILE_U; i++) {
        const uc = (i + 0.5) / TILE_U
        if (uc < home.box.u[0] || uc > home.box.u[1]) continue
        for (let j = 0; j < TILE_V; j++) {
          const vc = (j + 0.5) / TILE_V
          if (vc < home.box.v[0] || vc > home.box.v[1]) continue
          const k = texel(ox + i, oy + j)
          data[k] = levelByte(levelAlong(d, vc, home.box.v))
          data[k + 1] = g
          data[k + 2] = b
          data[k + 3] = a
        }
      }
    }
  }
  for (const [gi, g] of group) {
    const k = texel(gi, GROUP_ROW)
    data[k] = levelByte(g.level)
    data[k + 1] = g.level > 0 ? 255 : 0 // present
    data[k + 2] = g.hatched ? 255 : 0
  }
}

/** Clay mode: the v2 highlight fades (0 … 1) into the group row. */
export function writeGroupHighlight(data: Uint8Array, prim: ArrayLike<number>, sec: ArrayLike<number>): void {
  for (let i = 0; i < MUSCLES.length; i++) {
    const k = texel(i, GROUP_ROW)
    data[k] = Math.round(Math.max(0, Math.min(1, prim[i])) * 255)
    data[k + 1] = Math.round(Math.max(0, Math.min(1, sec[i])) * 255)
    data[k + 2] = 0
    data[k + 3] = 0
  }
}

/** Static per-muscle parameters (rows 33–38). */
export function packParams(data: Uint8Array, defs: readonly MuscleDef[], sizes: ReadonlyMap<number, SheetSize>): void {
  defs.forEach((def, di) => {
    for (const side of ['l', 'r'] as const) {
      const id = anatId(di, side)
      const size = sizes.get(id) ?? { length: 0.2, width: 0.1 }
      const bands = bandsFor(def, size)
      let o = texel(id, PARAM_ROW)
      data[o] = Math.min(255, Math.round(def.fibreLines))
      data[o + 1] = Math.round(def.tendon.proximal * 255)
      data[o + 2] = Math.round(def.tendon.distal * 255)
      data[o + 3] = def.layer === 'deep' ? A_DEEP : coversAnother(def, defs) ? A_COVERS : 0
      o = texel(id, PARAM_ROW + 1)
      data[o] = bands.length
      data[o + 1] = Math.round((bands[0]?.u1 ?? 1) * 255)
      data[o + 2] = Math.round((bands[1]?.u1 ?? 1) * 255)
      data[o + 3] = Math.round(Math.min(1, 0.003 / Math.max(size.width, 0.01)) * 255) // border groove width in u
      o = texel(id, PARAM_ROW + 2)
      data[o] = Math.round(Math.max(0, Math.min(BULGE_MAX_FACTOR, def.bulge)) * (255 / BULGE_MAX_FACTOR))
      data[o + 1] = Math.round(Math.min(0.0255, def.belly.thickness) * 10000) // 0.1 mm steps
      data[o + 2] = Math.round(def.belly.peakV * 255)
      data[o + 3] = Math.round((def.belly.peakU ?? 0.5) * 255)
      for (let b = 0; b < MAX_BANDS; b++) {
        const band = bands[b]
        o = texel(id, BAND_ROW + b)
        if (!band) {
          data.fill(0, o, o + 4)
          continue
        }
        data[o] = band.arch
        data[o + 1] = Math.round(128 + band.k * 16)
        data[o + 2] = band.arch === 2 ? Math.round(band.raphe * 255) : band.raphe
        data[o + 3] = band.global ? 255 : 0
      }
      o = texel(id, INSET_ROW)
      const inset = insetOf(def)
      if (inset) {
        const [v0, v1] = inset.v ?? [0, 1]
        data.set([inset.u[0], inset.u[1], v0, v1].map((x) => Math.round(x * 255)), o)
      } else data.fill(0, o, o + 4)
    }
  })
}

/** The bands as the shader reads them back from the texture (tests). */
export function readBands(data: Uint8Array, id: number) {
  const p1 = texel(id, PARAM_ROW + 1)
  const n = data[p1]
  const ends = [data[p1 + 1] / 255, data[p1 + 2] / 255, 1]
  return Array.from({ length: n }, (_, b) => {
    const o = texel(id, BAND_ROW + b)
    const arch = data[o]
    return {
      u0: b === 0 ? 0 : ends[b - 1],
      u1: b === n - 1 ? 1 : ends[b],
      arch,
      k: (data[o + 1] - 128) / 16,
      raphe: arch === 2 ? data[o + 2] / 255 : data[o + 2],
      global: data[o + 3] > 127,
    }
  })
}

/* ───────────────────────── CPU mirrors of the shader reads (tests, hit info) ───────────────────────── */

/** The shader's clamped tile coordinate for R: texel space inside the tile, clamped to texel centres. */
export function clampedTileCoord(u: number, v: number): [number, number] {
  return [Math.min(TILE_U - 0.5, Math.max(0.5, u * TILE_U)), Math.min(TILE_V - 0.5, Math.max(0.5, v * TILE_V))]
}

/** Bilinear R (level 0 … 3) exactly as the shader samples it with LINEAR filtering. */
export function sampleLevel(data: Uint8Array, id: number, u: number, v: number): number {
  const [ox, oy] = tileOrigin(id)
  const [tu, tv] = clampedTileCoord(u, v)
  // LINEAR filtering around (ox + tu, oy + tv) in texel space (texel centres at +0.5)
  const x = ox + tu - 0.5
  const y = oy + tv - 0.5
  const x0 = Math.floor(x)
  const y0 = Math.floor(y)
  const fx = x - x0
  const fy = y - y0
  const r = (xx: number, yy: number) => data[texel(xx, yy)] / 255
  const x1 = Math.min(TEX_W - 1, x0 + 1)
  const y1 = Math.min(TEX_H - 1, y0 + 1)
  const top = r(x0, y0) * (1 - fx) + r(x1, y0) * fx
  const bot = r(x0, y1) * (1 - fx) + r(x1, y1) * fx
  return (top * (1 - fy) + bot * fy) * 3
}

/** The categorical channels at (u, v), as the shader's `texelFetch` reads them. */
export function fetchCategorical(data: Uint8Array, id: number, u: number, v: number) {
  const [ox, oy] = tileOrigin(id)
  const i = Math.min(TILE_U - 1, Math.max(0, Math.floor(u * TILE_U)))
  const j = Math.min(TILE_V - 1, Math.max(0, Math.floor(v * TILE_V)))
  const k = texel(ox + i, oy + j)
  const g = data[k + 1]
  const b = data[k + 2]
  return {
    grade: (['none', 'A', 'B', 'C', 'D'] as const)[g & 7] ?? 'none',
    contested: !!(g & G_CONTESTED),
    hatched: !!(g & G_HATCHED),
    stabiliser: !!(b & B_STABILISER),
    painted: !!(b & B_PAINTED),
    deep: data[k + 3] > 127,
  }
}
