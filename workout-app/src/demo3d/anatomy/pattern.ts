/**
 * The fibre pattern the shader draws, on the CPU: the bands of a sheet and the scalar `s` whose
 * iso-lines are the fibre lines ([ana §4.3], V3-SPEC §8.1). `workTexture.ts` packs these numbers
 * (quantised exactly as stored), the shader evaluates the same expressions, and the tests use this
 * file to check the drawn direction against the anatomy.
 *
 * A band is a whole-length region of the muscle (`bandsOf`). A band with its own architecture works in
 * its own u (0 … 1 across the band) and draws a groove where it starts; a band without one uses the
 * muscle's architecture over the whole sheet (`global`), so a fan stays one fan across its parts.
 * Within a band, s is
 *   parallel / fusiform / fan: u
 *   unipennate:   u + k·v
 *   bipennate:    |u − raphe| + k·v
 *   multipennate: |fract(u·n) − ½| / n + k·v
 * scaled by the band width, so the line spacing is the muscle's across all of its bands.
 */
import { type Architecture, type MuscleDef, bandsOf } from '@/data/anatomy/muscles'

export const MAX_BANDS = 3

/** The shader's architecture codes. */
export const ARCH_CODE = { parallel: 0, fusiform: 0, fan: 0, unipennate: 1, bipennate: 2, multipennate: 3 } as const

export interface SheetSize {
  /** Bind-pose fibre length (mid u) and width (mid v), metres. */
  length: number
  width: number
  /** The same for each band (`bandsOf`), measured at the band's own middle (`sheet.ts` `sheetSize`). */
  bands?: readonly { length: number; width: number }[]
}

export interface Band {
  u0: number
  u1: number
  /** 0 parallel / fusiform / fan, 1 unipennate, 2 bipennate, 3 multipennate. */
  arch: number
  /** Signed pennation factor in the band's own u per unit v. */
  k: number
  /** Bipennate: the raphe's u; multipennate: the raphe count. */
  raphe: number
  /** Uses the muscle's architecture over the whole sheet (no band-local u, no groove). */
  global: boolean
}

/** Quantisation of the stored values (bytes): k in 1/16 steps around 128, u in 1/255 steps. */
export const quantK = (k: number) => (Math.round(Math.min(255, Math.max(0, 128 + k * 16))) - 128) / 16
export const quantU = (u: number) => Math.round(Math.min(1, Math.max(0, u)) * 255) / 255

function archParams(a: Architecture, lengthOverWidth: number): { arch: number; k: number; raphe: number } {
  const pen = 'pennationDeg' in a ? a.pennationDeg : 0
  const k = Math.tan((pen * Math.PI) / 180) * lengthOverWidth
  const raphe = a.type === 'bipennate' ? quantU(a.raphe) : a.type === 'multipennate' ? a.raphes.length : 0
  return { arch: ARCH_CODE[a.type], k: quantK(k), raphe }
}

/** The bands of a muscle, with the values exactly as the texture stores them. */
export function bandsFor(def: MuscleDef, size: SheetSize): Band[] {
  const bands = bandsOf(def)
  if (bands.length > MAX_BANDS) throw new Error(`anatomy: ${def.id} has more than ${MAX_BANDS} whole-length regions`)
  const lw = size.length / Math.max(size.width, 1e-3)
  return bands.map((r, i) => {
    const u0 = i === 0 ? 0 : quantU(r.u[0])
    const u1 = i === bands.length - 1 ? 1 : quantU(bands[i + 1].u[0])
    const own = r.architecture
    // a band with its own pattern works in its own u: k = tan α · L_band / W_band
    const bs = size.bands?.[i]
    const blw = bs ? bs.length / Math.max(bs.width, 1e-3) : lw / Math.max(u1 - u0, 1e-3)
    const p = own ? archParams(own, blw) : archParams(def.architecture, lw)
    return { u0, u1, ...p, global: !own }
  })
}

/** Index of the band holding u (the shader's lookup). */
export function bandIndex(bands: readonly Pick<Band, 'u1'>[], u: number): number {
  for (let i = 0; i < bands.length - 1; i++) if (u <= bands[i].u1) return i
  return bands.length - 1
}

/**
 * The pattern scalar at (u, v) in whole-sheet units, and its partial derivatives. A fibre line is an
 * iso-line of s: it runs along (−∂s/∂v, ∂s/∂u) in (u, v), toward the insertion when ∂s/∂u > 0.
 */
export function patternAt(bands: readonly Band[], u: number, v: number): { s: number; su: number; sv: number; band: number } {
  const bi = bandIndex(bands, u)
  const b = bands[bi]
  const w = b.global ? 1 : Math.max(b.u1 - b.u0, 1e-3)
  const ul = b.global ? u : (u - b.u0) / w
  let f = ul
  let df = 1
  if (b.arch === 2) {
    f = Math.abs(ul - b.raphe)
    df = ul >= b.raphe ? 1 : -1
  } else if (b.arch === 3) {
    const n = Math.max(b.raphe, 1)
    const x = ul * n - Math.floor(ul * n)
    f = Math.abs(x - 0.5) / n
    df = x >= 0.5 ? 1 : -1
  }
  const k = b.arch === 0 ? 0 : b.k
  // s = w·(f(ul) + k·v); ∂ul/∂u = 1/w
  return { s: w * (f + k * v), su: df, sv: w * k, band: bi }
}
