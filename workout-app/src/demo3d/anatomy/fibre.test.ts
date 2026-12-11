/**
 * Fibre direction within ±15° of the reference at the sample points ([ana §6.3] #3, V3-SPEC §8.7 #2),
 * for every baked muscle: once on the sheet itself, and once on the baked skin, both with the pattern
 * the shader draws (`pattern.ts`): a fibre line is an iso-line of s, so on the sheet it runs along
 * −∂s/∂v · S_u + ∂s/∂u · S_v, and on the skin along n × ∇s (∇s from the baked u and v), toward
 * increasing v. Also: the pec fan
 * converges toward the insertion, and the deltoid and rectus femoris feathers lean opposite ways on
 * the two sides of a raphe.
 */
import { describe, expect, it } from 'vitest'
import { type FibreCheck, MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { REST_POSE, anatomySheetSizes, buildMannequinGeometry } from '../rig/body'
import type { V3 } from '../rig/math'
import { geometrySlots } from './bake'
import { anatId, sideMuscles } from './ids'
import { type Band, bandsFor, patternAt } from './pattern'
import { type Sheet, buildSheet, sheetAt, sheetSize } from './sheet'

const TOL = 15

/**
 * Angle of a direction from the horizontal, in degrees (+ rising): seen from the front toward the
 * figure's side (`frontal`), or from the side toward the front (`sagittal`).
 */
function planeAngle(d: V3, side: 'l' | 'r', plane: FibreCheck['plane']): number {
  if (plane === 'sagittal') return (Math.atan2(d[1], d[2]) * 180) / Math.PI
  const lateral = side === 'l' ? d[0] : -d[0]
  return (Math.atan2(d[1], lateral) * 180) / Math.PI
}

/** Direction of the drawn fibre line on the sheet at (u, v). */
function drawnOnSheet(s: Sheet, bands: readonly Band[], u: number, v: number): V3 {
  const h = 0.004
  const a = sheetAt(s, u + h, v)
  const b = sheetAt(s, u - h, v)
  const c = sheetAt(s, u, v + h)
  const e = sheetAt(s, u, v - h)
  const Su = [0, 1, 2].map((k) => (a[k] - b[k]) / (2 * h))
  const Sv = [0, 1, 2].map((k) => (c[k] - e[k]) / (2 * h))
  const p = patternAt(bands, u, v)
  const sign = p.su < 0 ? -1 : 1
  return [0, 1, 2].map((k) => sign * (-p.sv * Su[k] + p.su * Sv[k])) as unknown as V3
}

const muscles = sideMuscles(REST_POSE.frames)
const sheets = muscles.map((m) => buildSheet(m, REST_POSE.frames))

describe('fibre direction', () => {
  for (const def of MUSCLE_DEFS) {
    for (const side of ['l', 'r'] as const) {
      const s = sheets.find((x) => x.muscle.def.id === def.id && x.muscle.side === side)!
      const bands = bandsFor(def, sheetSize(s))
      for (const c of def.fibreChecks) {
        it(`${def.id}.${side} on the sheet at u=${c.u}: ${c.angleDeg}° ± ${TOL}° (${c.plane ?? 'frontal'})`, () => {
          const a = planeAngle(drawnOnSheet(s, bands, c.u, c.v), side, c.plane)
          expect(Math.abs(a - c.angleDeg)).toBeLessThanOrEqual(TOL)
        })
      }
    }
  }

  it('the baked skin draws the same direction (the iso-lines of the pattern across the skin triangles)', () => {
    const g = buildMannequinGeometry()
    const sizes = anatomySheetSizes()
    const pos = g.attributes.position.array as Float32Array
    const S = geometrySlots(g.attributes as unknown as Record<string, { array: ArrayLike<number> }>)
    const index = g.index!.array
    // the full-weight triangles of each muscle side (a triangle can be full weight for two, one per slot),
    // with the slot that carries it, gathered once
    const trisOf = new Map<number, { t: number; slot: number }[]>()
    for (let t = 0; t < index.length; t += 3) {
      for (let slot = 0; slot < 4; slot++) {
        const id = S.id(index[t], slot)
        if (S.w(index[t], slot) !== 1) continue
        if (![1, 2].every((k) => S.id(index[t + k], slot) === id && S.w(index[t + k], slot) === 1)) continue
        const list = trisOf.get(id) ?? []
        list.push({ t, slot })
        trisOf.set(id, list)
      }
    }
    MUSCLE_DEFS.forEach((def, di) => {
      for (const side of ['l', 'r'] as const) {
        const id = anatId(di, side)
        const size = sizes.get(id)!
        const bands = bandsFor(def, size)
        // the window round the sample: 0.04 of the width, at least 1.5 cm (a narrow sheet such as the teres
        // major is about 3 cm across, a few triangles), and 0.12 of the length
        const du = Math.max(0.04, 0.015 / size.width)
        for (const c of def.fibreChecks) {
          const target = patternAt(bands, c.u, c.v)
          // average the iso-s direction over the full-weight triangles around (u, v); s is taken on the
          // branch of the pattern at the sample (s = ∂s/∂u · u + ∂s/∂v · v there), so a triangle across a
          // raphe still measures the baked (u, v) field itself
          const acc: [number, number, number] = [0, 0, 0]
          let n = 0
          for (const { t, slot } of trisOf.get(id) ?? []) {
            const vs = [index[t], index[t + 1], index[t + 2]]
            const uv = vs.map((i) => [S.u(i, slot), S.v(i, slot)])
            const cu = (uv[0][0] + uv[1][0] + uv[2][0]) / 3
            const cv = (uv[0][1] + uv[1][1] + uv[2][1]) / 3
            if (Math.abs(cu - c.u) > du || Math.abs(cv - c.v) > 0.12) continue
            const p = vs.map((i): V3 => [pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]])
            const e1: V3 = [p[1][0] - p[0][0], p[1][1] - p[0][1], p[1][2] - p[0][2]]
            const e2: V3 = [p[2][0] - p[0][0], p[2][1] - p[0][1], p[2][2] - p[0][2]]
            const g11 = e1[0] * e1[0] + e1[1] * e1[1] + e1[2] * e1[2]
            const g12 = e1[0] * e2[0] + e1[1] * e2[1] + e1[2] * e2[2]
            const g22 = e2[0] * e2[0] + e2[1] * e2[1] + e2[2] * e2[2]
            const det = g11 * g22 - g12 * g12
            if (det < 1e-14) continue
            // gradient of a per-vertex scalar in the triangle plane
            const grad = (f: number[]): V3 => {
              const d1 = f[1] - f[0]
              const d2 = f[2] - f[0]
              const a = (d1 * g22 - d2 * g12) / det
              const b = (d2 * g11 - d1 * g12) / det
              return [a * e1[0] + b * e2[0], a * e1[1] + b * e2[1], a * e1[2] + b * e2[2]]
            }
            const gu = grad(uv.map((x) => x[0]))
            const gv = grad(uv.map((x) => x[1]))
            const gs: V3 = [0, 1, 2].map((k) => target.su * gu[k] + target.sv * gv[k]) as unknown as V3
            const nrm: V3 = [e1[1] * e2[2] - e1[2] * e2[1], e1[2] * e2[0] - e1[0] * e2[2], e1[0] * e2[1] - e1[1] * e2[0]]
            // along the line s = const: n × ∇s, signed toward the insertion
            const dir: V3 = [nrm[1] * gs[2] - nrm[2] * gs[1], nrm[2] * gs[0] - nrm[0] * gs[2], nrm[0] * gs[1] - nrm[1] * gs[0]]
            const sign = dir[0] * gv[0] + dir[1] * gv[1] + dir[2] * gv[2] < 0 ? -1 : 1
            const l = Math.hypot(...dir) || 1
            for (let k = 0; k < 3; k++) acc[k] += (sign * dir[k]) / l
            n++
          }
          const name = `${def.id}.${side} u=${c.u}`
          expect(n, `${name}: skin triangles near the sample`).toBeGreaterThan(0)
          const angle = planeAngle(acc, side, c.plane)
          expect(Math.abs(angle - c.angleDeg), `${name}: ${angle.toFixed(1)}° vs ${c.angleDeg}°`).toBeLessThanOrEqual(TOL)
        }
      }
    })
    // a mesh build and a pass over the skin: under 1 s alone, several times that on a busy runner
  }, 20_000)

  it('the fan converges: the pec sheet is much narrower near the insertion than across the belly', () => {
    const s = sheets[0]
    const width = (v: number) => {
      const a = sheetAt(s, 0, v)
      const b = sheetAt(s, 1, v)
      return Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2])
    }
    expect(width(0.95)).toBeLessThan(0.35 * width(0.2))
    expect(width(0.2)).toBeGreaterThan(0.12) // the origin spans clavicle, sternum and the aponeurosis
  })

  it('the feathers show: either side of a raphe the drawn fibres lean opposite ways (deltoid, rectus femoris)', () => {
    const lean = (defId: string, plane: FibreCheck['plane'], u: number) => {
      const s = sheets.find((x) => x.muscle.def.id === defId && x.muscle.side === 'l')!
      return planeAngle(drawnOnSheet(s, bandsFor(s.muscle.def, sheetSize(s)), u, 0.5), 'l', plane) + 90
    }
    // the acromial deltoid, seen from the side: about ±15° about the vertical
    const d1 = lean('deltoid', 'sagittal', 0.4)
    const d2 = lean('deltoid', 'sagittal', 0.44)
    expect(Math.sign(d1)).not.toBe(Math.sign(d2))
    expect(Math.abs(d1 - d2)).toBeGreaterThan(20)
    // the rectus femoris, seen from the front: the feather opens toward the knee
    const r1 = lean('quadriceps-femoris', 'frontal', 0.45)
    const r2 = lean('quadriceps-femoris', 'frontal', 0.55)
    expect(r1).toBeGreaterThan(0) // lateral half: down and out
    expect(r2).toBeLessThan(0) // medial half: down and in
  })
})
