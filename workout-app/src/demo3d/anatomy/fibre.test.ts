/**
 * Fibre direction within ±15° of the reference at the sample points ([ana §6.3] #3, V3-SPEC §8.7):
 * once on the sheet itself, and once on the baked skin (the direction the shader draws: a fan's lines
 * are iso-lines of u, so they run along n × ∇u, toward increasing v). Also the fan converges toward the
 * insertion.
 */
import { describe, expect, it } from 'vitest'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { REST_POSE, buildMannequinGeometry } from '../rig/body'
import type { V3 } from '../rig/math'
import { anatId, sideMuscles } from './ids'
import { buildSheet, sheetAt, sheetFibreDir } from './sheet'

const TOL = 15

/** Frontal-plane angle toward the figure's side: + = rising, − = descending (left side: lateral = +x). */
function frontalAngle(d: V3, side: 'l' | 'r'): number {
  const lateral = side === 'l' ? d[0] : -d[0]
  return (Math.atan2(d[1], lateral) * 180) / Math.PI
}

const sheets = sideMuscles(REST_POSE.frames).map((m) => buildSheet(m, REST_POSE.frames))

describe('fibre direction', () => {
  for (const def of MUSCLE_DEFS) {
    for (const side of ['l', 'r'] as const) {
      const s = sheets.find((x) => x.muscle.def.id === def.id && x.muscle.side === side)!
      for (const c of def.fibreChecks) {
        it(`${def.id}.${side} on the sheet at u=${c.u}: ${c.angleDeg}° ± ${TOL}°`, () => {
          const a = frontalAngle(sheetFibreDir(s, c.u, c.v), side)
          expect(Math.abs(a - c.angleDeg)).toBeLessThanOrEqual(TOL)
        })
      }
    }
  }

  it('the baked skin draws the same direction (the iso-lines of u across the skin triangles)', () => {
    const g = buildMannequinGeometry()
    const pos = g.attributes.position.array as Float32Array
    const ID = g.attributes.aAnatId.array as Float32Array
    const W = g.attributes.aAnatW.array as Float32Array
    const UV = g.attributes.aAnatUV.array as Float32Array
    const index = g.index!.array
    const def = MUSCLE_DEFS[0]
    for (const side of ['l', 'r'] as const) {
      const id = anatId(0, side)
      for (const c of def.fibreChecks) {
        // average the iso-u direction over the full-weight triangles around (u, v)
        const acc: [number, number, number] = [0, 0, 0]
        let n = 0
        for (let t = 0; t < index.length; t += 3) {
          const vs = [index[t], index[t + 1], index[t + 2]]
          const slot = [0, 1].find((s) => vs.every((i) => ID[i * 2 + s] === id && W[i * 2 + s] === 1))
          if (slot === undefined) continue
          const uv = vs.map((i) => [UV[i * 4 + slot * 2], UV[i * 4 + slot * 2 + 1]])
          const cu = (uv[0][0] + uv[1][0] + uv[2][0]) / 3
          const cv = (uv[0][1] + uv[1][1] + uv[2][1]) / 3
          if (Math.abs(cu - c.u) > 0.05 || Math.abs(cv - c.v) > 0.12) continue
          const p = vs.map((i): V3 => [pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]])
          const e1: V3 = [p[1][0] - p[0][0], p[1][1] - p[0][1], p[1][2] - p[0][2]]
          const e2: V3 = [p[2][0] - p[0][0], p[2][1] - p[0][1], p[2][2] - p[0][2]]
          const g11 = e1[0] * e1[0] + e1[1] * e1[1] + e1[2] * e1[2]
          const g12 = e1[0] * e2[0] + e1[1] * e2[1] + e1[2] * e2[2]
          const g22 = e2[0] * e2[0] + e2[1] * e2[1] + e2[2] * e2[2]
          const det = g11 * g22 - g12 * g12
          if (det < 1e-14) continue
          // gradient of a per-vertex scalar in the triangle plane
          const grad = (k: 0 | 1): V3 => {
            const d1 = uv[1][k] - uv[0][k]
            const d2 = uv[2][k] - uv[0][k]
            const a = (d1 * g22 - d2 * g12) / det
            const b = (d2 * g11 - d1 * g12) / det
            return [a * e1[0] + b * e2[0], a * e1[1] + b * e2[1], a * e1[2] + b * e2[2]]
          }
          const gu = grad(0)
          const gv = grad(1)
          const nrm: V3 = [e1[1] * e2[2] - e1[2] * e2[1], e1[2] * e2[0] - e1[0] * e2[2], e1[0] * e2[1] - e1[1] * e2[0]]
          // along the line u = const: n × ∇u, signed toward the insertion
          const dir: V3 = [nrm[1] * gu[2] - nrm[2] * gu[1], nrm[2] * gu[0] - nrm[0] * gu[2], nrm[0] * gu[1] - nrm[1] * gu[0]]
          const sign = dir[0] * gv[0] + dir[1] * gv[1] + dir[2] * gv[2] < 0 ? -1 : 1
          const l = Math.hypot(...dir) || 1
          for (let k = 0; k < 3; k++) acc[k] += (sign * dir[k]) / l
          n++
        }
        expect(n, `${side} u=${c.u}: skin triangles near the sample`).toBeGreaterThan(0)
        const angle = frontalAngle(acc, side)
        expect(Math.abs(angle - c.angleDeg), `${side} u=${c.u}: ${angle.toFixed(1)}° vs ${c.angleDeg}°`).toBeLessThanOrEqual(TOL)
      }
    }
  })

  it('the fan converges: the sheet is much narrower near the insertion than across the belly', () => {
    const s = sheets[0]
    const width = (v: number) => {
      const a = sheetAt(s, 0, v)
      const b = sheetAt(s, 1, v)
      return Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2])
    }
    expect(width(0.95)).toBeLessThan(0.35 * width(0.2))
    expect(width(0.2)).toBeGreaterThan(0.12) // the origin spans clavicle, sternum and the aponeurosis
  })
})
