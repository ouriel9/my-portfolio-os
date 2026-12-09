/**
 * The anatomy bake on the real mannequin (V3-SPEC §8.1, §8.7 #1): every P1 muscle on both sides,
 * (u, v) in range inside the outline, left and right mirror each other, the slots never swap (no
 * conflicts: never more muscles needed at one spot than the four slots), the attachments sit on the
 * skin, covered and deep muscles stay where they belong, and the figure is still one skinned mesh with
 * today's vertex count.
 */
import { beforeAll, describe, expect, it } from 'vitest'
import type * as THREE from 'three'
import { MUSCLE_DEFS, coversAnother } from '@/data/anatomy/muscles'
import { REST_POSE, anatomyBakeStats, anatomySheets, buildMannequinGeometry, clearMannequinGeometryCache } from '../rig/body'
import type { V3 } from '../rig/math'
import { PATCH_EDGE, SLOTS, type SlotView, candidatesAt, closestBary, colourMuscles, coveredAt, coveredOn, geometrySlots, patchCoord, peakThickness, projectOnSheet, reliefAt } from './bake'
import { anatId, sideMuscles } from './ids'
import { attachmentAt, samplePos } from './sheet'
import { TEX_H, TEX_W } from './workTexture'

let g: THREE.BufferGeometry
let pos: Float32Array
let S: SlotView
let index: ArrayLike<number>
const PEC_L = anatId(0, 'l')
const ALL_IDS = MUSCLE_DEFS.flatMap((_, d) => [anatId(d, 'l'), anatId(d, 'r')])
/** The node bound on the best of three warm bakes: strict here, looser on a shared CI runner. */
const BAKE_BOUND_MS = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env.CI ? 1000 : 400

beforeAll(() => {
  g = buildMannequinGeometry()
  pos = g.attributes.position.array as Float32Array
  S = geometrySlots(g.attributes as unknown as Record<string, { array: ArrayLike<number> }>)
  index = g.index!.array
})

/** Vertices with muscle `id` at full weight (inside the outline): [vertex, slot][]. */
function inside(id: number): [number, number][] {
  const out: [number, number][] = []
  for (let i = 0; i < pos.length / 3; i++) for (let s = 0; s < SLOTS; s++) if (S.id(i, s) === id && S.w(i, s) === 1) out.push([i, s])
  return out
}

describe('anatomy bake', () => {
  it('keeps the figure as it was: 39,455 vertices, 75,864 triangles, the new attributes added', () => {
    expect(pos.length / 3).toBe(39455)
    expect(index.length / 3).toBe(75864)
    // four slots, packed: ids and weights in bytes, (u, v) in 16-bit fractions
    expect(g.attributes.aAnatId.itemSize).toBe(4)
    expect(g.attributes.aAnatW.itemSize).toBe(4)
    expect(g.attributes.aAnatUV0.itemSize).toBe(4)
    expect(g.attributes.aAnatUV1.itemSize).toBe(4)
    expect(g.attributes.aAnatId.array).toBeInstanceOf(Uint8Array)
    expect(g.attributes.aAnatW.array).toBeInstanceOf(Uint8Array)
    expect(g.attributes.aAnatUV0.array).toBeInstanceOf(Uint16Array)
    expect((g.attributes.aAnatW as THREE.BufferAttribute).normalized).toBe(true)
    expect((g.attributes.aAnatUV0 as THREE.BufferAttribute).normalized).toBe(true)
    expect((g.attributes.aAnatId as THREE.BufferAttribute).normalized).toBe(false)
    // the v2 attributes stay for clay, the fallback and focus mode
    expect(g.attributes.aMusIdx.itemSize).toBe(4)
    expect(g.attributes.aMusW.itemSize).toBe(4)
  })

  it('writes finite values, and (u, v) in [0, 1] inside the outline, for every muscle on both sides', () => {
    for (let i = 0; i < S.count; i++) for (let s = 0; s < SLOTS; s++) expect(Number.isFinite(S.u(i, s)) && Number.isFinite(S.v(i, s))).toBe(true)
    // skin vertices inside each outline: the large sheets well over 150; the small ones by their size on
    // the trunk (the rhomboids about 9 × 5 cm, the teres major about 11 × 3 cm, the posterior cuff
    // between the medial border and the back of the shoulder) and on the leg. P5b: the rectus abdominis
    // (3 to 9 cm wide) and the erector spinae (3 to 6 cm) on the trunk's coarser front and back; the hip's
    // deep sheets where they show between the torso and the leg meshes (the gluteus minimus under the
    // front of the medius, the iliopsoas in the groin, the quadratus lumborum beside the erector); the
    // strap muscles of the thigh (the tensor about 4 × 10 cm, the adductor longus about 4 × 9 cm below
    // the groin, the gracilis 2 to 4 cm wide, the sartorius 3 to 4 cm wide) and the visible part of the
    // adductor magnus and of the short head of the biceps. P5c: the brachioradialis (2 to 4 cm wide, its
    // tendon about 1 cm) on the forearm's small lathe
    const MIN_INSIDE: Record<string, number> = {
      rhomboids: 40,
      'teres-major': 30,
      'rotator-cuff': 90,
      'rectus-abdominis': 120,
      'erector-spinae': 90,
      'quadratus-lumborum': 25,
      'gluteus-medius': 80,
      'gluteus-minimus': 12,
      iliopsoas: 20,
      'tensor-fasciae-latae': 40,
      sartorius: 95,
      'adductor-longus': 35,
      gracilis: 40,
      'adductor-magnus': 50,
      'biceps-femoris-short': 50,
      brachioradialis: 110,
    }
    for (const id of ALL_IDS) {
      const vs = inside(id)
      const def = MUSCLE_DEFS[id >> 1]
      expect(vs.length, `${def.id} ${id % 2 ? 'r' : 'l'}`).toBeGreaterThan(MIN_INSIDE[def.id] ?? 150)
      for (const [i, s] of vs) {
        const u = S.u(i, s)
        const v = S.v(i, s)
        expect(u).toBeGreaterThanOrEqual(0)
        expect(u).toBeLessThanOrEqual(1)
        expect(v).toBeGreaterThanOrEqual(0)
        expect(v).toBeLessThanOrEqual(1)
      }
    }
  })

  it('mirrors left and right: same coverage, and each left vertex has a right twin with the same (u, v)', () => {
    for (let d = 0; d < MUSCLE_DEFS.length; d++) {
      const L = inside(anatId(d, 'l'))
      const R = inside(anatId(d, 'r'))
      const name = MUSCLE_DEFS[d].id
      expect(Math.abs(L.length - R.length), name).toBeLessThanOrEqual(3)
      const key = (x: number, y: number, z: number) => `${Math.round(x * 500)},${Math.round(y * 500)},${Math.round(z * 500)}`
      const right = new Map<string, [number, number]>()
      for (const [i, s] of R) right.set(key(pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]), [S.u(i, s), S.v(i, s)])
      let matched = 0
      for (const [i, s] of L) {
        const twin = right.get(key(-pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]))
        if (!twin) continue
        matched++
        expect(Math.abs(twin[0] - S.u(i, s)), name).toBeLessThan(0.01)
        expect(Math.abs(twin[1] - S.v(i, s)), name).toBeLessThan(0.01)
      }
      expect(matched / L.length, name).toBeGreaterThan(0.95)
    }
  })

  it('never swaps slots: a muscle id sits in the same slot on every vertex', () => {
    const slotOf = new Map<number, number>()
    for (let i = 0; i < pos.length / 3; i++) {
      for (let s = 0; s < SLOTS; s++) {
        if (S.w(i, s) <= 0) continue
        const id = S.id(i, s)
        if (!slotOf.has(id)) slotOf.set(id, s)
        expect(slotOf.get(id)).toBe(s)
      }
    }
    expect(anatomyBakeStats()!.conflicts).toEqual([])
    expect(anatomyBakeStats()!.overfull).toBe(0)
  })

  it('never blends two muscles in one triangle: where a slot holds two ids around a triangle, no corner has a weight there', () => {
    // the blend of two muscles' (u, v) lands inside 0 … 1 and the shader would draw an id between the two
    let mixed = 0
    for (let t = 0; t < index.length; t += 3) {
      for (let s = 0; s < SLOTS; s++) {
        const a = S.id(index[t], s)
        if (a === S.id(index[t + 1], s) && a === S.id(index[t + 2], s)) continue
        mixed++
        for (let k = 0; k < 3; k++) expect(S.w(index[t + k], s)).toBe(0)
      }
    }
    // such triangles exist (the halos of two muscles of one slot touch): the check is not empty
    expect(mixed).toBeGreaterThan(0)
  })

  it('colours the muscles exactly: four colours where four are needed together, null where five are', () => {
    const k4 = [0, 1, 2, 3]
    const all = (a: number, b: number) => a !== b
    const c = colourMuscles(k4, all)!
    expect(new Set(k4.map((x) => c.get(x))).size).toBe(4)
    expect(colourMuscles([0, 1, 2, 3, 4], all)).toBeNull()
    // a ring of five needs three colours, and the exact search finds them where a greedy order may not
    const ring = (a: number, b: number) => Math.abs(a - b) === 1 || Math.abs(a - b) === 4
    const r = colourMuscles([0, 1, 2, 3, 4], ring, 3)!
    for (let a = 0; a < 5; a++) for (let b = 0; b < 5; b++) if (ring(a, b)) expect(r.get(a)).not.toBe(r.get(b))
  })

  it(`reports its time; three warm bakes in node, the best under ${BAKE_BOUND_MS} ms (400 here, 1000 when CI is set: a shared runner's speed is not the phone's; the app bakes in a worker)`, () => {
    const st = anatomyBakeStats()!
    expect(st.ms).toBeGreaterThan(0)
    // The first bake in this file also pays for JIT warm-up, and shared CI runners vary from run to run
    // (425 ms once against 400, 573 ms on GitHub's runner in W3b), so the node bound is checked on the
    // best of three warm bakes (the cache is dropped each time: a cached build would only report the
    // cold bake again), and CI gets the looser bound. This guards the bake's cost from growing; the main
    // thread never runs it in the app (`../rig/anatomyBake.test.ts` guards that, with same-process
    // ratios). The browser figures are in docs/v3-research/anatomy-acceptance.md.
    let best = st.ms
    for (let i = 0; i < 3; i++) {
      clearMannequinGeometryCache()
      buildMannequinGeometry()
      best = Math.min(best, anatomyBakeStats()!.ms)
    }
    expect(best).toBeLessThan(BAKE_BOUND_MS)
    let half = 0
    for (let i = 0; i < pos.length / 3; i++) for (let k = 0; k < SLOTS; k++) if (S.id(i, k) === PEC_L && S.w(i, k) >= 128 / 255) half++
    expect(st.covered[PEC_L]).toBe(half)
    // four bakes and a mesh build each: about 1 s alone, several times that when the whole suite shares the runner
  }, 20_000)

  it('keeps the GPU memory it adds under the §8.6 budget of 1.5 MB (attributes plus the data texture)', () => {
    const attrs = ['aAnatId', 'aAnatW', 'aAnatUV0', 'aAnatUV1'].reduce((sum, k) => sum + (g.attributes[k].array as ArrayBufferView).byteLength, 0)
    const texture = TEX_W * TEX_H * 4
    // 39 455 vertices × 24 bytes (4 ids, 4 weights, 4 × 16-bit (u, v)) = 0.95 MB, + 12.8 kB of texture
    expect(attrs).toBe(39455 * 24)
    expect(attrs + texture).toBeLessThan(1.5e6)
  })

  it('puts every attachment point on the skin (within 1.6 cm of the bind-pose surface)', () => {
    const tri = (t: number, k: number): V3 => {
      const i = index[t * 3 + k]
      return [pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]]
    }
    const nearest = (p: V3) => {
      let best = Infinity
      for (let t = 0; t < index.length / 3; t++) {
        const a = tri(t, 0)
        if (Math.abs(a[0] - p[0]) > 0.08 || Math.abs(a[1] - p[1]) > 0.08 || Math.abs(a[2] - p[2]) > 0.08) continue
        const b = tri(t, 1)
        const c = tri(t, 2)
        const w = closestBary(p, a, b, c)
        const q = [0, 1, 2].map((k) => a[k] * w[0] + b[k] * w[1] + c[k] * w[2])
        best = Math.min(best, Math.hypot(q[0] - p[0], q[1] - p[1], q[2] - p[2]))
      }
      return best
    }
    for (const m of sideMuscles(REST_POSE.frames).filter((x) => x.side === 'l')) {
      for (const att of [m.origin, m.insertion, ...m.via]) {
        for (const u of att.u) {
          const d = nearest(attachmentAt(att, REST_POSE.frames, u))
          expect(d, `${m.def.id} ${att.seg} u=${u}`).toBeLessThan(0.016)
        }
      }
    }
    // about 1 s alone, 5.7 s once under the full suite's load (W3-X05)
  }, 15_000)

  it('leaves the stretch under a covering muscle undrawn (the pec tendon under the deltoid)', () => {
    const pec = MUSCLE_DEFS[0]
    expect(coveredOn(pec, 'UpperArm')).toBe(true)
    expect(coveredOn(pec, null)).toBe(false)
    expect(coveredAt(pec, 0.5)).toBe(0)
    // and the sheets the bake used are the ones exposed for the dev overlay
    expect(anatomySheets().map((s) => s.muscle.id)).toEqual(ALL_IDS)
  })

  it('runs the triceps on under the deltoid (no seam), drawn under it, and the deep vastus intermedius only under the quadriceps', () => {
    const TRI = [anatId(2, 'l'), anatId(2, 'r')]
    const DELT = [anatId(1, 'l'), anatId(1, 'r')]
    const QUAD = [anatId(3, 'l'), anatId(3, 'r')]
    const VI = [anatId(4, 'l'), anatId(4, 'r')]
    const deltDef = MUSCLE_DEFS[1]
    const triDef = MUSCLE_DEFS[2]
    let both = 0
    let deltLoses = 0
    let border = 0
    let borderGap = 0
    let viOutside = 0
    let vi = 0
    for (let i = 0; i < pos.length / 3; i++) {
      const at = (ids: number[]) => [0, 1, 2, 3].find((s) => ids.includes(S.id(i, s)) && S.w(i, s) > 0)
      const d = at(DELT)
      const t = at(TRI)
      if (d !== undefined && t !== undefined) {
        const u = S.u(i, d)
        const v = S.v(i, d)
        const wd = S.w(i, d)
        const wt = S.w(i, t)
        // inside the deltoid's outline the shader (and a tap) draws the deltoid on top
        if (wd === 1 && u > 0 && u < 1 && v > 0 && v < 1) {
          both++
          if (wd * 2 <= wt) deltLoses++
        }
        // along the deltoid's posterior border, on both sides of it, the triceps is at full weight:
        // whichever pixel the deltoid's outline leaves, the triceps is drawn there (no pale seam)
        if (u > 0.92 && u < 1.06 && v > 0.35 && v < 0.85) {
          border++
          if (wt < 0.99) borderGap++
        }
      }
      const k = at(VI)
      if (k !== undefined && S.w(i, k) === 1) {
        vi++
        const q = at(QUAD)
        if (q === undefined || S.w(i, q) < 0.99) viOutside++
      }
    }
    expect(coversAnother(deltDef)).toBe(true)
    expect(coversAnother(triDef)).toBe(false)
    expect(both).toBeGreaterThan(20)
    expect(deltLoses).toBe(0)
    expect(border).toBeGreaterThan(20)
    expect(borderGap / border).toBeLessThan(0.05)
    expect(vi).toBeGreaterThan(150)
    expect(viOutside / vi).toBeLessThan(0.02)
  })

  it("bakes the gluteus maximus' patch on the leg's skin only, in its own part of the muscle's (u, v), with no relief", () => {
    const gmaxIndex = MUSCLE_DEFS.findIndex((d) => d.id === 'gluteus-maximus')
    const def = MUSCLE_DEFS[gmaxIndex]
    const main = anatomySheets().find((s) => s.muscle.id === anatId(gmaxIndex, 'l'))!
    const patch = main.patches![0]
    expect(patch.uvMap).toEqual({ u: def.patch!.u, v: def.patch!.v })
    expect(patch.muscle.id).toBe(main.muscle.id)
    let checked = 0
    for (let k = 0; k < patch.nu * patch.nv; k += 7) {
      const p: V3 = [patch.pos[k * 3], patch.pos[k * 3 + 1], patch.pos[k * 3 + 2]]
      const n: V3 = [patch.nrm[k * 3], patch.nrm[k * 3 + 1], patch.nrm[k * 3 + 2]]
      // on the leg's skin pass: the patch, flat; on the torso's: never the patch
      const c = candidatesAt([main], p, n, 'Thigh').find((x) => x.id === main.muscle.id)
      if (!c || c.w < 1) continue
      checked++
      expect(c.flat).toBe(true)
      expect(c.u).toBeGreaterThanOrEqual(def.patch!.u[0] - 1e-6)
      expect(c.u).toBeLessThanOrEqual(def.patch!.u[1] + 1e-6)
      expect(c.v).toBeGreaterThanOrEqual(def.patch!.v[0] - 1e-6)
      expect(c.v).toBeLessThanOrEqual(def.patch!.v[1] + 1e-6)
      expect(reliefAt(def, c)).toBe(0)
      expect(candidatesAt([main], p, n, null).some((x) => x.flat)).toBe(false)
    }
    expect(checked).toBeGreaterThan(50)
  })

  it("ends a patch at its inner edges with the muscle's own outline (u or v leaves 0 … 1 right past them)", () => {
    // inside the patch: linear into the muscle's range
    expect(patchCoord(0, [0.3, 1])).toBeCloseTo(0.3, 9)
    expect(patchCoord(0.5, [0.3, 1])).toBeCloseTo(0.65, 9)
    // past an inner edge (0.3 is inside the muscle): below 0 within PATCH_EDGE
    expect(patchCoord(-PATCH_EDGE, [0.3, 1])).toBeCloseTo(0, 9)
    expect(patchCoord(-2 * PATCH_EDGE, [0.3, 1])).toBeLessThan(0)
    // past an edge that is the muscle's outline (1): the plain extrapolation
    expect(patchCoord(1.1, [0.3, 1])).toBeCloseTo(1.07, 9)
    // a decreasing range: past the inner end the value rises above 1
    expect(patchCoord(-PATCH_EDGE, [0.6, 0])).toBeCloseTo(1, 9)
    expect(patchCoord(1.1, [0.6, 0])).toBeCloseTo(-0.06, 9)
  })

  it('flattens the relief of a muscle as its cover rises over it, keeps its weight, and never stacks two full bellies', () => {
    const sheets = anatomySheets()
    const tri = sheets.find((s) => s.muscle.id === anatId(2, 'l'))!
    const delt = sheets.find((s) => s.muscle.id === anatId(1, 'l'))!
    // points on the deltoid sheet, lifted a few mm off it, where the triceps runs under it
    let checked = 0
    for (let k = 0; k < delt.nu * delt.nv; k++) {
      const p: V3 = [delt.pos[k * 3], delt.pos[k * 3 + 1], delt.pos[k * 3 + 2]]
      const n: V3 = [delt.nrm[k * 3], delt.nrm[k * 3 + 1], delt.nrm[k * 3 + 2]]
      const c = candidatesAt([delt, tri], p, n, 'UpperArm')
      const cd = c.find((x) => x.id === delt.muscle.id)
      const ct = c.find((x) => x.id === tri.muscle.id)
      if (!cd || !ct || cd.inside < 1 || ct.w < 1) continue
      checked++
      const rd = reliefAt(delt.muscle.def, cd)
      const rt = reliefAt(tri.muscle.def, ct)
      // the weight stays; the cover's belly profile says how flat the covered one is pressed
      expect(ct.w).toBe(1)
      expect(ct.under).toBeCloseTo(Math.min(1, rd / peakThickness(delt.muscle.def)), 6)
      // the cover lies on what is left of the covered belly, which never adds up past the thicker one
      if (rt > 0) expect(rt).toBeGreaterThanOrEqual(rd)
      expect(Math.max(rd, rt)).toBeLessThanOrEqual(Math.max(peakThickness(delt.muscle.def), peakThickness(tri.muscle.def)) + 1e-9)
    }
    expect(checked).toBeGreaterThan(5)
  })

  it('keeps the skin free of a crease where the outline of a cover crosses the muscle it covers (the latissimus over the teres major)', () => {
    // across the latissimus' upper border, sampled along the teres major's rows: the baked relief
    // changes no faster than the teres major's own belly does there (the old rule dropped the teres
    // major's relief to nothing within 4 mm of the border: a crease the lighting showed as a crack)
    const sheets = anatomySheets()
    const tm = sheets.find((s) => s.muscle.def.id === 'teres-major' && s.muscle.id % 2 === 0)!
    const lat = sheets.find((s) => s.muscle.def.id === 'latissimus-dorsi' && s.muscle.id % 2 === 0)!
    const defs = new Map([
      [tm.muscle.id, tm.muscle.def],
      [lat.muscle.id, lat.muscle.def],
    ])
    const at = (i: number, j: number) => {
      const p = samplePos(tm, i, j)
      const o = (i * tm.nv + j) * 3
      const c = candidatesAt([tm, lat], p, [tm.nrm[o], tm.nrm[o + 1], tm.nrm[o + 2]], null)
      const own = c.find((k) => k.id === tm.muscle.id)!
      let r = 0
      for (const k of c) r = Math.max(r, reliefAt(defs.get(k.id)!, k))
      const latIn = c.find((k) => k.id === lat.muscle.id)?.inside ?? 0
      return { r, alone: reliefAt(tm.muscle.def, { ...own, under: 0, onTop: 0 }), latIn }
    }
    let crossings = 0
    for (let j = Math.round(tm.nv * 0.2); j <= Math.round(tm.nv * 0.7); j++) {
      for (let i = 1; i < tm.nu; i++) {
        const a = at(i - 1, j)
        const b = at(i, j)
        if ((a.latIn > 0.5) === (b.latIn > 0.5)) continue
        crossings++
        expect(Math.abs(b.r - a.r)).toBeLessThan(Math.abs(b.alone - a.alone) + 0.0003)
      }
    }
    expect(crossings).toBeGreaterThan(10)
  })

  it('projects a point just outside a converging insertion onto the near part of the outline (no walk stuck in the converging end)', () => {
    // the trapezius' lower fibres converge on the tubercle of the spine of the scapula: its insertion
    // row folds back on itself there, and a greedy walk on the samples used to stop at that end, 3 cm
    // from a point a few millimetres outside the middle fibres' insertion
    for (const side of ['l', 'r'] as const) {
      const trap = anatomySheets().find((s) => s.muscle.def.id === 'trapezius' && s.muscle.id % 2 === (side === 'l' ? 0 : 1))!
      const j = trap.nv - 1
      for (const i of [17, 18, 19]) {
        const q = samplePos(trap, i, j)
        const b = samplePos(trap, i, j - 1)
        const d = [q[0] - b[0], q[1] - b[1], q[2] - b[2]]
        const l = Math.hypot(d[0], d[1], d[2])
        const p: V3 = [q[0] + (d[0] / l) * 0.004, q[1] + (d[1] / l) * 0.004, q[2] + (d[2] / l) * 0.004]
        const pr = projectOnSheet(trap, p)!
        expect(Math.abs(pr.u - i / (trap.nu - 1))).toBeLessThan(0.04)
        expect(pr.v).toBeGreaterThan(1)
        expect(pr.overshoot).toBeLessThan(0.006)
      }
    }
  })

  it('leaves no bare skin between the teres major and the latissimus that covers its lower border', () => {
    const sheets = anatomySheets()
    for (const side of [0, 1]) {
      const tm = sheets.find((s) => s.muscle.def.id === 'teres-major' && s.muscle.id % 2 === side)!
      const lat = sheets.find((s) => s.muscle.def.id === 'latissimus-dorsi' && s.muscle.id % 2 === side)!
      // the teres major's lower border, up to where the latissimus' drawn end stops at the fold
      for (let j = 0; j <= Math.round((tm.nv - 1) * 0.85); j++) {
        const pr = projectOnSheet(lat, samplePos(tm, 0, j))!
        expect(pr.overshoot).toBe(0)
      }
    }
  })
})
