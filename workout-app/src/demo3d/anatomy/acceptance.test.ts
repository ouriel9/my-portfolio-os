/**
 * P1 acceptance over the whole library (V3-SPEC §8.7): every one of the 44 clips runs through the
 * per-frame mechanics of every baked muscle part (lines of action, L / L_rest, dL/dt, the packed
 * uniforms and the bulge), and the §8.7 #8 mechanics checks hold:
 * - the triceps long head is longer in the overhead extension than in the pushdown;
 * - the rectus femoris shortens through the leg extension (concentric ΔL / L_rest at least about twice
 *   the squat's) and stays within 5 % through the squat;
 * - every level-3 region with a sheet shortens over the clip's concentric phases or is marked
 *   isometric; the exceptions are listed with their reason (`EXPLAINED`) and must stay exactly those.
 */
import { describe, expect, it } from 'vitest'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { clipWorkMap, regionDef, type RegionId } from '@/data/anatomy'
import { CLIP_IDS } from '../clip-ids'
import { evaluateClip } from '../clips/evaluate'
import { getClip } from '../clips/registry'
import { REST_POSE } from '../rig/body'
import type { SolvedPose } from '../rig/pose'
import { sideMuscles } from './ids'
import { MAX_BULGE, MECH_SLOTS, MuscleMechanics, bulgeOffset, measuredRegions, regionLength, regionOf } from './mechanics'
import { lightnessOf, parseRgb, workRamp } from './palette'
import type { SideMuscle } from './sheet'

const SAMPLES = 64
const muscles = sideMuscles(REST_POSE.frames)
const left = (defId: string) => muscles.find((m) => m.def.id === defId && m.side === 'l')!

/** The pose at every sample of a clip (cached: the solver is the slow part). */
const poseCache = new Map<string, SolvedPose[]>()
function poses(clipId: string): SolvedPose[] {
  let p = poseCache.get(clipId)
  if (!p) {
    const clip = getClip(clipId)!
    p = Array.from({ length: SAMPLES + 1 }, (_, i) => evaluateClip(clip, i / SAMPLES).solved)
    poseCache.set(clipId, p)
  }
  return p
}

/** L / L_rest of one region through a clip, at the samples. */
function regionCurve(m: SideMuscle, region: RegionId, clipId: string): number[] {
  const r = regionOf(m.def, region)
  const L0 = regionLength(m, r, REST_POSE.frames)
  return poses(clipId).map((p) => regionLength(m, r, p.frames) / L0)
}

/** Sum over the clip's concentric phases of (L at the end − L at the start) / L_rest. */
function concentricDelta(curve: readonly number[], clipId: string): number {
  const ph = getClip(clipId)!.phases
  let d = 0
  ph.forEach((p, i) => {
    if (p.kind !== 'concentric') return
    const end = i + 1 < ph.length ? ph[i + 1].at : 1
    d += curve[Math.round(end * SAMPLES)] - curve[Math.round(p.at * SAMPLES)]
  })
  return d
}

/** The muscle sheet that draws a region, if any. */
function homeOf(region: RegionId): SideMuscle | undefined {
  const def = MUSCLE_DEFS.find((d) => d.regions.some((r) => r.id === region))
  return def ? left(def.id) : undefined
}

/**
 * Level-3 regions that do NOT shorten over the concentric phases although the map calls them dynamic,
 * with the reason. The test fails if this list is incomplete or stale.
 */
const EXPLAINED: Record<string, string> = {}

/**
 * Upper bound of L / L_rest, per muscle (1.5 for the rest). The pec's chords: the abdominal part about
 * 1.6 with the arm overhead (its own line to the top of the crest: the twisted insertion). The short
 * lines from the shoulder blade stretch most: the teres major about 1.9 in the hangs (from the inferior
 * angle to the front of the humerus, a straight line nearly doubles when the arm turns about 120° at
 * the shoulder joint itself: a property of the line model, the real muscle stretches less), the
 * latissimus' upper band about 1.6 with the arms overhead, the rhomboids about 1.6 with the blade fully
 * forward (the start of the face pull). Nothing drawn reads the size of the extreme: the glow timing
 * reads the sign of the rate, and the bulge is capped.
 */
const MAX_RATIO: Record<string, number> = {
  'pectoralis-major': 1.7,
  'teres-major': 2.05,
  'latissimus-dorsi': 1.7,
  rhomboids: 1.7,
}

describe('every clip through the mechanics of every muscle part', () => {
  it('stays finite and plausible: L / L_rest, rates, packed uniforms and the bulge for all 44 clips', () => {
    // the 44 exercise clips, and the idle stand the viewer shows before a clip loads
    expect(CLIP_IDS.filter((c) => c !== 'idle-stand').length).toBe(44)
    for (const id of CLIP_IDS) {
      const clip = getClip(id)!
      const mech = new MuscleMechanics(muscles, REST_POSE.frames)
      const dt = clip.durationSec / SAMPLES
      poses(id).forEach((p, i) => {
        mech.update(p, i === 0 ? 0 : dt)
        for (const m of muscles) {
          measuredRegions(m.def).forEach((r, b) => {
            if (!r) return
            const j = m.id * MECH_SLOTS + b
            const name = `${id} ${m.def.id}.${m.side} band ${b} t=${(i / SAMPLES).toFixed(2)}`
            expect(Number.isFinite(mech.ratio[j]) && Number.isFinite(mech.rate[j]), name).toBe(true)
            // positive and bounded (`MAX_RATIO`). The shortest is the pec's clavicular chord, about 0.4
            // with the arms crossed past the midline (the start of the reverse fly), where the real
            // muscle bunches up in front of the chest
            expect(mech.ratio[j], name).toBeGreaterThan(0.3)
            expect(mech.ratio[j], name).toBeLessThan(MAX_RATIO[m.def.id] ?? 1.5)
            expect(Math.abs(bulgeOffset(m.def, 1, mech.ratio[j])), name).toBeLessThanOrEqual(MAX_BULGE)
          })
        }
        expect(mech.state.every(Number.isFinite), id).toBe(true)
      })
    }
    // 45 clips through every part of 22 muscle sides: about 3 s alone, twice that on a busy runner
  }, 30_000)
})

describe('§8.7 #8 mechanics checks', () => {
  it('the triceps long head is longer in the overhead extension than in the pushdown', () => {
    const tri = left('triceps-brachii')
    const over = regionCurve(tri, 'triceps.long', 'overhead-cable-triceps-extension')
    const push = regionCurve(tri, 'triceps.long', 'rope-triceps-pushdown')
    const mean = (a: number[]) => a.reduce((s, x) => s + x, 0) / a.length
    expect(Math.max(...over)).toBeGreaterThan(Math.max(...push))
    expect(Math.min(...over)).toBeGreaterThan(Math.min(...push))
    expect(mean(over)).toBeGreaterThan(mean(push) + 0.05)
    // the heads that start on the humerus barely care where the shoulder is
    const lat = (c: string) => Math.max(...regionCurve(tri, 'triceps.lateral', c))
    expect(Math.abs(lat('overhead-cable-triceps-extension') - lat('rope-triceps-pushdown'))).toBeLessThan(0.08)
  })

  it('the rectus femoris shortens through the leg extension and barely changes through the squat', () => {
    const q = left('quadriceps-femoris')
    const ext = regionCurve(q, 'rectus-femoris', 'leg-extension')
    const squat = regionCurve(q, 'rectus-femoris', 'barbell-back-squat')
    const dExt = concentricDelta(ext, 'leg-extension')
    const dSquat = concentricDelta(squat, 'barbell-back-squat')
    expect(dExt).toBeLessThan(0) // concentric: shortening
    expect(Math.abs(dExt)).toBeGreaterThan(1.8 * Math.abs(dSquat))
    // relative to the squat's own standing length: within 5 % all the way down and up
    const stand = squat[0]
    for (const r of squat) expect(Math.abs(r / stand - 1)).toBeLessThan(0.05)
    // while the vasti (one joint) lengthen a lot at the bottom of the squat
    const vl = regionCurve(q, 'vastus-lateralis', 'barbell-back-squat')
    expect(Math.max(...vl) / vl[0] - 1).toBeGreaterThan(0.08)
  })

  it('every level-3 region with a sheet shortens over the concentric phases, or is isometric, or is explained', () => {
    const found: Record<string, number> = {}
    let checked = 0
    for (const id of CLIP_IDS) {
      const map = clipWorkMap(id)
      if (!map) continue
      for (const w of map.regions) {
        if (w.work !== 3 || w.mode === 'isometric') continue
        const m = homeOf(w.region)
        if (!m) continue
        const side = w.side === 'r' ? muscles.find((x) => x.def === m.def && x.side === 'r')! : m
        const d = concentricDelta(regionCurve(side, w.region, id), id)
        checked++
        if (d > -0.005) found[`${id} ${w.region}`] = Math.round(d * 1000) / 1000
      }
    }
    expect(checked).toBeGreaterThan(20)
    expect(Object.keys(found).sort(), JSON.stringify(found)).toEqual(Object.keys(EXPLAINED).sort())
    for (const k of Object.keys(EXPLAINED)) expect(regionDef(k.split(' ')[1] as RegionId)).toBeTruthy()
  })
})

describe('§8.7 #8 the shoulder girdle: what the blade and the arm do to the back', () => {
  const delta = (defId: string, region: RegionId, clipId: string) => concentricDelta(regionCurve(left(defId), region, clipId), clipId)

  it('rows and pull-downs shorten the retractors and the adductors of the arm', () => {
    for (const c of ['seated-cable-row', 'barbell-bent-over-row']) {
      expect(delta('rhomboids', 'rhomboids', c), c).toBeLessThan(-0.3)
      expect(delta('trapezius', 'trapezius.middle', c), c).toBeLessThan(-0.2)
      expect(delta('latissimus-dorsi', 'lats.upper', c), c).toBeLessThan(-0.2)
    }
    for (const c of ['lat-pulldown', 'pull-up']) {
      for (const r of ['lats.upper', 'lats.middle', 'lats.lower'] as const) expect(delta('latissimus-dorsi', r, c), `${c} ${r}`).toBeLessThan(-0.3)
      expect(delta('teres-major', 'teres-major', c), c).toBeLessThan(-0.5)
      expect(delta('trapezius', 'trapezius.lower', c), c).toBeLessThan(-0.2)
    }
  })

  it('the face pull shortens the external rotators, the lateral raise the supraspinatus', () => {
    expect(delta('rotator-cuff', 'infraspinatus', 'face-pull')).toBeLessThan(-0.1)
    expect(delta('rotator-cuff', 'teres-minor', 'face-pull')).toBeLessThan(-0.1)
    for (const c of ['dumbbell-lateral-raise', 'cable-lateral-raise-bilateral']) expect(delta('rotator-cuff', 'supraspinatus', c), c).toBeLessThan(-0.08)
  })

  it('pressing shortens the serratus (protraction and upward rotation) and overhead stretches the latissimus', () => {
    for (const c of ['push-up', 'standing-overhead-press', 'seated-dumbbell-shoulder-press']) expect(delta('serratus-anterior', 'serratus-anterior', c), c).toBeLessThan(-0.15)
    const lat = regionCurve(left('latissimus-dorsi'), 'lats.upper', 'standing-overhead-press')
    expect(Math.max(...lat)).toBeGreaterThan(1.3)
    // and the rhomboids are longest with the blade forward, at the start of the face pull
    const rh = regionCurve(left('rhomboids'), 'rhomboids', 'face-pull')
    expect(rh[0]).toBeGreaterThan(Math.min(...rh) + 0.4)
  })

  it('the deadlift holds the latissimus and the middle trapezius nearly still (isometric): within a fifth of their length', () => {
    for (const [d, r] of [
      ['trapezius', 'trapezius.middle'],
      ['latissimus-dorsi', 'lats.middle'],
      ['latissimus-dorsi', 'lats.lower'],
    ] as const) {
      const c = regionCurve(left(d), r, 'conventional-deadlift')
      expect(Math.max(...c) - Math.min(...c), r).toBeLessThan(0.2)
    }
  })
})

describe('§8.7 #5 the work-map levels under colour-vision deficiency', () => {
  // Machado, Oliveira & Fernandes 2009, severity 1, applied in linear sRGB.
  const SIM: Record<string, number[][]> = {
    deuteranopia: [[0.367322, 0.860646, -0.227968], [0.280085, 0.672501, 0.047413], [-0.01182, 0.04294, 0.968881]],
    protanopia: [[0.152286, 1.052583, -0.204868], [0.114503, 0.786281, 0.099216], [-0.003882, -0.048116, 1.051998]],
  }
  const lin = (c: number) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4)
  const srgb = (c: number) => (c <= 0.0031308 ? 12.92 * c : 1.055 * c ** (1 / 2.4) - 0.055)
  const simulate = (css: string, m: number[][]) => {
    const rgb = parseRgb(css)!.map(lin)
    const out = m.map((row) => Math.min(1, Math.max(0, srgb(row[0] * rgb[0] + row[1] * rgb[1] + row[2] * rgb[2]))))
    return `rgb(${out.map((x) => Math.round(x * 255)).join(', ')})`
  }
  // the default and both themes' muscle accents (index.css --color-muscle, dark and light)
  for (const accent of ['#ff6a2b', '#eb7c33', '#d2622c'])
    for (const [name, m] of Object.entries(SIM))
      it(`4 levels stay apart by lightness: ${accent}, ${name}`, () => {
        const r = workRamp(accent)
        const L = [r.base, r.low, r.moderate, r.high].map((c) => lightnessOf(simulate(c, m)))
        for (let i = 1; i < 4; i++) expect(L[i - 1] - L[i], `step ${i}: ${L.map((x) => x.toFixed(3)).join(' ')}`).toBeGreaterThan(0.07)
      })
})
