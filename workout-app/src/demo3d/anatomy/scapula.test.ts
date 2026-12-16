/**
 * The scapula frames (P2b, `scapula.ts`) over the whole library: the bind pose is the identity, the
 * rhythm gives what the header says, the medial border stays on the chest wall in every clip, the frames
 * stay rigid, left and right mirror each other, and the blade moves the way the exercises move it
 * (lateral overhead, toward the spine at the end of a row, round the chest when the girdle goes forward).
 */
import { describe, expect, it } from 'vitest'
import { SCAPULA } from '@/data/anatomy/scapula'
import { CLIP_IDS } from '../clip-ids'
import { evaluateClip } from '../clips/evaluate'
import { getClip } from '../clips/registry'
import { REST_POSE } from '../rig/body'
import { type Frame, type V3, dot, toLocal, toWorld } from '../rig/math'
import { RHYTHM, type ScapulaPose, segFrame, solveScapula } from './scapula'

const SAMPLES = 32
type Frames = typeof REST_POSE.frames
const framesOf = new Map<string, Frames[]>()
function clipFrames(id: string): Frames[] {
  let f = framesOf.get(id)
  if (!f) {
    const clip = getClip(id)!
    f = Array.from({ length: SAMPLES + 1 }, (_, i) => evaluateClip(clip, i / SAMPLES).solved.frames)
    framesOf.set(id, f)
  }
  return f
}

/** Thorax-frame position of a scapula-frame point (left-side coordinates for either side). */
function onThorax(frames: Frames, s: ScapulaPose, p: readonly number[], side: 'l' | 'r'): V3 {
  const q = side === 'l' ? (p as V3) : ([-p[0], p[1], p[2]] as V3)
  const t = toLocal(frames.thorax, toWorld(s.frame, q))
  return side === 'l' ? t : [-t[0], t[1], t[2]]
}

const axes = (f: Frame): V3[] => [f.x, f.y, f.z]
const det = (a: V3, b: V3, c: V3) => a[0] * (b[1] * c[2] - b[2] * c[1]) - a[1] * (b[0] * c[2] - b[2] * c[0]) + a[2] * (b[0] * c[1] - b[1] * c[0])

describe('scapula frames', () => {
  it('are the shoulder girdle itself at the bind pose', () => {
    // (the bind pose's arm hangs a few hundredths of a degree behind the frontal plane: a downward
    // rotation of under 0.01°)
    for (const side of ['l', 'r'] as const) {
      const s = solveScapula(REST_POSE.frames, side)
      const g = REST_POSE.frames[`${side}Girdle`]
      expect(Math.abs(s.upwardDeg)).toBeLessThan(0.01)
      expect(s.tiltDeg).toBe(0)
      expect(Math.abs(s.internalDeg)).toBeLessThan(0.01)
      expect(Math.hypot(...s.glenoidOffset)).toBeLessThan(1e-4)
      for (const seg of [`${side}Scapula`, `${side}Glenoid`] as const) {
        const f = segFrame(REST_POSE.frames, seg)
        expect(Math.hypot(f.o[0] - g.o[0], f.o[1] - g.o[1], f.o[2] - g.o[2])).toBeLessThan(1e-4)
        for (const k of ['x', 'y', 'z'] as const) expect(dot(f[k], g[k])).toBeGreaterThan(1 - 1e-6)
      }
    }
  })

  it('follow the rhythm: upward rotation 50° and posterior tilt 30° over 10° … 160° of elevation, less extension', () => {
    let overhead = 0
    for (const id of CLIP_IDS) {
      for (const f of clipFrames(id)) {
        for (const side of ['l', 'r'] as const) {
          const s = solveScapula(f, side)
          const t = Math.min(1, Math.max(0, (s.elevationDeg - RHYTHM.fromDeg) / (RHYTHM.toDeg - RHYTHM.fromDeg)))
          expect(s.tiltDeg).toBeCloseTo(RHYTHM.posteriorTiltDeg * t, 9)
          const down = RHYTHM.upwardDeg * t - s.upwardDeg
          expect(down).toBeGreaterThanOrEqual(-1e-9)
          expect(down).toBeLessThanOrEqual(RHYTHM.downMaxDeg + 1e-9)
          if (s.elevationDeg > 150) overhead++
        }
      }
    }
    // the presses and the hangs reach the top of the rhythm
    expect(overhead).toBeGreaterThan(20)
    const top = Math.max(...clipFrames('standing-overhead-press').map((f) => solveScapula(f, 'l').upwardDeg))
    expect(top).toBeGreaterThan(45)
  })

  it('keep the medial border on the chest wall in all 44 clips, both sides, inside the searched range', () => {
    for (const id of CLIP_IDS) {
      clipFrames(id).forEach((f, i) => {
        for (const side of ['l', 'r'] as const) {
          const s = solveScapula(f, side)
          const name = `${id} ${side} t=${(i / SAMPLES).toFixed(2)}`
          expect(Math.abs(s.glideError), name).toBeLessThan(1e-6)
          expect(Math.abs(s.internalDeg), name).toBeLessThan(40)
          // the blade's glenoid stays within a few centimetres of the rig's shoulder joint
          expect(Math.hypot(...s.glenoidOffset), name).toBeLessThan(0.08)
        }
      })
    }
  })

  it('stay rigid frames: orthonormal, as handed as the girdle, the joint frame on the rig joint', () => {
    for (const id of CLIP_IDS) {
      for (const f of clipFrames(id)) {
        for (const side of ['l', 'r'] as const) {
          const s = solveScapula(f, side)
          const [x, y, z] = axes(s.frame)
          for (const a of [x, y, z]) expect(Math.abs(dot(a, a) - 1)).toBeLessThan(1e-9)
          expect(Math.abs(dot(x, y)) + Math.abs(dot(y, z)) + Math.abs(dot(z, x))).toBeLessThan(1e-9)
          const g = f[`${side}Girdle`]
          expect(Math.sign(det(x, y, z))).toBe(Math.sign(det(g.x, g.y, g.z)))
          expect(s.jointFrame.o).toEqual(g.o)
          expect(axes(s.jointFrame)).toEqual(axes(s.frame))
        }
      }
    }
  })

  it('mirror left and right in a symmetric clip', () => {
    for (const id of ['standing-overhead-press', 'pull-up', 'seated-cable-row']) {
      for (const f of clipFrames(id)) {
        const l = solveScapula(f, 'l')
        const r = solveScapula(f, 'r')
        expect(Math.abs(l.upwardDeg - r.upwardDeg), id).toBeLessThan(1e-6)
        expect(Math.abs(l.internalDeg - r.internalDeg), id).toBeLessThan(1e-6)
        for (const p of [SCAPULA.inferiorAngle, SCAPULA.superiorAngle, SCAPULA.glenoid]) {
          const a = onThorax(f, l, p, 'l')
          const b = onThorax(f, r, p, 'r')
          expect(Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2]), id).toBeLessThan(1e-6)
        }
      }
    }
  })

  it('move the blade as the exercises do', () => {
    const ia = SCAPULA.inferiorAngle
    const rest = onThorax(REST_POSE.frames, solveScapula(REST_POSE.frames, 'l'), ia, 'l')
    const iaX = (id: string) => clipFrames(id).map((f) => onThorax(f, solveScapula(f, 'l'), ia, 'l')[0])
    // overhead: upward rotation swings the inferior angle out, 3 cm or more
    expect(Math.max(...iaX('standing-overhead-press')) - rest[0]).toBeGreaterThan(0.03)
    expect(Math.max(...iaX('pull-up')) - rest[0]).toBeGreaterThan(0.03)
    // the end of a row: retraction (and a little downward rotation) brings it toward the spine
    for (const id of ['seated-cable-row', 'barbell-bent-over-row']) expect(Math.min(...iaX(id)) - rest[0], id).toBeLessThan(-0.03)
    // the girdle forward (the stretch of a row, the top of the push-up) turns the blade round the chest
    const internal = (id: string) => clipFrames(id).map((f) => solveScapula(f, 'l').internalDeg)
    for (const id of ['seated-cable-row', 'push-up']) expect(Math.max(...internal(id)) - Math.min(...internal(id)), id).toBeGreaterThan(15)
    // the face pull holds the blade forward for the whole set (D65)
    expect(Math.max(...internal('face-pull')) - Math.min(...internal('face-pull'))).toBeLessThan(5)
  })
})
