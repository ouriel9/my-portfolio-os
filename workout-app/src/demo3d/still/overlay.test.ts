// @vitest-environment node
/** Angle maths, the lifter's frame and the projected overlay shapes of the pose stills. */
import { describe, expect, it } from 'vitest'
import { ANGLE_JOINTS, POSE_TARGETS } from '../rig/landmarks'
import { getClip } from '../clips/registry'
import { clipBounds, evaluateClip } from '../clips/evaluate'
import { type V3, add, dot, len, normalize, scale, sub } from '../rig/math'
import { project, stillCamera } from './camera'
import { stillShapes } from './engine'
import {
  ARROW_GAP,
  ARROW_LEN,
  angleLabel,
  angleRays,
  arcPoints,
  buildOverlays,
  hiddenBehindBody,
  interiorAngle,
  isLying,
  lifterDir,
  midlineOf,
  pointOf,
  segmentDistance,
  type P2,
  type StillShape,
} from './overlay'

type Kind<K extends StillShape['kind']> = Extract<StillShape, { kind: K }>
const only = <K extends StillShape['kind']>(shapes: StillShape[], k: K) => shapes.filter((x): x is Kind<K> => x.kind === k)

/** Do the 2D segments ab and cd cross or touch? */
function segmentsMeet(a: P2, b: P2, c: P2, d: P2): boolean {
  const o = (p: P2, q: P2, r: P2) => (q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0])
  const d1 = o(c, d, a)
  const d2 = o(c, d, b)
  const d3 = o(a, b, c)
  const d4 = o(a, b, d)
  if (((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0))) return true
  // collinear overlap
  const near = (p: P2, q: P2, r: P2) => Math.abs(o(p, q, r)) < 1e-6 && Math.min(p[0], q[0]) - 1e-6 <= r[0] && r[0] <= Math.max(p[0], q[0]) + 1e-6 && Math.min(p[1], q[1]) - 1e-6 <= r[1] && r[1] <= Math.max(p[1], q[1]) + 1e-6
  return near(c, d, a) || near(c, d, b) || near(a, b, c) || near(a, b, d)
}
const d2 = (a: P2, b: P2) => Math.hypot(a[0] - b[0], a[1] - b[1])

const frame = (id: string, t: number) => {
  const clip = getClip(id)!
  return { clip, e: evaluateClip(clip, t), bounds: clipBounds(clip, 8, false) }
}

describe('angle maths', () => {
  it('interior angle of unit vectors', () => {
    expect(interiorAngle([1, 0, 0], [1, 0, 0])).toBeCloseTo(0, 6)
    expect(interiorAngle([1, 0, 0], [0, 1, 0])).toBeCloseTo(90, 6)
    expect(interiorAngle([1, 0, 0], [-1, 0, 0])).toBeCloseTo(180, 6)
    expect(interiorAngle([1, 0, 0], [Math.cos(2.879), Math.sin(2.879), 0])).toBeCloseTo(165, 1)
    // not normalised on input
    expect(interiorAngle([3, 0, 0], [0, 0, 0.2])).toBeCloseTo(90, 6)
  })

  it('labels round to the nearest 5°', () => {
    expect(angleLabel(163)).toBe(165)
    expect(angleLabel(167.4)).toBe(165)
    expect(angleLabel(92.6)).toBe(95)
    expect(angleLabel(2)).toBe(0)
  })

  it('elbow and knee interior angles are 180° minus the solver flexion, at many frames', () => {
    for (const [id, t] of [
      ['seated-dumbbell-curl', 0],
      ['seated-dumbbell-curl', 0.33],
      ['barbell-back-squat', 0.56],
      ['push-up', 0.58],
      ['leg-extension', 0.32],
      ['cable-reverse-fly', 0.33],
    ] as const) {
      const { e } = frame(id, t)
      const s = e.solved
      for (const j of ['lElbow', 'rElbow', 'lKnee', 'rKnee'] as const) {
        const r = angleRays(s, j)!
        expect(interiorAngle(r.a, r.b), `${id} @ ${t} ${j}`).toBeCloseTo(180 - s.angles[j], 0)
      }
    }
  })

  it('standing straight: hips and knees ~180°, arms down give a small shoulder angle', () => {
    const { e } = frame('idle-stand', 0)
    const s = e.solved
    for (const j of ['lHip', 'rHip', 'lKnee', 'rKnee'] as const) expect(interiorAngle(angleRays(s, j)!.a, angleRays(s, j)!.b)).toBeGreaterThan(160)
    for (const j of ['lShoulder', 'rShoulder'] as const) expect(interiorAngle(angleRays(s, j)!.a, angleRays(s, j)!.b)).toBeLessThan(30)
    // ankle: shank ↔ sole line, about square when standing
    const ank = angleRays(s, 'lAnkle')!
    expect(interiorAngle(ank.a, ank.b)).toBeGreaterThan(75)
    expect(interiorAngle(ank.a, ank.b)).toBeLessThan(110)
  })

  it('the seated curl at the bottom: shoulder about the trunk-to-hanging-arm angle, hip about 90°+', () => {
    const { e } = frame('seated-dumbbell-curl', 0)
    const sh = angleRays(e.solved, 'lShoulder')!
    // the trunk leans back ~25° and the upper arm hangs vertically
    expect(interiorAngle(sh.a, sh.b)).toBeGreaterThan(15)
    expect(interiorAngle(sh.a, sh.b)).toBeLessThan(40)
    const hip = angleRays(e.solved, 'lHip')!
    expect(interiorAngle(hip.a, hip.b)).toBeGreaterThan(95)
    expect(interiorAngle(hip.a, hip.b)).toBeLessThan(130)
  })

  it('every ANGLE_JOINT has rays; other names do not', () => {
    const { e } = frame('idle-stand', 0)
    for (const j of ANGLE_JOINTS) {
      const r = angleRays(e.solved, j)!
      expect(r, j).toBeDefined()
      expect(len(r.a)).toBeCloseTo(1, 6)
      expect(len(r.b)).toBeCloseTo(1, 6)
    }
    expect(angleRays(e.solved, 'pelvis')).toBeUndefined()
    expect(angleRays(e.solved, 'lGrip')).toBeUndefined()
  })

  it('arc points lie on the circle from a to b, in order', () => {
    const v: V3 = [0.3, 1.2, -0.1]
    const a = normalize([1, 0.2, 0])
    const b = normalize([0.1, 1, 0.3])
    const pts = arcPoints(v, a, b, 0.08, [0, 0, 1])
    expect(pts[0][0]).toBeCloseTo(v[0] + 0.08 * a[0], 9)
    expect(pts[pts.length - 1][1]).toBeCloseTo(v[1] + 0.08 * b[1], 9)
    for (const p of pts) expect(len(sub(p, v))).toBeCloseTo(0.08, 9)
    const half = interiorAngle(a, b) / 2
    expect(interiorAngle(sub(pts[pts.length / 2 | 0], v), a)).toBeCloseTo(half, 0)
    // a straight joint (180°) still gives a half circle, in the plane facing the camera
    const straight = arcPoints(v, [0, 1, 0], [0, -1, 0], 0.1, [0, 0, 1])
    const mid = sub(straight[12], v)
    expect(Math.abs(mid[2])).toBeLessThan(1e-9)
    expect(len(mid)).toBeCloseTo(0.1, 9)
  })
})

describe('the lifter frame', () => {
  it('standing: forward = +Z, out = away from the midline per side, up / down = world', () => {
    const { e } = frame('idle-stand', 0)
    const s = e.solved
    expect(dot(lifterDir(s, 'pelvis', 'forward'), [0, 0, 1])).toBeGreaterThan(0.99)
    expect(dot(lifterDir(s, 'lShoulder', 'back'), [0, 0, -1])).toBeGreaterThan(0.99)
    expect(dot(lifterDir(s, 'lKnee', 'out'), [1, 0, 0])).toBeGreaterThan(0.95)
    expect(dot(lifterDir(s, 'rKnee', 'out'), [-1, 0, 0])).toBeGreaterThan(0.95)
    expect(dot(lifterDir(s, 'lWrist', 'in'), [-1, 0, 0])).toBeGreaterThan(0.95)
    expect(lifterDir(s, 'thorax', 'up')).toEqual([0, 1, 0])
    expect(lifterDir(s, 'thorax', 'down')).toEqual([0, -1, 0])
  })

  it('a deep hinge still means horizontal forward / back (hips back in an RDL)', () => {
    const { e } = frame('romanian-deadlift', 0.6)
    expect(isLying(e.solved)).toBe(false)
    const back = lifterDir(e.solved, 'pelvis', 'back')
    expect(Math.abs(back[1])).toBeLessThan(1e-9)
    // the lifter faces +Z in this clip's set-up unless it says otherwise
    const facing = getClip('romanian-deadlift')!.camera.facingDeg ?? 0
    const heading: V3 = [Math.sin((facing * Math.PI) / 180), 0, Math.cos((facing * Math.PI) / 180)]
    expect(dot(back, heading)).toBeLessThan(-0.95)
  })

  it('lying on a bench: forward = where the chest faces (up)', () => {
    const { e } = frame('barbell-bench-press', 0)
    expect(isLying(e.solved)).toBe(true)
    expect(lifterDir(e.solved, 'chest', 'forward')[1]).toBeGreaterThan(0.9)
  })

  it('every POSE_TARGET resolves to a point', () => {
    const { e } = frame('idle-stand', 0)
    for (const n of POSE_TARGETS) expect(pointOf(e.solved, n), n).toBeDefined()
    expect(pointOf(e.solved, 'biceps')).toBeUndefined()
  })
})

describe('segment distance and body occlusion', () => {
  it('closest points of two segments', () => {
    expect(segmentDistance([0, 0, 0], [1, 0, 0], [0.5, 1, 0], [0.5, 2, 0]).d).toBeCloseTo(1, 9)
    const r = segmentDistance([0, 0, 0], [2, 0, 0], [1, -1, 1], [1, 1, 1])
    expect(r.d).toBeCloseTo(1, 9)
    expect(r.s).toBeCloseTo(0.5, 9)
    expect(r.t).toBeCloseTo(0.5, 9)
    // degenerate (a point)
    expect(segmentDistance([0, 0, 0], [0, 0, 0], [3, 4, 0], [3, 4, 0]).d).toBeCloseTo(5, 9)
  })

  it("from the figure's left side the right elbow is behind the body, the left one is not", () => {
    const { e } = frame('idle-stand', 0)
    const s = e.solved
    const eye: V3 = add(s.joints.thorax, [4, 0, 0])
    expect(hiddenBehindBody(s, eye, s.joints.rElbow)).toBe(true)
    expect(hiddenBehindBody(s, eye, s.joints.lElbow)).toBe(false)
    // seen from the front, both are visible
    const front: V3 = add(s.joints.thorax, [0, 0, 4])
    expect(hiddenBehindBody(s, front, s.joints.rElbow)).toBe(false)
    expect(hiddenBehindBody(s, front, s.joints.lElbow)).toBe(false)
  })
})

describe('buildOverlays', () => {
  it('front view of the reverse fly at the T: level, angle, arrows, rings', () => {
    const { clip, e, bounds } = frame('cable-reverse-fly', 0.33)
    const camera = stillCamera(clip.camera, bounds, 'front')
    const s = e.solved
    const shapes = buildOverlays({
      solved: s,
      camera,
      highlight: ['lGrip', 'rear-delts', 'rGrip', 'lGrip', 'nonsense'],
      overlays: [
        { type: 'level', at: 'shoulder' },
        { type: 'angle', joint: 'lElbow' },
        { type: 'arrow', joint: 'lGrip', dir: 'out' },
        { type: 'arrow', joint: 'rGrip', dir: 'up' },
        { type: 'arrow', joint: 'chest', dir: 'forward' },
        { type: 'angle', joint: 'lGrip' },
      ],
    })
    const kinds = shapes.map((x) => x.kind)
    expect(kinds).toEqual(['level', 'angle', 'arrow', 'arrow', 'depth', 'ring', 'ring', 'body'])

    const level = shapes[0] as Extract<(typeof shapes)[number], { kind: 'level' }>
    const mid = scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)
    expect(level.y).toBeCloseTo(project(camera, mid).y, 9)
    // hands at the T sit on the shoulder line
    expect(Math.abs(project(camera, s.joints.lGrip).y - level.y)).toBeLessThan(0.04)

    const angle = shapes[1] as Extract<(typeof shapes)[number], { kind: 'angle' }>
    const rays = angleRays(s, 'lElbow')!
    expect(angle.degrees).toBe(angleLabel(interiorAngle(rays.a, rays.b)))
    expect(angle.degrees).toBeGreaterThanOrEqual(160)
    const v = project(camera, s.joints.lElbow)
    expect(angle.vertex[0]).toBeCloseTo(v.x, 9)

    // the lifter's left is on screen right when facing the camera: "out" points right
    const out = shapes[2] as Extract<(typeof shapes)[number], { kind: 'arrow' }>
    expect(out.to[0]).toBeGreaterThan(out.from[0])
    expect(Math.abs(out.to[1] - out.from[1])).toBeLessThan(0.02)
    const up = shapes[3] as Extract<(typeof shapes)[number], { kind: 'arrow' }>
    expect(up.to[1]).toBeLessThan(up.from[1])
    // forward points at the camera from the front: a depth marker, toward
    const depth = shapes[4] as Extract<(typeof shapes)[number], { kind: 'depth' }>
    expect(depth.toward).toBe(true)

    const rings = shapes.filter((x) => x.kind === 'ring')
    expect(rings.map((r) => (r as { name: string }).name)).toEqual(['lGrip', 'rGrip'])
  })

  it('pulley level: at the pulley height, drawn at the depth of the figure', () => {
    const { clip, e, bounds } = frame('face-pull', 0.96)
    const camera = stillCamera(clip.camera, bounds, 'side')
    const pulley: V3 = [0, 1.69, 2]
    const [level] = buildOverlays({ solved: e.solved, camera, overlays: [{ type: 'level', at: 'pulley' }], pulleys: [pulley] })
    const sh = scale(add(e.solved.joints.lShoulder, e.solved.joints.rShoulder), 0.5)
    expect((level as { y: number }).y).toBeCloseTo(project(camera, [sh[0], 1.69, sh[2]]).y, 9)
    // no pulley in the clip → no line
    expect(only(buildOverlays({ solved: e.solved, camera, overlays: [{ type: 'level', at: 'pulley' }] }), 'level')).toEqual([])
  })

  it('the side view dashes the far-side ring', () => {
    const { clip, e, bounds } = frame('seated-dumbbell-curl', 0)
    const camera = stillCamera(clip.camera, bounds, 'side')
    const rings = only(buildOverlays({ solved: e.solved, camera, highlight: ['lElbow', 'rElbow'] }), 'ring')
    expect(rings.find((r) => r.name === 'lElbow')!.hidden).toBe(false)
    expect(rings.find((r) => r.name === 'rElbow')!.hidden).toBe(true)
  })

  it('a muscle id never gets a ring, even where a landmark has its name (chest); sternum does', () => {
    const { clip, e, bounds } = frame('dumbbell-bench-press', 0.59)
    const camera = stillCamera(clip.camera, bounds, 'side')
    const names = (hl: string[]) => only(buildOverlays({ solved: e.solved, camera, highlight: hl }), 'ring').map((r) => r.name)
    expect(names(['chest', 'lElbow'])).toEqual(['lElbow'])
    expect(names(['sternum', 'biceps'])).toEqual(['sternum'])
    // the engine's shapes follow the same rule
    const shapes = stillShapes({ clipId: 'dumbbell-bench-press', phase: 0.59, view: 'side', highlight: ['chest', 'lElbow'] })
    expect(only(shapes, 'ring').map((r) => r.name)).toEqual(['lElbow'])
  })

  describe('`in` arrow pairs never meet or cross the midline', () => {
    for (const [id, t, view, joint] of [
      ['hip-adduction-machine', 0.28, 'front', 'Knee'],
      ['seated-cable-row', 0.32, 'back', 'Shoulder'],
    ] as const) {
      it(`${id} @ ${t}, ${view}: ${joint}s in`, () => {
        const { clip, e, bounds } = frame(id, t)
        const camera = stillCamera(clip.camera, bounds, view)
        const s = e.solved
        const shapes = buildOverlays({
          solved: s,
          camera,
          highlight: [`l${joint}`, `r${joint}`],
          overlays: [
            { type: 'arrow', joint: `l${joint}`, dir: 'in' },
            { type: 'arrow', joint: `r${joint}`, dir: 'in' },
          ],
        })
        const [l, r] = only(shapes, 'arrow')
        expect(l.joint).toBe(`l${joint}`)
        expect(segmentsMeet(l.from, l.to, r.from, r.to)).toBe(false)
        for (const a of [l, r]) {
          const p = pointOf(s, a.joint)!
          const m3 = project(camera, midlineOf(s, a.joint, p))
          const m: P2 = [m3.x, m3.y]
          // pointing in: the tip is closer to the midline than the tail
          expect(d2(a.to, m)).toBeLessThan(d2(a.from, m))
          // and the arrow stays on its own side of the midline, clear of the joint's ring
          const j = project(camera, p)
          const side = Math.sign(j.x - m[0])
          for (const q of [a.from, a.to]) expect(Math.sign(q[0] - m[0])).toBe(side)
          expect(Math.min(d2(a.from, [j.x, j.y]), d2(a.to, [j.x, j.y]))).toBeGreaterThanOrEqual(ARROW_GAP - 1e-9)
        }
      })
    }
  })

  it('`out` from crossed hands: the pair leaves the hands outward (← ●● →), never one ↔ through both rings', () => {
    // crossed hold of the reverse fly: the hands ~10 cm apart, each past the midline
    const { clip, e, bounds } = frame('cable-reverse-fly', 0.96)
    const camera = stillCamera(clip.camera, bounds, 'front')
    const s = e.solved
    const shapes = buildOverlays({
      solved: s,
      camera,
      highlight: ['lGrip', 'rGrip'],
      overlays: [
        { type: 'arrow', joint: 'lGrip', dir: 'out' },
        { type: 'arrow', joint: 'rGrip', dir: 'out' },
      ],
    })
    const [l, r] = only(shapes, 'arrow')
    expect([l.joint, r.joint]).toEqual(['lGrip', 'rGrip'])
    const jl = project(camera, s.joints.lGrip)
    const jr = project(camera, s.joints.rGrip)
    // crossed: the left hand is on the screen's left of the right hand (front view: the lifter's left is screen right)
    expect(jl.x).toBeLessThan(jr.x)
    expect(segmentsMeet(l.from, l.to, r.from, r.to)).toBe(false)
    const x0 = Math.min(jl.x, jr.x)
    const x1 = Math.max(jl.x, jr.x)
    // each arrow's tail lies outside the pair, clear of the far ring, and it points away from the pair
    for (const a of [l, r]) {
      expect(a.from[0] < x0 - ARROW_GAP + 1e-9 || a.from[0] > x1 + ARROW_GAP - 1e-9).toBe(true)
      const outward = a.from[0] > x1 ? 1 : -1
      expect(Math.sign(a.to[0] - a.from[0])).toBe(outward)
    }
    // each still points the lifter's own way: the left hand's arrow to the lifter's left (screen right)
    expect(l.to[0]).toBeGreaterThan(l.from[0])
    expect(r.to[0]).toBeLessThan(r.from[0])
  })

  it('`out` from hands that have not crossed starts at the joint, full length', () => {
    const { clip, e, bounds } = frame('cable-reverse-fly', 0.33)
    const camera = stillCamera(clip.camera, bounds, 'front')
    const s = e.solved
    const [a] = only(buildOverlays({ solved: s, camera, overlays: [{ type: 'arrow', joint: 'lGrip', dir: 'out' }] }), 'arrow')
    const j = project(camera, s.joints.lGrip)
    expect(d2(a.from, [j.x, j.y])).toBeCloseTo(ARROW_GAP, 6)
    expect(d2(a.to, [j.x, j.y])).toBeCloseTo(ARROW_LEN, 6)
  })

  it('an `in` arrow with room before the midline starts at the joint and stops short of it', () => {
    // hands wide at the T: plenty of room
    const { clip, e, bounds } = frame('cable-reverse-fly', 0.33)
    const camera = stillCamera(clip.camera, bounds, 'front')
    const s = e.solved
    const [a] = only(buildOverlays({ solved: s, camera, overlays: [{ type: 'arrow', joint: 'lGrip', dir: 'in' }] }), 'arrow')
    const j = project(camera, s.joints.lGrip)
    const m = project(camera, midlineOf(s, 'lGrip', s.joints.lGrip))
    expect(d2(a.from, [j.x, j.y])).toBeCloseTo(ARROW_GAP, 6)
    expect(Math.abs(a.to[0] - j.x)).toBeLessThanOrEqual(0.4 * Math.abs(m.x - j.x) + 1e-9)
    expect(Math.abs(a.to[0] - m.x)).toBeGreaterThan(0.1)
  })
})
