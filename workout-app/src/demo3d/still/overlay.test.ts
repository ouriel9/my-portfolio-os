// @vitest-environment node
/** Angle maths, the lifter's frame and the projected overlay shapes of the pose stills. */
import { describe, expect, it } from 'vitest'
import { ANGLE_JOINTS, POSE_TARGETS } from '../rig/landmarks'
import { getClip } from '../clips/registry'
import { clipBounds, evaluateClip } from '../clips/evaluate'
import { type V3, add, dot, len, normalize, scale, sub } from '../rig/math'
import { project, stillCamera } from './camera'
import {
  angleLabel,
  angleRays,
  arcPoints,
  buildOverlays,
  hiddenBehindBody,
  interiorAngle,
  isLying,
  lifterDir,
  pointOf,
  segmentDistance,
} from './overlay'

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
    expect(kinds).toEqual(['level', 'angle', 'arrow', 'arrow', 'depth', 'ring', 'ring'])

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
    expect(buildOverlays({ solved: e.solved, camera, overlays: [{ type: 'level', at: 'pulley' }] })).toEqual([])
  })

  it('the side view dashes the far-side ring', () => {
    const { clip, e, bounds } = frame('seated-dumbbell-curl', 0)
    const camera = stillCamera(clip.camera, bounds, 'side')
    const rings = buildOverlays({ solved: e.solved, camera, highlight: ['lElbow', 'rElbow'] }) as Array<{ name: string; hidden: boolean }>
    expect(rings.find((r) => r.name === 'lElbow')!.hidden).toBe(false)
    expect(rings.find((r) => r.name === 'rElbow')!.hidden).toBe(true)
  })
})
