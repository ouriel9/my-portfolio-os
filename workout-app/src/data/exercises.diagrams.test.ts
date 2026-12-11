// @vitest-environment node
/**
 * The two pose-diagram rules of docs/V2-CONTRACTS.md §3 that a name or a direction alone can
 * not settle, checked against every cue file and against the still code that draws them:
 *
 *  - `chest` is both a muscle id and a rig landmark. In cue files it is always the muscle (a
 *    tint, no ring); a ring or an arrow at the chest uses the `sternum` landmark.
 *  - Arrows use a half body frame: up / down = world vertical for every pose; forward / back =
 *    the lifter's heading, used only where the lifter is not lying (lying, "forward" is the
 *    chest normal, i.e. vertical); in / out = along the left-right axis, from a left / right point.
 */
import { describe, expect, it } from 'vitest'
import { MUSCLES, type DiagramSpec, type PoseOverlay } from '@/core/types'
import { evaluateClip } from '@/demo3d/clips/evaluate'
import { getClip } from '@/demo3d/clips/registry'
import { ANGLE_JOINTS, POSE_TARGETS } from '@/demo3d/rig/landmarks'
import { splitHighlight } from '@/demo3d/still/cache'
import { stillShapes } from '@/demo3d/still/engine'
import { isLying, lifterDir } from '@/demo3d/still/overlay'
import * as rules from '../../scripts/cue-rules.mjs'

type Pose = Extract<DiagramSpec, { kind: 'pose' }>
type Arrow = Extract<PoseOverlay, { type: 'arrow' }>
interface CueFile {
  id: string
  cues: Array<{ id: string; diagram?: DiagramSpec }>
}

const FILES = import.meta.glob<CueFile>('../../docs/research/cues/*.json', { eager: true, import: 'default' })
const CUE_FILES = Object.entries(FILES)
  .filter(([path]) => !path.split('/').pop()!.startsWith('_'))
  .map(([, file]) => file)

/** Every pose diagram in the cue files (compare sides included), with where it sits. */
const POSES: Array<{ where: string; exerciseId: string; pose: Pose }> = []
for (const file of CUE_FILES)
  for (const cue of file.cues) {
    const walk = (d: DiagramSpec | undefined, tag: string) => {
      if (!d) return
      if (d.kind === 'pose') POSES.push({ where: `${file.id}/${cue.id}${tag}`, exerciseId: file.id, pose: d })
      if (d.kind === 'compare') {
        walk(d.good, ' (good)')
        walk(d.bad, ' (bad)')
      }
    }
    walk(cue.diagram, '')
  }
const ARROWS = POSES.flatMap(({ where, exerciseId, pose }) =>
  (pose.overlays ?? []).filter((o): o is Arrow => o.type === 'arrow').map((arrow) => ({ where, exerciseId, phase: pose.phase, arrow })),
)

const MUSCLE_IDS = new Set<string>(MUSCLES)
const ctx = { exerciseIds: CUE_FILES.map((f) => f.id), poseTargets: POSE_TARGETS, angleJoints: ANGLE_JOINTS, muscles: MUSCLES }
const solvedAt = (exerciseId: string, phase: number) => evaluateClip(getClip(exerciseId)!, phase).solved

describe('the cue files have pose diagrams to check', () => {
  it('finds pose diagrams and arrows', () => {
    expect(CUE_FILES.length).toBeGreaterThanOrEqual(44)
    expect(POSES.length).toBeGreaterThan(100)
    expect(ARROWS.length).toBeGreaterThan(10)
  })
})

describe('`chest` is the muscle, `sternum` the point (V2-CONTRACTS §3)', () => {
  it('chest is the only name that is both a muscle id and a joint / landmark', () => {
    // a new overlap needs the same decision: extend this rule (and the contract) first
    expect(POSE_TARGETS.filter((n) => MUSCLE_IDS.has(n))).toEqual(['chest'])
  })

  it('the pose still tints `chest` and rings `sternum`', () => {
    expect(splitHighlight(['chest', 'sternum'])).toEqual({ muscles: ['chest'], targets: ['sternum'] })
    const rings = stillShapes({ clipId: 'push-up', phase: 0.58, view: 'side', highlight: ['chest', 'sternum'] })
      .filter((s) => s.kind === 'ring')
      .map((s) => (s.kind === 'ring' ? s.name : ''))
    expect(rings).toEqual(['sternum'])
  })

  it('every highlight splits into muscle tints and rings exactly by the muscle list', () => {
    const wrong = POSES.filter(({ pose }) => {
      const h = pose.highlight ?? []
      const { muscles, targets } = splitHighlight(h)
      return JSON.stringify(muscles) !== JSON.stringify(h.filter((n) => MUSCLE_IDS.has(n))) || JSON.stringify(targets) !== JSON.stringify(h.filter((n) => !MUSCLE_IDS.has(n)))
    }).map((p) => p.where)
    expect(wrong).toEqual([])
  })

  it('no arrow is anchored at a muscle id (an arrow at the chest uses `sternum`)', () => {
    expect(ARROWS.filter(({ arrow }) => MUSCLE_IDS.has(arrow.joint)).map((a) => a.where)).toEqual([])
    const bad = { kind: 'pose', phase: 0.5, view: 'side', overlays: [{ type: 'arrow', joint: 'chest', dir: 'up' }] }
    expect(rules.validateDiagram(bad, ctx).join('\n')).toContain('"chest" is a muscle id')
    const good = { kind: 'pose', phase: 0.5, view: 'side', highlight: ['chest', 'sternum'], overlays: [{ type: 'arrow', joint: 'sternum', dir: 'up' }] }
    expect(rules.validateDiagram(good, ctx)).toEqual([])
  })
})

describe('arrow frame: up / down = world vertical (V2-CONTRACTS §3)', () => {
  it('up / down arrows point straight up / down in the world, lying lifters included', () => {
    const off = ARROWS.filter(({ arrow }) => arrow.dir === 'up' || arrow.dir === 'down')
      .filter(({ exerciseId, phase, arrow }) => {
        const v = lifterDir(solvedAt(exerciseId, phase), arrow.joint, arrow.dir)
        return Math.abs(v[0]) > 1e-9 || Math.abs(v[2]) > 1e-9 || v[1] !== (arrow.dir === 'up' ? 1 : -1)
      })
      .map((a) => a.where)
    expect(off).toEqual([])
    // the frame holds for a lying lifter too (supine bench: up = toward the ceiling)
    expect(lifterDir(solvedAt('barbell-bench-press', 0), 'sternum', 'up')).toEqual([0, 1, 0])
  })

  it('forward / back arrows only where the lifter is not lying (lying, forward is vertical: use up / down)', () => {
    const lying = ARROWS.filter(({ arrow }) => arrow.dir === 'forward' || arrow.dir === 'back')
      .filter(({ exerciseId, phase }) => isLying(solvedAt(exerciseId, phase)))
      .map((a) => a.where)
    expect(lying).toEqual([])
    // and the still code still means that: lying on a bench, forward points at the ceiling
    expect(lifterDir(solvedAt('barbell-bench-press', 0), 'sternum', 'forward')[1]).toBeGreaterThan(0.9)
  })

  it('in / out arrows start at a left / right point', () => {
    expect(ARROWS.filter(({ arrow }) => (arrow.dir === 'in' || arrow.dir === 'out') && !/^[lr][A-Z]/.test(arrow.joint)).map((a) => a.where)).toEqual([])
    const bad = { kind: 'pose', phase: 0.5, view: 'front', overlays: [{ type: 'arrow', joint: 'pelvis', dir: 'out' }] }
    expect(rules.validateDiagram(bad, ctx).join('\n')).toContain('"out" needs a left / right joint or landmark')
  })
})
