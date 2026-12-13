/**
 * A cue's pose diagram may ask for the figure's look (DiagramSpec pose `mode`, V3-SPEC §8.1 API): the
 * cue rules (`scripts/cue-rules.mjs`, shared by the build's --check and the cue tests) accept exactly
 * the viewer's modes, so a cue JSON that sets one passes the check and the still renders in that look.
 */
import { describe, expect, it } from 'vitest'
import type { DiagramSpec } from '@/core/types'
import { MUSCLES } from '@/core/types'
import * as rules from '../../../scripts/cue-rules.mjs'
import { ANATOMY_MODE_CODE } from '../anatomy/shader'
import { ANGLE_JOINTS, POSE_TARGETS } from '../rig/landmarks'

const ctx = { exerciseIds: [], poseTargets: POSE_TARGETS, angleJoints: ANGLE_JOINTS, muscles: MUSCLES }
type PoseMode = NonNullable<Extract<DiagramSpec, { kind: 'pose' }>['mode']>

describe('pose diagram mode (cue rules)', () => {
  it('lists the viewer modes, clay first', () => {
    const modes: PoseMode[] = ['clay', 'muscles', 'work']
    expect(rules.POSE_MODES).toEqual(modes)
    expect(rules.POSE_MODES).toEqual(Object.keys(ANATOMY_MODE_CODE))
  })

  it('accepts a pose with each mode and without one', () => {
    const base = { kind: 'pose', phase: 0.5, view: 'side', highlight: ['chest'] }
    expect(rules.validateDiagram(base, ctx)).toEqual([])
    for (const mode of rules.POSE_MODES) expect(rules.validateDiagram({ ...base, mode }, ctx), mode).toEqual([])
  })

  it('rejects an unknown mode, and still rejects unknown keys', () => {
    const base = { kind: 'pose', phase: 0.5, view: 'side' }
    expect(rules.validateDiagram({ ...base, mode: 'xray' }, ctx).join('\n')).toContain('.mode: "xray" is not one of clay, muscles, work')
    expect(rules.validateDiagram({ ...base, look: 'muscles' }, ctx).join('\n')).toContain('look')
  })

  it('keeps the mode inside a compare diagram too', () => {
    const side = (mode: string) => ({ kind: 'pose', phase: 0.5, view: 'side', mode })
    const d = { kind: 'compare', good: side('muscles'), bad: side('clay'), goodLabel: { he: 'נכון', en: 'Right' }, badLabel: { he: 'לא נכון', en: 'Wrong' } }
    expect(rules.validateDiagram(d, ctx)).toEqual([])
  })
})
