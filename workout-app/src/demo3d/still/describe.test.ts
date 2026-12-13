/** The overlay of a pose still read out: part names with their side, in both languages. */
import { describe, expect, it } from 'vitest'
import { describeStill } from './describe'
import type { StillShape } from './overlay'
import { partName, stillStrings } from './strings'

const en = stillStrings.en.describe
const he = stillStrings.he.describe

describe('part names with their side', () => {
  it('English puts the side on the limb', () => {
    expect(partName(en, 'lElbow')).toBe('left elbow')
    expect(partName(en, 'rGrip')).toBe('right hand')
    expect(partName(en, 'lCalfBack')).toBe('left calf')
    expect(partName(en, 'lUpperThigh')).toBe('left upper thigh')
    expect(partName(en, 'lUpperArmBack')).toBe('back of the left upper arm')
    expect(partName(en, 'rUpperArmBack')).toBe('back of the right upper arm')
    expect(partName(en, 'lThighBack')).toBe('back of the left thigh')
    expect(partName(en, 'lElbowBack')).toBe('back of the left elbow')
    expect(partName(en, 'rKneeFront')).toBe('front of the right knee')
    expect(partName(en, 'lBall')).toBe('ball of the left foot')
    // midline names have no side
    expect(partName(en, 'headBack')).toBe('back of the head')
    expect(partName(en, 'sternum')).toBe('breastbone')
    expect(partName(en, 'nothing-like-this')).toBe('marked point')
  })

  it('Hebrew: construct forms, the side word after the noun', () => {
    expect(partName(he, 'lElbow')).toBe('מרפק שמאל')
    expect(partName(he, 'lCalfBack')).toBe('גב שוק שמאל')
    expect(partName(he, 'lThighBack')).toBe('גב ירך שמאל')
    expect(partName(he, 'rUpperThigh')).toBe('חלק עליון של ירך ימין')
    expect(partName(he, 'lUpperArmBack')).toBe('גב זרוע שמאל')
    expect(partName(he, 'lElbowBack')).toBe('גב מרפק שמאל')
    expect(partName(he, 'lBall')).toBe('כרית כף רגל שמאל')
  })

  it('no Hebrew part is an adjective phrase (the side word would land between noun and adjective)', () => {
    for (const v of Object.values(he.part)) expect(v).not.toMatch(/(ית|ונה|ני)$/)
  })
})

describe('describeStill', () => {
  const shapes: StillShape[] = [
    { kind: 'angle', joint: 'lKnee', vertex: [0, 0], arc: [], rays: [[0, 0], [0, 0]], label: [0, 0], degrees: 90 },
    { kind: 'level', at: 'hip', y: 0.5 },
    { kind: 'arrow', joint: 'lUpperThigh', dir: 'in', from: [0, 0], to: [0.1, 0] },
    { kind: 'ring', name: 'lCalfBack', at: [0, 0], hidden: false },
    { kind: 'ring', name: 'lUpperArmBack', at: [0, 0], hidden: true },
  ]

  it('English', () => {
    expect(describeStill(shapes, en)).toBe(
      'Left knee angle ⁦90°⁩. Line at hip height. Arrow in at the left upper thigh. Marked: left calf, back of the left upper arm.',
    )
  })

  it('Hebrew', () => {
    expect(describeStill(shapes, he)).toBe('זווית ברך שמאל ⁦90°⁩. קו בגובה האגן. חץ פנימה בחלק עליון של ירך שמאל. סימון: גב שוק שמאל, גב זרוע שמאל.')
  })
})
