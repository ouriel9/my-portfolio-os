// @vitest-environment node
/**
 * Every registered clip (and every dev fit-check clip) must be physically
 * consistent over its whole loop: limbs reach their targets (< 1.5 cm), no
 * joint is clamped at an anatomical limit, hands/feet/body stay on the
 * handles, pads and seats the clip declares, nothing goes through the floor,
 * elbows/knees never flip, knees track the toes, and there are no NaNs.
 */
import { describe, expect, it } from 'vitest'
import { listClips } from './clips/registry'
import { DEV_CLIPS } from './dev/gallery'
import { formatReport, validateClip } from './rig/validate'
import { evaluateClip } from './clips/evaluate'
import { MUSCLES } from '@/core/types'
import { buildMannequinGeometry } from './rig/body'
import { CLIP_IDS } from './clip-ids'
import { listClipIds } from './clips/registry'

describe('clip validation', () => {
  for (const clip of [...listClips(), ...DEV_CLIPS]) {
    it(`${clip.id} is physically consistent over 48 samples`, () => {
      const report = validateClip(clip, { samples: 48 })
      expect(report.ok, formatReport(report)).toBe(true)
      expect(report.maxReachError).toBeLessThan(0.015)
    })
  }

  it('clip-ids.ts matches the registry', () => {
    expect([...CLIP_IDS].sort()).toEqual(listClipIds().sort())
  })

  it('the three reference clips are registered', () => {
    const ids = listClips().map((c) => c.id)
    for (const id of ['barbell-bench-press', 'rope-triceps-pushdown', 'leg-extension']) expect(ids).toContain(id)
  })

  it('clips loop seamlessly (t=0 and t→1 poses match)', () => {
    for (const clip of listClips()) {
      const a = evaluateClip(clip, 0).solved.joints
      const b = evaluateClip(clip, 0.99999).solved.joints
      for (const k of Object.keys(a) as (keyof typeof a)[]) {
        const d = Math.hypot(a[k][0] - b[k][0], a[k][1] - b[k][1], a[k][2] - b[k][2])
        expect(d, `${clip.id} ${k}`).toBeLessThan(0.01)
      }
    }
  })

  it('phases are ordered and start at 0', () => {
    for (const clip of listClips()) {
      expect(clip.phases[0].at).toBe(0)
      for (let i = 1; i < clip.phases.length; i++) expect(clip.phases[i].at).toBeGreaterThan(clip.phases[i - 1].at)
    }
  })
})

describe('mannequin', () => {
  it('has muscle weights for every MuscleId', () => {
    const g = buildMannequinGeometry()
    const idx = g.getAttribute('aMusIdx')
    const w = g.getAttribute('aMusW')
    const seen = new Set<number>()
    for (let i = 0; i < idx.count; i++) {
      for (let k = 0; k < 4; k++) if (w.getComponent(i, k) > 0.5) seen.add(Math.round(idx.getComponent(i, k)))
    }
    const missing = MUSCLES.filter((_, i) => !seen.has(i))
    expect(missing).toEqual([])
  })
})
