// @vitest-environment node
/**
 * Camera presets: Front / Side / Back must show the figure's face, side and
 * back whichever way a clip's set-up turns the figure.
 */
import { describe, expect, it } from 'vitest'
import { listClips } from '../clips/registry'
import { evaluateClip } from '../clips/evaluate'
import { DEG } from '../rig/math'
import { presetAngles, viewDir, type PresetCamera } from './fit'

/** Signed difference a − b in (−180, 180]. */
const angleDiff = (a: number, b: number) => {
  const d = (((a - b) % 360) + 360) % 360
  return d > 180 ? d - 360 : d
}

describe('presetAngles', () => {
  const hero: PresetCamera = { azimuthDeg: 52, elevationDeg: 14 }

  it('front / side / back are absolute for a figure facing +Z', () => {
    expect(presetAngles('front', hero)?.azimuthDeg).toBe(0)
    expect(presetAngles('side', hero)?.azimuthDeg).toBe(90)
    expect(presetAngles('back', hero)?.azimuthDeg).toBe(180)
  })

  it('turn with facingDeg, and sideView picks the side', () => {
    const turned: PresetCamera = { ...hero, facingDeg: 180 }
    expect(presetAngles('front', turned)?.azimuthDeg).toBe(180)
    expect(presetAngles('side', turned)?.azimuthDeg).toBe(270)
    expect(presetAngles('back', turned)?.azimuthDeg).toBe(0)
    expect(presetAngles('side', { ...turned, sideView: 'right' })?.azimuthDeg).toBe(90)
    expect(presetAngles('side', { ...hero, facingDeg: 90 })?.azimuthDeg).toBe(180)
  })

  it('top and three-quarter keep the hero azimuth', () => {
    const turned: PresetCamera = { ...hero, facingDeg: 180, sideView: 'right' }
    expect(presetAngles('three-quarter', turned)).toEqual({ azimuthDeg: 52, elevationDeg: 14 })
    expect(presetAngles('top', turned)).toEqual({ azimuthDeg: 52, elevationDeg: 72 })
    expect(presetAngles('free', turned)).toBeNull()
  })
})

describe('clip facing', () => {
  // The pelvis frame's x axis is the figure's left. Standing, lying or bent over,
  // the presets assume it points at facingDeg + 90 (+X by default).
  for (const clip of listClips()) {
    it(`${clip.id}: the Side preset looks at the figure's ${clip.camera.sideView ?? 'left'} side`, () => {
      const left = evaluateClip(clip, 0).solved.frames.pelvis.x
      const horizontal = Math.hypot(left[0], left[2])
      expect(horizontal, 'the left axis is not vertical').toBeGreaterThan(0.5)
      const leftAz = Math.atan2(left[0], left[2]) / DEG
      expect(Math.abs(angleDiff(leftAz, (clip.camera.facingDeg ?? 0) + 90)), `figure's left at ${leftAz.toFixed(0)}°`).toBeLessThan(25)

      const side = presetAngles('side', clip.camera)!
      const d = viewDir(side.azimuthDeg, 0)
      const toward = (d[0] * left[0] + d[2] * left[2]) / horizontal
      expect(clip.camera.sideView === 'right' ? -toward : toward).toBeGreaterThan(0.9)
    })
  }
})
