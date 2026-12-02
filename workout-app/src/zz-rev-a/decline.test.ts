// @vitest-environment node
// TEMPORARY reviewer probe (rev-a)
import { it } from 'vitest'
import { Barbell, Bench } from '@/demo3d/props'
import { type Side, solvePose } from '@/demo3d/rig/pose'
import { type V3, add, addScaled, scale, thumbOnBar } from '@/demo3d/clips/helpers'
import { settleSupine, solveForearmVerticalGrip, torsoSurface } from '@/demo3d/clips/b1-bench-body'

const sub = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
const dot = (a: V3, b: V3) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
const len = (a: V3) => Math.hypot(...a)
const ang = (a: V3, b: V3) => (Math.acos(dot(a, b) / len(a) / len(b)) * 180) / Math.PI

it('decline variants', () => {
  const bench = new Bench({ position: [0, 0, 0], raisePlates: 6 })
  const { BASE, solved, N } = settleSupine(bench, { tilt: 6, hipAlong: -0.13 })
  const ty = solved.frames.thorax.y as V3
  const feet: V3 = [-ty[0], -ty[1], -ty[2]]
  for (const r of [0.3]) {
    for (const pz of [0.1, 0.13, 0.16]) {
      for (const cap of [0.42, 0.41]) {
        const BOTTOM = addScaled(torsoSurface(solved, r, 1), N, Barbell.SHAFT_RADIUS + 0.004)
        const armSpec = (side: Side, barC: V3, hw: number) => {
          const sx = side === 'l' ? 1 : -1
          const grip = add(barC, scale([1, 0, 0], sx * hw))
          return { grip, thumb: thumbOnBar([1, 0, 0], side, 'in'), wristFlex: -14, poleTarget: add(grip, [sx * 0.03, -0.55, pz]) as V3 }
        }
        const solvedHw = solveForearmVerticalGrip(BASE, BOTTOM, armSpec)
        const hw = Math.min(cap, solvedHw)
        const s = solvePose({ ...BASE, arms: { l: armSpec('l', BOTTOM, hw), r: armSpec('r', BOTTOM, hw) } })
        const J = s.joints
        const ua = sub(J.lElbow, J.lShoulder)
        console.log(
          `r=${r} pz=${pz} cap=${cap} hw=${hw.toFixed(3)} (solved ${solvedHw.toFixed(3)}) elbow=${s.angles.lElbow.toFixed(0)} uaTorso=${ang(ua, feet).toFixed(0)} foreVsY=${ang(sub(J.lWrist, J.lElbow), [0, 1, 0]).toFixed(0)} elbowY=${J.lElbow[1].toFixed(3)} barZ=${BOTTOM[2].toFixed(3)} reach=${s.diagnostics.reachErrors.lHand?.toFixed(4)}`,
        )
      }
    }
  }
  console.log('bench top at foot end', bench.padPoint(-0.33), 'hinge', bench.padPoint(0), 'tilt', (bench.tilt * 180) / Math.PI)
  console.log('pelvis', solved.joints.pelvis, 'sitBones-ish')
})

it('decline thigh vs seat edge', async () => {
  const { getClip } = await import('@/demo3d/clips/registry')
  const { evaluateClip } = await import('@/demo3d/clips/evaluate')
  const clip = getClip('decline-barbell-bench-press')!
  const bench = (clip.props as { bench: Bench }).bench
  const s = evaluateClip(clip, 0).solved
  const H = s.joints.lHip as V3
  const K = s.joints.lKnee as V3
  const segDist = (p: V3) => {
    const d = sub(K, H)
    const t = Math.max(0, Math.min(1, dot(sub(p, H), d) / dot(d, d)))
    const q: V3 = [H[0] + d[0] * t, H[1] + d[1] * t, H[2] + d[2] * t]
    return { dist: len(sub(p, q)), t }
  }
  let worst = { dist: 9, t: 0, s: 0 }
  for (let i = 0; i <= 33; i++) {
    const sPad = -i / 100
    const p = bench.padPoint(sPad, 0.135)
    const r = segDist(p)
    if (r.dist < worst.dist) worst = { ...r, s: sPad }
  }
  console.log('closest seat-edge point to thigh axis', worst, 'hip', H, 'knee', K)
})
