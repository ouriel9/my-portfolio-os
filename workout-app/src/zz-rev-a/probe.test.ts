// @vitest-environment node
// TEMPORARY reviewer probe (rev-a) — prints clip metrics; removed after review.
import { it } from 'vitest'
import { getClip } from '@/demo3d/clips/registry'
import { evaluateClip } from '@/demo3d/clips/evaluate'
import { validateClip, formatReport } from '@/demo3d/rig/validate'
import { landmark } from '@/demo3d/rig/landmarks'

type V = [number, number, number]
const sub = (a: V, b: V): V => [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
const dot = (a: V, b: V) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
const len = (a: V) => Math.hypot(a[0], a[1], a[2])
const nrm = (a: V): V => { const l = len(a) || 1; return [a[0] / l, a[1] / l, a[2] / l] }
const ang = (a: V, b: V) => (Math.acos(Math.max(-1, Math.min(1, dot(nrm(a), nrm(b))))) * 180) / Math.PI
const f = (v: V) => `[${v.map((x) => x.toFixed(3)).join(',')}]`
const n = (x: number, d = 0) => x.toFixed(d)

it('probe', () => {
  const ids = (process.env.CLIP ?? '').split(',').filter(Boolean)
  const ts = (process.env.TS ?? '0,0.25,0.5,0.75').split(',').map(Number)
  for (const id of ids) {
    const clip = getClip(id)!
    console.log(`\n### ${id}  dur=${clip.durationSec.toFixed(2)}s phases=${clip.phases.map((p) => `${p.key}@${p.at.toFixed(2)}`).join(' ')}`)
    if (process.env.VAL) {
      const rep = validateClip(clip, { samples: 48 })
      console.log(formatReport(rep))
    }
    for (const t of ts) {
      const e = evaluateClip(clip, t)
      const s = e.solved
      const J = s.joints as Record<string, V>
      const T = s.frames.thorax
      const tx = T.x as V, ty = T.y as V, tz = T.z as V
      const out: string[] = [`t=${t.toFixed(3)}`]
      for (const side of ['l', 'r'] as const) {
        const sh = J[`${side}Shoulder`], el = J[`${side}Elbow`], wr = J[`${side}Wrist`], gr = J[`${side}Grip`]
        const ua = sub(el, sh), fa = sub(wr, el)
        // arm direction in thorax frame
        const loc = (v: V): V => [dot(v, tx), dot(v, ty), dot(v, tz)]
        const ual = nrm(loc(ua))
        const flex = (Math.atan2(ual[2], -ual[1]) * 180) / Math.PI // sagittal elevation fwd
        const abd = (Math.asin(Math.max(-1, Math.min(1, (side === 'l' ? 1 : -1) * ual[0]))) * 180) / Math.PI
        const elevFromDown = ang(ua, [-ty[0], -ty[1], -ty[2]] as V)
        out.push(
          `${side}: elb=${n(side === 'l' ? s.angles.lElbow : s.angles.rElbow)} uaFromTorsoDown=${n(elevFromDown)} uaLoc=${f(ual)} sagFlex=${n(flex)} lat=${n(abd)} foreVsWorldY=${n(ang(fa, [0, 1, 0]))} twist=${n(side === 'l' ? s.angles.lForearmTwist : s.angles.rForearmTwist)} wdev=${n(side === 'l' ? s.angles.lWristDev : s.angles.rWristDev)} grip=${f(gr)} sh=${f(sh)} el=${f(el)}`,
        )
      }
      out.push(`lKnee=${f(J.lKnee)} lAnkle=${f(J.lAnkle)} lHip=${f(J.lHip)} shinVsY=${n(ang(sub(J.lKnee, J.lAnkle), [0, 1, 0]))} thighTorso=${n(ang(sub(J.lKnee, J.lHip), [-ty[0], -ty[1], -ty[2]] as V))}`)
      out.push(`knees=${n(s.angles.lKnee)},${n(s.angles.rKnee)} pelvis=${f(J.pelvis)} head=${f(J.headPivot)} thoraxY=${f(ty)} thoraxZ=${f(tz)}`)
      try {
        out.push(`chest=${f(landmark(s, 'chest') as V)} sternum=${f(landmark(s, 'sternum') as V)} headBack=${f(landmark(s, 'headBack') as V)}`)
      } catch { /* */ }
      out.push(`diag: reach=${JSON.stringify(s.diagnostics.reachErrors)} clamped=${JSON.stringify(s.diagnostics.clamped)} warn=${JSON.stringify(s.diagnostics.warnings)}`)
      out.push(`props=${JSON.stringify(e.frame.props, (_k, v) => (typeof v === 'number' ? Number(v.toFixed(3)) : v))}`)
      console.log(out.join('\n  '))
    }
  }
})
