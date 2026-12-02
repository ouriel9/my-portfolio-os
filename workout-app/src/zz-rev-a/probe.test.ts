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
const ENV = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env

it('probe', () => {
  const ids = (ENV.CLIP ?? '').split(',').filter(Boolean)
  const ts = (ENV.TS ?? '0,0.25,0.5,0.75').split(',').map(Number)
  for (const id of ids) {
    const clip = getClip(id)!
    console.log(`\n### ${id}  dur=${clip.durationSec.toFixed(2)}s phases=${clip.phases.map((p) => `${p.key}@${p.at.toFixed(2)}`).join(' ')}`)
    if (ENV.VAL) {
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

it('ohp forearm', () => {
  const clip = getClip('standing-overhead-press')
  if (!clip || !ENV.OHP) return
  for (let i = 0; i <= 10; i++) {
    const t = 0.0 + (i / 10) * 0.28
    const s = evaluateClip(clip, t).solved
    const J = s.joints as Record<string, V>
    const fa = sub(J.lGrip, J.lElbow)
    const side = (Math.atan2(-fa[2], fa[1]) * 180) / Math.PI
    const front = (Math.atan2(-fa[0], fa[1]) * 180) / Math.PI
    console.log(`t=${t.toFixed(3)} barY=${J.lGrip[1].toFixed(3)} elbow=${s.angles.lElbow.toFixed(0)} foreLeanSide(hand behind elbow +)=${side.toFixed(0)} foreLeanFront(hand inside +)=${front.toFixed(0)} elbowY-shY=${(J.lElbow[1] - J.lShoulder[1]).toFixed(3)} elbowZ=${J.lElbow[2].toFixed(3)} wdev=${s.angles.lWristDev.toFixed(0)} twist=${s.angles.lForearmTwist.toFixed(0)}`)
  }
})

it('rope knobs', () => {
  if (!ENV.ROPE) return
  for (const id of ['face-pull', 'overhead-cable-triceps-extension', 'rope-triceps-pushdown']) {
    const clip = getClip(id)!
    for (const t of (ENV.TS ?? '0,0.15,0.3').split(',').map(Number)) {
      const e = evaluateClip(clip, t)
      const st = e.frame.props!.tower as { left: V; right: V; axisL: V }
      const model = clip.props.tower as { anchors(s: unknown): Record<string, { p: V }> }
      const C = model.anchors(st).carabiner.p
      let d = nrm(st.axisL)
      if (dot(d, sub(C, st.left)) > 0) d = [-d[0], -d[1], -d[2]]
      const strand = nrm(sub(st.left, C))
      const J = e.solved.joints as Record<string, V>
      console.log(`${id} t=${t} G=${f(st.left)} C=${f(C)} knobDir=${f(d)} strandDir=${f(strand)} bend=${n(ang(d, strand))} forearm=${f(nrm(sub(J.lWrist, J.lElbow)))}`)
    }
  }
})

it('palms', () => {
  if (!ENV.PALM) return
  for (const id of ENV.PALM.split(',')) {
    const clip = getClip(id)!
    for (const t of (ENV.TS ?? '0,0.3').split(',').map(Number)) {
      const s = evaluateClip(clip, t).solved
      const H = s.frames.lHand
      console.log(`${id} t=${t} lHand x=${f(H.x as V)} y=${f(H.y as V)} z=${f(H.z as V)}`)
    }
  }
})

it('rope side', () => {
  if (!ENV.SIDE) return
  for (const id of ['face-pull', 'overhead-cable-triceps-extension', 'rope-triceps-pushdown']) {
    const clip = getClip(id)!
    const out: string[] = []
    for (let i = 0; i < 40; i++) {
      const t = i / 40
      const e = evaluateClip(clip, t)
      const st = e.frame.props!.tower as { left: V; right: V; axisL: V }
      const model = clip.props.tower as { anchors(s: unknown): Record<string, { p: V }> }
      const C = model.anchors(st).carabiner.p
      const th = nrm(st.axisL) // thumb (signed, as the clip passes it)
      const awayDot = -dot(th, nrm(sub(C, st.left))) // + => +thumb points away from C
      out.push(`${t.toFixed(3)}:${awayDot.toFixed(2)}`)
    }
    console.log(id, out.join(' '))
  }
})

it('exit continuity', () => {
  if (!ENV.CONT) return
  for (const id of ['face-pull', 'overhead-cable-triceps-extension', 'rope-triceps-pushdown']) {
    const clip = getClip(id)!
    let prev: V | null = null
    let worst = 0
    let worstT = 0
    for (let i = 0; i <= 200; i++) {
      const t = i / 200
      const st = evaluateClip(clip, t).frame.props!.tower as { exitL: V; exitR: V }
      const d = nrm(st.exitL)
      if (prev) {
        const a = ang(prev, d)
        if (a > worst) { worst = a; worstT = t }
      }
      prev = d
    }
    console.log(`${id} max exit-direction step ${worst.toFixed(1)}° at t=${worstT.toFixed(3)}`)
  }
})
