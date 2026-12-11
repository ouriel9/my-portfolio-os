/**
 * Dev overlay for the anatomy layer (V3-SPEC §8.1): `?clip=<id>&anatomy=muscles|work&debug=uv|regions|fibre|slots&loa=1`.
 *
 * - `debug=uv`: u in red, v in green, the outline in white; `regions`: the named sub-regions in flat
 *   colours; `fibre`: the fibre lines alone, full contrast; `slots`: slot 0 / slot 1 coverage.
 * - `loa=1`: each band's line of action (its own `line`, or the sheet's at the band's middle u) drawn
 *   over the figure, and a readout per band of L / L_rest, dL/dt and the computed signal (shortening /
 *   lengthening / holding / stretched).
 * - The panel shows the bake timings (`window.__anatomyBake`) and the last tap (`window.__anatomyTap`).
 */
import { type MutableRefObject, useEffect, useMemo, useRef, useState } from 'react'
import * as THREE from 'three'
import { useFrame } from '@react-three/fiber'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { REST_POSE, anatomyBakeStats, type AnatomyBakeStats } from '../rig/body'
import type { SolvedPose } from '../rig/pose'
import { sideMuscles } from '../anatomy/ids'
import { MECH_SLOTS, MuscleMechanics, measuredRegions, regionLineOfAction } from '../anatomy/mechanics'
import type { AnatomyHit } from '../anatomy/hit'

declare global {
  interface Window {
    __anatomyBake?: AnatomyBakeStats | null
    __anatomyTap?: AnatomyHit | null
  }
}

const SEGMENTS_PER_LINE = 8

/** Lines of action of every baked muscle, following the pose written into `pose`. */
export function AnatomyLines({ pose }: { pose: MutableRefObject<SolvedPose | null> }) {
  const muscles = useMemo(() => sideMuscles(REST_POSE.frames), [])
  const { lines, attr } = useMemo(() => {
    const count = muscles.length * MECH_SLOTS * SEGMENTS_PER_LINE * 2
    const geo = new THREE.BufferGeometry()
    const a = new THREE.BufferAttribute(new Float32Array(count * 3), 3)
    a.setUsage(THREE.DynamicDrawUsage)
    geo.setAttribute('position', a)
    const mat = new THREE.LineBasicMaterial({ color: '#1f6feb', depthTest: false, transparent: true, opacity: 0.85 })
    const l = new THREE.LineSegments(geo, mat)
    l.renderOrder = 10
    l.frustumCulled = false
    return { lines: l, attr: a }
  }, [muscles])
  useEffect(
    () => () => {
      lines.geometry.dispose()
      ;(lines.material as THREE.Material).dispose()
    },
    [lines],
  )
  useFrame(() => {
    const p = pose.current
    if (!p) return
    const arr = attr.array as Float32Array
    let o = 0
    arr.fill(0)
    for (const m of muscles) {
      for (const band of measuredRegions(m.def)) {
        if (!band) continue
        const pts = regionLineOfAction(m, band, p.frames)
        // a fixed number of segments per line (the buffer never grows); unused ones collapse to a point
        for (let k = 0; k < SEGMENTS_PER_LINE; k++) {
          const a = pts[Math.min(pts.length - 1, k)]
          const b = pts[Math.min(pts.length - 1, k + 1)]
          arr.set(a, o)
          arr.set(b, o + 3)
          o += 6
        }
      }
    }
    attr.needsUpdate = true
  })
  return <primitive object={lines} />
}

/** Bake timings, per-muscle mechanics and the last tap. */
export function AnatomyPanel({ pose, tap }: { pose: MutableRefObject<SolvedPose | null>; tap: AnatomyHit | null }) {
  const muscles = useMemo(() => sideMuscles(REST_POSE.frames), [])
  const mech = useMemo(() => new MuscleMechanics(muscles, REST_POSE.frames), [muscles])
  const out = useRef<HTMLPreElement>(null)
  const [bake, setBake] = useState<AnatomyBakeStats | null>(null)
  useEffect(() => {
    // the geometry (and the bake) is built when the first viewer mounts
    let raf = 0
    const poll = () => {
      const b = anatomyBakeStats()
      if (b) {
        window.__anatomyBake = b
        setBake(b)
      } else raf = requestAnimationFrame(poll)
    }
    poll()
    return () => cancelAnimationFrame(raf)
  }, [])
  useEffect(() => {
    let raf = 0
    let last = performance.now()
    const loop = () => {
      raf = requestAnimationFrame(loop)
      const p = pose.current
      if (!p || !out.current) return
      const now = performance.now()
      mech.update(p, (now - last) / 1000)
      last = now
      out.current.textContent = muscles
        .filter((m) => m.side === 'l')
        .flatMap((m) =>
          measuredRegions(m.def).flatMap((b, k) => {
            if (!b) return []
            const s = mech.signal(m.id, k)
            const j = m.id * MECH_SLOTS + k
            return `${b.id}.${m.side}  L/L0 ${mech.ratio[j].toFixed(3)}  dL/dt ${mech.rate[j] >= 0 ? '+' : ''}${mech.rate[j].toFixed(2)}/s  ${s.action}${s.stretched ? ' · stretched' : ''}`
          }),
        )
        .join('\n')
    }
    loop()
    return () => cancelAnimationFrame(raf)
  }, [mech, muscles, pose])
  useEffect(() => {
    window.__anatomyTap = tap
  }, [tap])
  return (
    <div
      id="anatomy-panel"
      style={{
        position: 'absolute',
        right: 8,
        top: 6,
        maxWidth: '60vw',
        font: '11px ui-monospace, monospace',
        color: '#222',
        background: 'rgba(255,255,255,0.8)',
        padding: '4px 6px',
        borderRadius: 4,
        whiteSpace: 'pre-wrap',
      }}
    >
      {bake
        ? `bake ${bake.ms.toFixed(1)} ms (sheets ${bake.sheetsMs.toFixed(1)}, projection ${bake.projectMs.toFixed(1)}, slots ${bake.slotsMs.toFixed(1)}) · whole build ${bake.buildMs.toFixed(0)} ms\n` +
          `covered ${Object.entries(bake.covered)
            .map(([id, n]) => `${MUSCLE_DEFS[Number(id) >> 1]?.id ?? id}.${Number(id) % 2 ? 'r' : 'l'}=${n}`)
            .join(' ')}${bake.conflicts.length ? `  CONFLICTS ${JSON.stringify(bake.conflicts)}` : ''}${bake.overfull ? `  OVERFULL ${bake.overfull}` : ''}`
        : 'bake: pending'}
      {'\n'}
      {tap
        ? `tap: ${tap.muscle ? `${tap.muscle.id}.${tap.side} u=${tap.u?.toFixed(2)} v=${tap.v?.toFixed(2)} region=${tap.region ?? '-'}` : 'no muscle sheet'} group=${tap.group ?? '-'}`
        : 'tap: -'}
      <pre ref={out} style={{ margin: '4px 0 0', font: 'inherit' }} />
    </div>
  )
}
