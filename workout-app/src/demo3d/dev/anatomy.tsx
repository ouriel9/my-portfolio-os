/**
 * Dev overlay for the anatomy layer (V3-SPEC §8.1): `?clip=<id>&anatomy=muscles|work&debug=uv|regions|fibre|slots&loa=1`.
 *
 * - `debug=uv`: u in red, v in green, the outline in white; `regions`: the named sub-regions in flat
 *   colours; `fibre`: the fibre lines alone, full contrast; `slots`: slot 0 / slot 1 coverage.
 * - `loa=1`: each muscle's line of action (u = 0, 0.5, 1) drawn over the figure, and a readout of
 *   L / L_rest, dL/dt and the computed signal (shortening / lengthening / holding / stretched).
 * - The panel shows the bake timings (`window.__anatomyBake`) and the last tap (`window.__anatomyTap`).
 */
import { type MutableRefObject, useEffect, useMemo, useRef, useState } from 'react'
import * as THREE from 'three'
import { useFrame } from '@react-three/fiber'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { REST_POSE, anatomyBakeStats, type AnatomyBakeStats } from '../rig/body'
import type { SolvedPose } from '../rig/pose'
import { sideMuscles } from '../anatomy/ids'
import { MuscleMechanics, lineOfAction } from '../anatomy/mechanics'
import type { AnatomyHit } from '../anatomy/hit'

declare global {
  interface Window {
    __anatomyBake?: AnatomyBakeStats | null
    __anatomyTap?: AnatomyHit | null
  }
}

const LINE_US = [0, 0.5, 1]
const SEGMENTS_PER_LINE = 8

/** Lines of action of every baked muscle, following the pose written into `pose`. */
export function AnatomyLines({ pose }: { pose: MutableRefObject<SolvedPose | null> }) {
  const muscles = useMemo(() => sideMuscles(REST_POSE.frames), [])
  const { lines, attr } = useMemo(() => {
    const count = muscles.length * LINE_US.length * SEGMENTS_PER_LINE * 2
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
    for (const m of muscles) {
      for (const u of LINE_US) {
        const pts = lineOfAction(m, p.frames, u)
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
        .map((m) => {
          const s = mech.signal(m.id)
          return `${m.def.id}.${m.side}  L/L0 ${mech.ratio[m.id].toFixed(3)}  dL/dt ${mech.rate[m.id] >= 0 ? '+' : ''}${mech.rate[m.id].toFixed(2)}/s  ${s.action}${s.stretched ? ' · stretched' : ''}`
        })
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
            .join(' ')}${bake.conflicts.length ? `  CONFLICTS ${JSON.stringify(bake.conflicts)}` : ''}`
        : 'bake: pending'}
      {'\n'}
      {tap
        ? `tap: ${tap.muscle ? `${tap.muscle.id}.${tap.side} u=${tap.u?.toFixed(2)} v=${tap.v?.toFixed(2)} region=${tap.region ?? '-'}` : 'no muscle sheet'} group=${tap.group ?? '-'}`
        : 'tap: -'}
      <pre ref={out} style={{ margin: '4px 0 0', font: 'inherit' }} />
    </div>
  )
}
