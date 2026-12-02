/**
 * Drives one clip: owns the clip clock, evaluates the clip every frame, pushes
 * the solved pose into the mannequin and the prop states into the equipment.
 * Nothing here causes React re-renders per frame.
 */
import { useEffect, useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { Mannequin } from '../rig/Mannequin'
import type { MannequinView, MuscleHighlight } from '../rig/mannequin-view'
import type { AnyClip, ClipPhase } from '../clips/types'
import { evaluateClip, wrap01, type EvaluatedFrame } from '../clips/evaluate'
import type { PropModel, PropView } from '../props/types'

export interface ClipSceneProps {
  clip: AnyClip
  playing: boolean
  speed: number
  /** Freeze at this normalised time (scrub). */
  t?: number
  highlight?: MuscleHighlight
  bodyColor?: string
  accent?: string
  onPhase?: (phase: ClipPhase, index: number) => void
  /** Called after each evaluation (dev tools). */
  onEvaluate?: (e: EvaluatedFrame) => void
  /** Fade equipment that blocks the view of the figure. */
  fadeOccluders?: boolean
}

interface LiveProp {
  key: string
  model: PropModel<unknown>
  view: PropView<unknown>
  opacity: number
  box: THREE.Box3
  materials: THREE.Material[]
}

export function ClipScene({
  clip,
  playing,
  speed,
  t,
  highlight,
  bodyColor,
  accent,
  onPhase,
  onEvaluate,
  fadeOccluders = true,
}: ClipSceneProps) {
  const mannequin = useRef<MannequinView>(null)
  const invalidate = useThree((s) => s.invalidate)
  const camera = useThree((s) => s.camera)
  const clock = useRef({ t: 0, phase: -1 })

  const props = useMemo<LiveProp[]>(() => {
    return Object.entries(clip.props).map(([key, model]) => {
      const view = (model as PropModel<unknown>).build()
      const materials: THREE.Material[] = []
      view.object3d.traverse((o) => {
        const m = (o as THREE.Mesh).material
        if (m) for (const mm of Array.isArray(m) ? m : [m]) if (!materials.includes(mm)) materials.push(mm)
      })
      return { key, model: model as PropModel<unknown>, view, opacity: 1, box: new THREE.Box3(), materials }
    })
  }, [clip])
  useEffect(() => () => props.forEach((p) => p.view.dispose()), [props])

  // restart the clock when the clip changes
  useEffect(() => {
    clock.current = { t: 0, phase: -1 }
    invalidate()
  }, [clip, invalidate])

  // keep the loop alive while playing; resume after the tab becomes visible
  useEffect(() => {
    if (playing) invalidate()
    const onVis = () => {
      if (document.visibilityState === 'visible') invalidate()
    }
    document.addEventListener('visibilitychange', onVis)
    return () => document.removeEventListener('visibilitychange', onVis)
  }, [playing, invalidate, t])

  const ray = useMemo(() => new THREE.Ray(), [])
  const tmp = useMemo(() => new THREE.Vector3(), [])

  useFrame((_, dt) => {
    const visible = typeof document === 'undefined' || document.visibilityState !== 'hidden'
    let time: number
    if (t !== undefined) {
      time = wrap01(t)
      clock.current.t = time
    } else {
      if (playing && visible) clock.current.t = wrap01(clock.current.t + (Math.min(dt, 0.05) * speed) / clip.durationSec)
      time = clock.current.t
    }
    const e = evaluateClip(clip, time)
    const m = mannequin.current
    if (m) {
      m.setPose(e.solved)
      m.setEffort(e.frame.effort)
    }
    for (const p of props) p.view.update(e.propStates[p.key])

    // phases
    if (onPhase && clip.phases.length) {
      let idx = 0
      for (let i = 0; i < clip.phases.length; i++) if (time >= clip.phases[i].at) idx = i
      if (idx !== clock.current.phase) {
        clock.current.phase = idx
        onPhase(clip.phases[idx], idx)
      }
    }

    // fade equipment between the camera and the figure
    let fading = false
    if (fadeOccluders) {
      const chest = e.solved.joints.thorax
      const pelvis = e.solved.joints.pelvis
      for (const p of props) {
        if (!p.model.occluder) continue
        let blocked = false
        p.box.setFromObject(p.view.object3d)
        for (const aim of [chest, pelvis]) {
          tmp.set(aim[0], aim[1], aim[2])
          ray.origin.copy(camera.position)
          ray.direction.copy(tmp).sub(camera.position)
          const len = ray.direction.length()
          ray.direction.normalize()
          const hit = ray.intersectBox(p.box, new THREE.Vector3())
          if (hit && hit.distanceTo(camera.position) < len - 0.25) blocked = true
        }
        const goal = blocked ? 0.22 : 1
        const k = 1 - Math.exp(-Math.min(dt, 0.05) * 8)
        const next = Math.abs(goal - p.opacity) < 0.01 ? goal : p.opacity + (goal - p.opacity) * k
        if (next !== p.opacity) {
          fading = true
          p.opacity = next
          for (const mat of p.materials) {
            const base = (mat.userData.baseOpacity as number | undefined) ?? (mat.userData.baseOpacity = mat.opacity)
            mat.opacity = base * next
            const tr = next < 0.999 || base < 1
            if (mat.transparent !== tr) {
              mat.transparent = tr
              mat.depthWrite = !tr || base < 1 ? mat.depthWrite : true
            }
          }
        }
      }
    }

    onEvaluate?.(e)
    if ((playing && t === undefined && visible) || fading) invalidate()
  }, -1)

  return (
    <>
      <Mannequin ref={mannequin} bodyColor={bodyColor} accent={accent} highlight={highlight ?? clip.muscles} />
      {props.map((p) => (
        <primitive key={p.key} object={p.view.object3d} dispose={null} />
      ))}
    </>
  )
}
