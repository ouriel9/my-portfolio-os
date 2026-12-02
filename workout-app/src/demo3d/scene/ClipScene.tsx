/**
 * Drives one clip: owns the clip clock, evaluates the clip every frame, pushes
 * the solved pose into the mannequin and the prop states into the equipment.
 * Nothing here causes React re-renders per frame.
 *
 * Fault isolation: if the clip throws (in `frame()`, in a prop's `build()` or
 * `update()`), or produces a non-finite pose, the scene switches to the
 * neutral idle stance with the muscles still highlighted, hides the clip's
 * equipment and reports the error once through `onClipError` — the Canvas
 * never crashes because of one bad clip.
 */
import { useEffect, useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { Mannequin } from '../rig/Mannequin'
import type { MannequinView, MuscleHighlight } from '../rig/mannequin-view'
import type { AnyClip, ClipPhase } from '../clips/types'
import { evaluateClip, wrap01, type EvaluatedFrame } from '../clips/evaluate'
import type { PropModel, PropView } from '../props/types'
import { fallbackFrame } from './fallback'

export interface ClipSceneProps {
  clip: AnyClip
  playing: boolean
  speed: number
  /** Freeze at this normalised time (scrub). */
  t?: number
  highlight?: MuscleHighlight
  bodyColor?: string
  accent?: string
  secondaryAccent?: string
  onPhase?: (phase: ClipPhase, index: number) => void
  /** Called after each evaluation (dev tools). */
  onEvaluate?: (e: EvaluatedFrame) => void
  /** Called once when the clip fails; the scene then shows the idle stance. */
  onClipError?: (error: unknown, clipId: string) => void
  /** An error already caught while preparing the clip (e.g. framing) → fail immediately. */
  preflightError?: unknown
  /** Fade equipment that blocks the view of the figure. */
  fadeOccluders?: boolean
  /** false = never request frames (off-screen / hidden viewer). */
  active?: boolean
}

interface LiveProp {
  key: string
  model: PropModel<unknown>
  view: PropView<unknown>
}

/** Something that fades when it blocks the camera's view of the figure. */
interface Occluder {
  object: THREE.Object3D
  opacity: number
  box: THREE.Box3
  materials: THREE.Material[]
}

function collectMaterials(o: THREE.Object3D): THREE.Material[] {
  const out: THREE.Material[] = []
  o.traverse((c) => {
    const m = (c as THREE.Mesh).material
    if (m) for (const mm of Array.isArray(m) ? m : [m]) if (!out.includes(mm)) out.push(mm)
  })
  return out
}

function finitePose(e: EvaluatedFrame): boolean {
  const p = e.solved.joints.pelvis
  const h = e.solved.joints.headPivot
  return [...p, ...h].every(Number.isFinite) && Number.isFinite(e.frame.effort)
}

export function ClipScene({
  clip,
  playing,
  speed,
  t,
  highlight,
  bodyColor,
  accent,
  secondaryAccent,
  onPhase,
  onEvaluate,
  onClipError,
  preflightError,
  fadeOccluders = true,
  active = true,
}: ClipSceneProps) {
  const mannequin = useRef<MannequinView>(null)
  const invalidate = useThree((s) => s.invalidate)
  const camera = useThree((s) => s.camera)
  const clock = useRef({ t: 0, phase: -1 })
  const fault = useRef<{ failed: boolean; reported: boolean }>({ failed: false, reported: false })
  const errCb = useRef(onClipError)
  errCb.current = onClipError

  const fail = (err: unknown) => {
    const f = fault.current
    f.failed = true
    if (!f.reported) {
      f.reported = true
      if (errCb.current) errCb.current(err, clip.id)
      else console.error(`[demo3d] clip "${clip.id}" failed; showing the idle stance instead`, err)
    }
  }

  const { props, buildErrors } = useMemo(() => {
    const out: LiveProp[] = []
    const errors: unknown[] = []
    for (const [key, model] of Object.entries(clip.props)) {
      try {
        out.push({ key, model: model as PropModel<unknown>, view: (model as PropModel<unknown>).build() })
      } catch (err) {
        errors.push(err)
      }
    }
    return { props: out, buildErrors: errors }
  }, [clip])
  const occluders = useMemo<Occluder[]>(() => {
    const out: Occluder[] = []
    for (const p of props) {
      if (p.model.occluder) {
        out.push({ object: p.view.object3d, opacity: 1, box: new THREE.Box3(), materials: collectMaterials(p.view.object3d) })
        continue
      }
      p.view.object3d.traverse((o) => {
        if (o.userData.occluder) out.push({ object: o, opacity: 1, box: new THREE.Box3(), materials: collectMaterials(o) })
      })
    }
    return out
  }, [props])
  useEffect(() => () => props.forEach((p) => p.view.dispose()), [props])

  // restart the clock / fault state when the clip changes
  useEffect(() => {
    clock.current = { t: 0, phase: -1 }
    fault.current = { failed: false, reported: false }
    if (preflightError !== undefined) fail(preflightError)
    else if (buildErrors.length) fail(buildErrors[0])
    if (active) invalidate()
  }, [clip, buildErrors, preflightError])

  // keep the loop alive while playing; resume after the tab becomes visible
  useEffect(() => {
    if (!active) return
    if (playing) invalidate()
    const onVis = () => {
      if (document.visibilityState === 'visible') invalidate()
    }
    document.addEventListener('visibilitychange', onVis)
    return () => document.removeEventListener('visibilitychange', onVis)
  }, [playing, invalidate, t, active])

  const ray = useMemo(() => new THREE.Ray(), [])
  const caster = useMemo(() => new THREE.Raycaster(), [])
  const tmp = useMemo(() => new THREE.Vector3(), [])

  useFrame((_, dt) => {
    const visible = typeof document === 'undefined' || document.visibilityState !== 'hidden'
    const run = active && visible
    let time: number
    if (t !== undefined) {
      time = wrap01(t)
      clock.current.t = time
    } else {
      if (playing && run) clock.current.t = wrap01(clock.current.t + (Math.min(dt, 0.05) * speed) / clip.durationSec)
      time = clock.current.t
    }

    let e: EvaluatedFrame | null = null
    if (!fault.current.failed) {
      try {
        e = evaluateClip(clip, time)
        if (!finitePose(e)) throw new Error(`clip "${clip.id}" produced a non-finite pose at t=${time.toFixed(3)}`)
        for (const p of props) p.view.update(e.propStates[p.key])
      } catch (err) {
        e = null
        fail(err)
      }
    }
    const failed = fault.current.failed
    const shown = e ?? fallbackFrame(t !== undefined ? 0 : time)
    const m = mannequin.current
    if (m) {
      m.setPose(shown.solved)
      m.setEffort(failed ? 0.4 : shown.frame.effort)
    }
    for (const p of props) p.view.object3d.visible = !failed

    // phases
    if (!failed && onPhase && clip.phases.length) {
      let idx = 0
      for (let i = 0; i < clip.phases.length; i++) if (time >= clip.phases[i].at) idx = i
      if (idx !== clock.current.phase) {
        clock.current.phase = idx
        onPhase(clip.phases[idx], idx)
      }
    }

    // fade equipment between the camera and the figure
    let fading = false
    if (fadeOccluders && !failed) {
      const J = shown.solved.joints
      // fade when equipment hides the trunk, the head, the shoulders, the working arms
      // (elbows + hands) or the legs (knees + ankles): a plate in front of the bar path
      // or a sled over the thighs hides the technique.
      // Hits within 25 cm of an aim are ignored, so the bar/handle in the hand never fades.
      const aims = [
        J.thorax, J.pelvis, J.headPivot, J.lShoulder, J.rShoulder,
        J.lElbow, J.rElbow, J.lGrip, J.rGrip,
        J.lKnee, J.rKnee, J.lAnkle, J.rAnkle,
      ]
      for (const p of occluders) {
        let blocked = false
        p.object.updateWorldMatrix(true, true)
        p.box.setFromObject(p.object)
        for (const aim of aims) {
          if (blocked) break
          tmp.set(aim[0], aim[1], aim[2])
          ray.origin.copy(camera.position)
          ray.direction.copy(tmp).sub(camera.position)
          const len = ray.direction.length()
          ray.direction.normalize()
          const hit = ray.intersectBox(p.box, new THREE.Vector3())
          if (hit && hit.distanceTo(camera.position) < len - 0.25) {
            // precise test against the actual meshes
            caster.set(ray.origin, ray.direction)
            caster.far = len - 0.2
            if (caster.intersectObject(p.object, true).length) blocked = true
          }
        }
        const goal = blocked ? 0.22 : 1
        // animate while playing; snap when paused / scrubbing so stills are correct
        const k = playing && t === undefined ? 1 - Math.exp(-Math.min(dt, 0.05) * 8) : 1
        const next = Math.abs(goal - p.opacity) < 0.01 ? goal : p.opacity + (goal - p.opacity) * k
        if (next !== p.opacity) {
          fading = true
          p.opacity = next
          for (const mat of p.materials) {
            const base = (mat.userData.baseOpacity as number | undefined) ?? (mat.userData.baseOpacity = mat.opacity)
            mat.opacity = base * next
            const tr = next < 0.999 || base < 1
            if (mat.transparent !== tr) {
              // `transparent` is a program define (OPAQUE) in three ≥ r152 → recompile on toggle
              mat.transparent = tr
              mat.needsUpdate = true
            }
          }
        }
      }
    }

    if (e) onEvaluate?.(e)
    if (run && ((playing && t === undefined) || fading)) invalidate()
  }, -1)

  return (
    <>
      <Mannequin
        ref={mannequin}
        bodyColor={bodyColor}
        accent={accent}
        secondaryAccent={secondaryAccent}
        highlight={highlight ?? clip.muscles}
        active={active}
      />
      {props.map((p) => (
        <primitive key={p.key} object={p.view.object3d} dispose={null} />
      ))}
    </>
  )
}
