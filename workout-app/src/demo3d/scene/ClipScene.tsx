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
import { useFrame, useThree } from '@react-three/fiber'
import type { DisplayRegion } from '@/data/anatomy/display'
import { Mannequin } from '../rig/Mannequin'
import type { AnatomyDebug, AnatomyMode, MannequinView, MuscleHighlight } from '../rig/mannequin-view'
import type { AnatomyHit } from '../anatomy/hit'
import { useFigureTap } from './tap'
import type { AnyClip, ClipPhase } from '../clips/types'
import { evaluateClip, wrap01, type EvaluatedFrame } from '../clips/evaluate'
import type { PropModel } from '../props/types'
import { fallbackFrame } from './fallback'
import { type LiveProp, ViewOcclusion, collectOccluders } from './occlusion'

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
  /**
   * Cap on frames per second while the clip plays (an ambient backdrop); unset = every display
   * frame. Fades and settle frames are not capped.
   */
  maxFps?: number
  anatomy?: AnatomyMode
  workRegions?: readonly DisplayRegion[]
  anatomyDebug?: AnatomyDebug
  /** A tap (not a drag) on the figure: what it landed on, or null on empty space. */
  onFigureTap?: (hit: AnatomyHit | null) => void
}

/** A capped frame is requested this long before it is due, so it lands on the vsync that is. */
const VSYNC_SLACK_MS = 8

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
  maxFps,
  anatomy,
  workRegions,
  anatomyDebug,
  onFigureTap,
}: ClipSceneProps) {
  const mannequin = useRef<MannequinView>(null)
  useFigureTap(mannequin, active ? onFigureTap : undefined)
  const invalidate = useThree((s) => s.invalidate)
  const camera = useThree((s) => s.camera)
  const clock = useRef({ t: 0, phase: -1 })
  const fault = useRef<{ failed: boolean; reported: boolean }>({ failed: false, reported: false })
  const errCb = useRef(onClipError)
  errCb.current = onClipError
  // the next capped frame, when one is pending (maxFps)
  const nextFrame = useRef<ReturnType<typeof setTimeout> | null>(null)
  const gapMs = maxFps && maxFps > 0 ? 1000 / maxFps : 0
  // a dropped step is clamped (a long pause must not jump the clip), but never below the cap's gap
  const maxStep = Math.max(0.05, (2 * gapMs) / 1000)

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
  const occluders = useMemo(() => collectOccluders(props), [props])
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
    return () => {
      document.removeEventListener('visibilitychange', onVis)
      if (nextFrame.current) clearTimeout(nextFrame.current)
      nextFrame.current = null
    }
  }, [playing, invalidate, t, active, gapMs])

  // decided per camera view over the whole loop, not per frame (see occlusion.ts)
  const occlusion = useMemo(() => new ViewOcclusion(clip, props, occluders), [clip, props, occluders])

  useFrame((_, dt) => {
    const visible = typeof document === 'undefined' || document.visibilityState !== 'hidden'
    const run = active && visible
    let time: number
    if (t !== undefined) {
      time = wrap01(t)
      clock.current.t = time
    } else {
      if (playing && run) clock.current.t = wrap01(clock.current.t + (Math.min(dt, maxStep) * speed) / clip.durationSec)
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
    let settling = false
    if (fadeOccluders && !failed && e && occluders.length) {
      // while the camera moves this follows the pose on screen; the first still frame
      // (requested below) decides for the whole loop and holds until the camera moves
      const view = occlusion.update(camera.position, e)
      settling = view.settling
      const blocked = view.blocked
      occluders.forEach((p, i) => {
        const goal = blocked[i] ? 0.22 : 1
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
      })
    }

    if (e) onEvaluate?.(e)
    if (!run) return
    if (fading || settling || (playing && t === undefined && !gapMs)) invalidate()
    else if (playing && t === undefined && !nextFrame.current) {
      // capped: one timer per frame instead of every vsync (no frames at all while hidden)
      nextFrame.current = setTimeout(() => {
        nextFrame.current = null
        invalidate()
      }, Math.max(0, gapMs - VSYNC_SLACK_MS))
    }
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
        anatomy={anatomy}
        workRegions={workRegions}
        anatomyDebug={anatomyDebug}
      />
      {props.map((p) => (
        <primitive key={p.key} object={p.view.object3d} dispose={null} />
      ))}
    </>
  )
}
