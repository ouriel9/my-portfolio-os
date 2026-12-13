/**
 * Equipment that fades when it hides the figure (plain three.js, no WebGL).
 *
 * The fade is decided per camera VIEW, not per frame: once the camera is
 * still, an occluder fades when it blocks the figure at ANY point of the rep
 * (the clip is sampled over its whole loop) and keeps that state until the
 * camera moves again. Testing only the pose on screen made a rack or a cable
 * tower fade out and back in once per repetition, as a moving joint crossed
 * its silhouette. While the camera moves (drag, damping, preset animation) the
 * pose on screen is tested every frame and follows the view.
 */
import * as THREE from 'three'
import type { V3 } from '../rig/math'
import type { SolvedPose } from '../rig/pose'
import type { AnyClip } from '../clips/types'
import { type EvaluatedFrame, evaluateClip } from '../clips/evaluate'
import type { PropModel, PropView } from '../props/types'

export interface LiveProp {
  key: string
  model: PropModel<unknown>
  view: PropView<unknown>
}

/** Something that fades when it blocks the camera's view of the figure. */
export interface Occluder {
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

/** Whole props with `occluder = true`, and parts flagged `userData.occluder` inside the others. */
export function collectOccluders(props: readonly LiveProp[]): Occluder[] {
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
}

/**
 * Points that must stay visible: the trunk, the head, the shoulders, the
 * working arms (elbows + hands) and the legs (knees + ankles) — a plate in
 * front of the bar path or a sled over the thighs hides the technique.
 */
export function occlusionAims(j: SolvedPose['joints']): V3[] {
  return [j.thorax, j.pelvis, j.headPivot, j.lShoulder, j.rShoulder, j.lElbow, j.rElbow, j.lGrip, j.rGrip, j.lKnee, j.rKnee, j.lAnkle, j.rAnkle]
}

const ray = new THREE.Ray()
const caster = new THREE.Raycaster()
const aimV = new THREE.Vector3()
const hitV = new THREE.Vector3()

/**
 * Does the occluder (in its current state) sit between the eye and any aim?
 * Hits within 25 cm of an aim are ignored, so the bar / handle in the hand never fades.
 */
export function blocksView(o: Occluder, eye: THREE.Vector3, aims: readonly V3[]): boolean {
  o.object.updateWorldMatrix(true, true)
  o.box.setFromObject(o.object)
  for (const aim of aims) {
    aimV.set(aim[0], aim[1], aim[2])
    ray.origin.copy(eye)
    ray.direction.copy(aimV).sub(eye)
    const len = ray.direction.length()
    ray.direction.normalize()
    const hit = ray.intersectBox(o.box, hitV)
    if (hit && hit.distanceTo(eye) < len - 0.25) {
      // precise test against the actual meshes
      caster.set(ray.origin, ray.direction)
      caster.far = len - 0.2
      if (caster.intersectObject(o.object, true).length) return true
    }
  }
  return false
}

/** Samples per loop for the per-view decision (dense enough that no joint path slips between two). */
export const OCCLUSION_SAMPLES = 16

/**
 * Which occluders hide the figure at any of `samples` evenly spaced times of
 * the loop, seen from `eye`. Moves the props to each sampled state: the caller
 * puts them back to the frame on screen. Throws if the clip throws.
 */
export function loopOcclusion(
  clip: AnyClip,
  props: readonly LiveProp[],
  occluders: readonly Occluder[],
  eye: THREE.Vector3,
  samples = OCCLUSION_SAMPLES,
): boolean[] {
  const blocked = occluders.map(() => false)
  for (let i = 0; i < samples; i++) sampleInto(blocked, clip, props, occluders, eye, i / samples)
  return blocked
}

/** ORs the occlusion of the pose at time t into `blocked` (props are left in that state). */
function sampleInto(blocked: boolean[], clip: AnyClip, props: readonly LiveProp[], occluders: readonly Occluder[], eye: THREE.Vector3, t: number) {
  if (!blocked.includes(false)) return
  const e = evaluateClip(clip, t)
  for (const p of props) p.view.update(e.propStates[p.key])
  const aims = occlusionAims(e.solved.joints)
  occluders.forEach((o, k) => {
    if (!blocked[k]) blocked[k] = blocksView(o, eye, aims)
  })
}

export interface ViewOcclusionOptions {
  /** Loop samples per view. Default OCCLUSION_SAMPLES. */
  samples?: number
  /**
   * Time per update spent on loop samples (at least one sample per update), ms.
   * A tall rack is ~40k triangles: all samples at once would stall a phone for
   * a second, so the decision is spread over the next frames. Default 4.
   */
  budgetMs?: number
}

const now = () => (typeof performance !== 'undefined' ? performance.now() : Date.now())

/**
 * The per-view decision for one clip's occluders. Call `update` once per
 * rendered frame, after the props have been put in the state of the frame on
 * screen.
 *
 * When the camera stops, the decision starts from the pose on screen and adds
 * the loop samples over the next frames (within `budgetMs` per frame): an
 * occluder can only go from clear to faded while that runs, never back, so
 * nothing blinks; once every sample is in, the decision holds until the
 * camera moves again.
 */
export class ViewOcclusion {
  /** Camera position at the previous update (NaN at first → treated as still: decide right away). */
  private last = new THREE.Vector3(NaN, NaN, NaN)
  private eye = new THREE.Vector3()
  private held: boolean[] | null = null
  private next = 0
  private readonly samples: number
  private readonly budgetMs: number

  constructor(
    readonly clip: AnyClip,
    readonly props: readonly LiveProp[],
    readonly occluders: readonly Occluder[],
    opts: ViewOcclusionOptions = {},
  ) {
    this.samples = opts.samples ?? OCCLUSION_SAMPLES
    this.budgetMs = opts.budgetMs ?? 4
  }

  /**
   * Which occluders to fade, seen from `eye`, with `frame` on screen.
   * `settling`: not final yet (the camera moved since the last update, or loop
   * samples are still pending) — render another frame.
   */
  update(eye: THREE.Vector3, frame: EvaluatedFrame): { blocked: boolean[]; settling: boolean } {
    const moving = this.last.distanceToSquared(eye) > 1e-10
    this.last.copy(eye)
    const onScreen = () => {
      const aims = occlusionAims(frame.solved.joints)
      return this.occluders.map((o) => blocksView(o, eye, aims))
    }
    if (moving) {
      // drag / damping / preset animation: follow the pose on screen
      this.held = null
      return { blocked: onScreen(), settling: true }
    }
    if (!this.held || this.eye.distanceToSquared(eye) > 1e-6) {
      this.eye.copy(eye)
      this.held = onScreen()
      this.next = 0
    }
    if (this.next < this.samples) {
      const start = now()
      try {
        do {
          sampleInto(this.held, this.clip, this.props, this.occluders, this.eye, this.next / this.samples)
          this.next++
        } while (this.next < this.samples && now() - start < this.budgetMs)
      } catch {
        // a clip that throws somewhere in its loop fails when it gets there; keep what is known
        this.next = this.samples
      }
      for (const p of this.props) p.view.update(frame.propStates[p.key]) // back to the frame on screen
    }
    return { blocked: this.held, settling: this.next < this.samples }
  }
}
