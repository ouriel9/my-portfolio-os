/**
 * Stretch still definitions → clips the still renderer and the validator understand.
 *
 * A def's frames are solved once (lazily) for the left side; the right side is the mirrored pose
 * with mirrored props, contacts, arrows and camera. A still clip holds its frames piecewise over
 * the loop (frame k on [k/n, (k+1)/n)), so the renderer frames every frame of a strip at the same
 * scale; `frameClip` is one frame alone, for the validator (a strip's frames are separate poses,
 * so the hinge-continuity check must not run across them).
 */
import { mirrorPose, mirrorV } from '../../rig/ground-poses'
import type { PropSet } from '../../props/types'
import type { AnyClip, ClipCamera, Contact, PhaseKey } from '../types'
import type { MotionArrow, StillFrame, StillSide, StretchStillDef } from './types'

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyStillDef = StretchStillDef<any>

const frameCache = new WeakMap<AnyStillDef, readonly StillFrame[]>()

/** The def's frames for the left side (solved once). */
export function leftFrames(def: AnyStillDef): readonly StillFrame[] {
  let f = frameCache.get(def)
  if (!f) {
    f = def.frames()
    frameCache.set(def, f)
  }
  return f
}

const swapSide = (name: string) => (/^[lr][A-Z]/.test(name) ? `${name[0] === 'l' ? 'r' : 'l'}${name.slice(1)}` : name)

const mirrorArrow = (a: MotionArrow): MotionArrow => ({ ...a, path: a.path.map(mirrorV) })

/** The frames for a side ('x' = the item has none: the left-side authoring as it is). */
export function sideFrames(def: AnyStillDef, side: StillSide): readonly StillFrame[] {
  const f = leftFrames(def)
  if (side !== 'r') return f
  return f.map((fr) => ({ ...fr, pose: mirrorPose(fr.pose), arrows: fr.arrows?.map(mirrorArrow) }))
}

function sideProps(def: AnyStillDef, side: StillSide): PropSet {
  if (side !== 'r' || !def.mirrorProps) return def.props
  return def.mirrorProps()
}

const propsCache = new WeakMap<AnyStillDef, PropSet>()
function rightProps(def: AnyStillDef): PropSet {
  let p = propsCache.get(def)
  if (!p) {
    p = sideProps(def, 'r')
    propsCache.set(def, p)
  }
  return p
}

function sideCamera(c: ClipCamera, side: StillSide): ClipCamera {
  if (side !== 'r') return c
  const m = (a: number) => (360 - a) % 360
  return { ...c, azimuthDeg: m(c.azimuthDeg), facingDeg: c.facingDeg === undefined ? undefined : m(c.facingDeg), sideView: c.sideView === 'left' ? 'right' : c.sideView === 'right' ? 'left' : c.sideView, target: c.target && [-c.target[0], c.target[1], c.target[2]] }
}

function sideContacts(cs: readonly Contact[] | undefined, side: StillSide): Contact[] {
  if (!cs) return []
  return side === 'r' ? cs.map((c) => ({ ...c, landmark: swapSide(c.landmark) as Contact['landmark'] })) : [...cs]
}

/** The sides an item is rendered for. */
export const sidesOf = (def: AnyStillDef): StillSide[] => (def.sided ? ['l', 'r'] : ['x'])

/** Clip id of an item's still for a side. */
export const stillClipId = (def: AnyStillDef, side: StillSide) => `stretch-${def.slug}-${side}`

const muscles = (def: AnyStillDef) => ({ primary: [...new Set(def.stretched.map((s) => s.muscle))], secondary: [] })

function makeClip(def: AnyStillDef, side: StillSide, id: string, frames: readonly StillFrame[]): AnyClip {
  const n = frames.length
  const props = side === 'r' ? rightProps(def) : def.props
  return {
    id,
    title: `${def.title} (${side})`,
    durationSec: n,
    camera: sideCamera(def.camera, side),
    phases: frames.map((_, k) => ({ at: k / n, key: 'hold' as PhaseKey, kind: 'pause' as const })),
    props,
    contacts: sideContacts(def.contacts, side),
    muscles: muscles(def),
    frame(t: number) {
      const k = Math.min(n - 1, Math.max(0, Math.floor(t * n + 1e-9)))
      const fr = frames[k]
      return { pose: fr.pose, props: fr.props, effort: 0 }
    },
  }
}

const clipCache = new Map<string, AnyClip>()

/** The still clip of an item for a side: all of its frames, frame k held on [k/n, (k+1)/n). */
export function stillClip(def: AnyStillDef, side: StillSide): AnyClip {
  const id = stillClipId(def, side)
  let c = clipCache.get(id)
  if (!c) {
    c = makeClip(def, side, id, sideFrames(def, side))
    clipCache.set(id, c)
  }
  return c
}

/** The phase (clip time) at which a still clip shows frame k of n: the middle of its interval. */
export const framePhase = (k: number, n: number) => (k + 0.5) / n

/** One frame of an item as a clip of its own (the validator's view: no continuity across frames). */
export function frameClip(def: AnyStillDef, side: StillSide, k: number): AnyClip {
  const frames = sideFrames(def, side)
  return makeClip(def, side, `${stillClipId(def, side)}#${k}`, [frames[k]])
}
