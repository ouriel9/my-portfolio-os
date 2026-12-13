/**
 * Single cable tower with a rope whose ends BEND at the fists.
 *
 * The stock rope (`CableTower` with `attachment: 'rope'`) draws each strand as
 * one straight line from the carabiner through the fist, and the 6 cm tail and
 * the rubber end knob continue along that same line. That is right when the
 * strand already crosses the palm (a pushdown with the hands wide), but in a
 * face pull or an overhead extension the strand arrives along the forearm, so
 * the knob ends up poking out of the knuckles or into the wrist.
 *
 * A real rope crosses the palm along the fist's axis (index finger → little
 * finger) and the end knob rests against the little-finger side of the fist.
 * The knob cannot move to the other side mid-set, so the side is a property of
 * the grip, not of the frame: picking "the side away from the carabiner" per
 * frame flips the knob through the fist whenever the strand passes
 * perpendicular to the fist (twice per rep in a face pull or an overhead
 * extension).
 *
 * This wrapper keeps the tower, cable, strands, anchors and checks of
 * `CableTower` exactly as they are and only re-aims each tail + knob along
 * `exitL` / `exitR`: the world direction the rope leaves that fist, normally
 * the little-finger side = the negated thumb direction, e.g.
 * `scale(thumbDir(s.frames.lHand, 'l'), -1)`. It must vary continuously over
 * the loop. Without an exit direction a side keeps the straight tail.
 */
import * as THREE from 'three'
import { type V3, addScaled, len, normalize } from '../rig/math'
import { CableTower, type CableState, type CableTowerConfig } from './cable'
import { stretchBetween, worldDirToLocal, worldToLocal } from './kit'
import type { Anchor, Bounds, PropModel, PropView } from './types'

export interface BentRopeState extends CableState {
  /** World direction the LEFT rope end leaves the fist (normally toward the little finger = −thumb). */
  exitL?: V3
  /** World direction the RIGHT rope end leaves the fist. */
  exitR?: V3
}

/** Same geometry as the stock rope view (cable.ts): tail 6 cm, knob centre 7.5 cm past the fist centre. */
const TAIL = 0.06
const KNOB = 0.075
const ROPE_R = 0.0125

export class BentRopeTower implements PropModel<BentRopeState> {
  readonly kind = 'cable-tower'
  readonly initial: BentRopeState = {}
  readonly occluder = true
  readonly tower: CableTower

  constructor(cfg: Omit<CableTowerConfig, 'attachment'> = {}) {
    this.tower = new CableTower({ ...cfg, attachment: 'rope' })
  }
  /** World position of the pulley wheel centre. */
  get pulley(): V3 {
    return this.tower.pulley
  }
  anchors(s: BentRopeState): Record<string, Anchor> {
    return this.tower.anchors(s)
  }
  check(s: BentRopeState): string[] {
    return this.tower.check(s)
  }
  bounds(s: BentRopeState): Bounds {
    return this.tower.bounds(s)
  }

  build(): PropView<BentRopeState> {
    const view = this.tower.build()
    // The rope view is the last group added to the tower root; its meshes are, in order:
    // cable, ring, strandL, strandR, tailL, tailR, knobL, knobR, bend (see attachmentView in cable.ts).
    const root = view.object3d
    const att = root.children[root.children.length - 1]
    const meshes = att?.children.filter((c): c is THREE.Mesh => (c as THREE.Mesh).isMesh) ?? []
    const ok = meshes.length === 9
    const tails = ok ? { l: meshes[4], r: meshes[5] } : null
    const knobs = ok ? { l: meshes[6], r: meshes[7] } : null
    const up = new THREE.Vector3(0, 1, 0)
    const dir = new THREE.Vector3()
    return {
      object3d: root,
      dispose: view.dispose,
      update: (s: BentRopeState) => {
        view.update(s)
        if (!tails || !knobs) return
        for (const side of ['l', 'r'] as const) {
          const G = side === 'l' ? s.left : s.right
          const e = side === 'l' ? s.exitL : s.exitR
          if (!G || !e || len(e) < 1e-6) continue
          const g = worldToLocal(this.tower, G)
          const d = normalize(worldDirToLocal(this.tower, e))
          stretchBetween(tails[side], g, addScaled(g, d, TAIL), ROPE_R)
          knobs[side].position.set(...addScaled(g, d, KNOB))
          knobs[side].quaternion.setFromUnitVectors(up, dir.set(...d))
        }
      },
    }
  }
}
