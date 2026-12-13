/**
 * Seated cable row whose weight stack stays lifted through the whole rep.
 *
 * `SeatedCableRow` hard-codes the cable length at which the stack rests on its
 * pins (0.45 m from the pulley to the attachment's connection point). With a
 * V-handle and arms long at the stretch the cable is only ~0.22 m long there,
 * so the stack sat on its pins at the stretch and for the first ~40 % of the
 * pull: the demo showed the load going slack between reps. This subclass lets
 * the clip say "the cable is just taut at this handle state"; the stack then
 * hangs a little above its pins at the stretch and rises over the whole pull
 * (2:1, as in the base class). The moving plates are marked as an occluder so
 * they fade when, lifted to chest height, they hide the lifter in a front view.
 */
import type * as THREE from 'three'
import { clamp, dist, normalize, rejectFrom, sub, addScaled } from '../rig/math'
import { type CableState, SeatedCableRow } from './cable'
import type { Materials } from './kit'

export class SeatedRowStation extends SeatedCableRow {
  /** Pulley → connection-point length (m) at which the stack touches its pins. */
  restCable = 0.45

  /** World pulley → cable-end length for a handle state (V-handle: its apex; other attachments: the handle centre). */
  cableLength(s: CableState): number {
    const pulley = this.pulley
    const c = s.center ?? s.grip
    if (!c) return this.restCable // no handle state (initial build): stack on its pins
    if (this.attachment.kind !== 'v-handle') return dist(pulley, c)
    const up = normalize(s.up ?? [0, 1, 0])
    const toward = normalize(rejectFrom(sub(pulley, c), up))
    return dist(pulley, addScaled(c, toward, 0.2))
  }

  /** Make the cable just taut at `s`, with the stack `lift` metres above its pins there. Returns this. */
  tautAt(s: CableState, lift = 0.025): this {
    this.restCable = this.cableLength(s) - 2 * lift
    return this
  }

  protected buildView(root: THREE.Group, mats: Materials) {
    const base = super.buildView(root, mats)
    const stack = root.getObjectByName('row-stack')
    // the lifted plates rise to chest height: let them fade when they hide the lifter (front views)
    if (stack) stack.userData.occluder = true
    return (s: CableState) => {
      base(s)
      if (stack) stack.position.y = clamp((this.cableLength(s) - this.restCable) * 0.5, 0, 0.6)
    }
  }
}
