/**
 * Cable crossover whose towers fade (like the single CableTower) when one of
 * them sits between the camera and the figure. The stock `CableCrossover` is
 * not an occluder, so from a side view the near tower hides the whole figure.
 *
 * Geometry, anchors and state are exactly those of `CableCrossover`; only the
 * view is post-processed: each tower's static frame, weight stack, carriage
 * and pulley are regrouped into one occluder per side with their own material
 * instances, so the near tower fades on its own while the cables, handles and
 * the far tower stay opaque (a cable crossing in front of the figure never
 * triggers a fade). Each tower group also carries an invisible "shadow" slab
 * (raycast only, never drawn) a little wider than the tower, so the tower also
 * fades when it hides the working arms from a side view, not only the trunk.
 */
import * as THREE from 'three'
import { CableCrossover, type CrossoverState } from './cable'
import type { PropView } from './types'

export class OccludingCableCrossover extends CableCrossover {
  build(): PropView<CrossoverState> {
    const view = super.build()
    for (const side of [...view.object3d.children]) {
      // per-side tower groups are the unnamed groups; the last child of each is the attachment (handle + cable)
      if (!(side instanceof THREE.Group) || side.name === 'crossover-beam' || side.children.length < 2) continue
      const parts = side.children.slice(0, -1)
      const towerGroup = new THREE.Group()
      towerGroup.name = 'crossover-tower'
      for (const part of parts) towerGroup.add(part) // identity parent: local transforms are preserved
      side.add(towerGroup)
      towerGroup.userData.occluder = true
      // tower-local frame: x = across the tower, z = toward the user (pulley side)
      const slab = new THREE.Mesh(new THREE.BoxGeometry(1.5, 1.5, 0.04), new THREE.MeshBasicMaterial())
      slab.position.set(0, 1.35, -0.05)
      slab.visible = false
      towerGroup.add(slab)
      const clones = new Map<THREE.Material, THREE.Material>()
      towerGroup.traverse((o) => {
        const m = o as THREE.Mesh
        if (!m.isMesh || Array.isArray(m.material)) return
        let c = clones.get(m.material)
        if (!c) {
          c = m.material.clone()
          clones.set(m.material, c)
        }
        m.material = c
      })
    }
    return view
  }
}
