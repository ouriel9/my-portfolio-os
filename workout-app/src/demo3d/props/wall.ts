/**
 * A plain wall (a section of plastered wall with a skirting board), for the stretches that lean on
 * one: hands on it for the calf stretches and the leg swings, the forearm for the low pec stretch,
 * the shin up it for the couch stretch (V3-SPEC §9.7: the owner has no equipment, a wall is enough).
 *
 * Local frame (props/kit): origin on the floor at the middle of the wall FACE, +Z = the face's
 * normal (pointing into the room, toward the person using it), +X along the wall, +Y up. The wall's
 * body lies behind the face (z < 0). `position` + `yaw` place it; `yaw: 180` turns the face to −Z.
 */
import * as THREE from 'three'
import type { V3 } from '../rig/math'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'

type Static = Record<string, never>
const STATIC: Static = {}

export interface WallConfig extends Placement {
  /** Width along the wall (m). Default 1.5. */
  width?: number
  /** Height (m). Default 2.1. */
  height?: number
  /** Thickness behind the face (m). Default 0.12. */
  thickness?: number
}

export class Wall extends Assembly<Static> {
  readonly kind = 'wall'
  readonly initial = STATIC
  /** The figure stands beside or in front of it: never faded as an occluder in the viewer. */
  readonly occluder = false
  static readonly SKIRTING = 0.08
  readonly width: number
  readonly height: number
  readonly thickness: number
  constructor(cfg: WallConfig = {}) {
    super(cfg)
    this.width = cfg.width ?? 1.5
    this.height = cfg.height ?? 2.1
    this.thickness = cfg.thickness ?? 0.12
  }

  /** The face as a plane: a point on it and the unit normal into the room (world). */
  get plane(): { p: V3; n: V3 } {
    return { p: this.w([0, 0, 0]), n: this.wd([0, 0, 1]) }
  }

  /** World point on the face, `along` metres along the wall (+X local) and `up` metres above the floor. */
  point(along: number, up: number): V3 {
    return this.w([along, up, 0])
  }

  protected localAnchors(): Record<string, Anchor> {
    const n: V3 = [0, 0, 1]
    return {
      face: { p: [0, 1, 0], normal: n },
      // the face at hand, shoulder and knee height (contacts use `surface` mode: only the distance along n counts)
      faceLow: { p: [0, 0.45, 0], normal: n },
    }
  }

  protected localBounds(): Bounds {
    return { min: [-this.width / 2, 0, -this.thickness], max: [this.width / 2, this.height, 0] }
  }

  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const W = this.width
    const H = this.height
    const T = this.thickness
    b.add('foam', geo.box([0, H / 2, -T / 2], [W, H, T], 0.004))
    b.add('rubber', geo.box([0, Wall.SKIRTING / 2, 0.006], [W, Wall.SKIRTING, 0.012], 0.002))
    const group = b.build(mats, 'wall')
    // a pale plaster: reads as a wall on dark and light surfaces alike, darker than the clay figure
    const plaster = new THREE.MeshStandardMaterial({ color: '#a9a39b', roughness: 0.96, metalness: 0 })
    const skirting = new THREE.MeshStandardMaterial({ color: '#7d7872', roughness: 0.8, metalness: 0 })
    group.traverse((o) => {
      const m = o as THREE.Mesh
      if (!m.isMesh) return
      m.material = m.name.endsWith(':foam') ? plaster : skirting
    })
    root.add(group)
    return () => {}
  }
}
