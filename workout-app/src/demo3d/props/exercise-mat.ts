/**
 * Thick folding gym mat (4 cm, four panels) for floor work on the hands and
 * forearms (push-ups, planks). Thick enough that flat palms rest ON it: the
 * mannequin's virtual grip point sits ~1 cm under a flat palm, and the engine's
 * floor check treats any joint below 2 cm as touching the floor — on this mat
 * hands and forearms can lie flat without tripping it.
 *
 * Local frame: origin on the floor at the mat centre, long axis along Z.
 */
import type * as THREE from 'three'
import type { V3 } from '../rig/math'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'

type Static = Record<string, never>
const STATIC: Static = {}
const Y: V3 = [0, 1, 0]

export interface ExerciseMatConfig extends Placement {
  /** Length along Z (m). Default 1.9. */
  length?: number
  /** Width along X (m). Default 0.66. */
  width?: number
  /** Panel count (fold seams between them). Default 4. */
  panels?: number
}

export class ExerciseMat extends Assembly<Static> {
  readonly kind = 'exercise-mat'
  readonly initial = STATIC
  static readonly THICK = 0.04
  readonly length: number
  readonly width: number
  readonly panels: number
  constructor(cfg: ExerciseMatConfig = {}) {
    super(cfg)
    this.length = cfg.length ?? 1.9
    this.width = cfg.width ?? 0.66
    this.panels = cfg.panels ?? 4
  }
  /** World height of the top surface. */
  get topY(): number {
    return this.w([0, ExerciseMat.THICK, 0])[1]
  }
  protected localAnchors(): Record<string, Anchor> {
    return { top: { p: [0, ExerciseMat.THICK, 0], normal: Y } }
  }
  protected localBounds(): Bounds {
    return { min: [-this.width / 2, 0, -this.length / 2], max: [this.width / 2, ExerciseMat.THICK, this.length / 2] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const T = ExerciseMat.THICK
    const seam = 0.004
    const pl = (this.length - seam * (this.panels - 1)) / this.panels
    for (let i = 0; i < this.panels; i++) {
      const z = -this.length / 2 + pl / 2 + i * (pl + seam)
      b.add('mat', geo.box([0, T / 2, z], [this.width, T, pl], 0.012))
    }
    // darker fold hinges along the seams
    for (let i = 1; i < this.panels; i++) {
      const z = -this.length / 2 + i * (pl + seam) - seam / 2
      b.add('rubber', geo.box([0, T * 0.45, z], [this.width - 0.02, T * 0.8, seam + 0.002], 0.001))
    }
    root.add(b.build(mats, 'exercise-mat'))
    return () => {}
  }
}
