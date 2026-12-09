/**
 * Imperative three.js view of the mannequin: one skeleton, ONE skinned mesh
 * (single draw call), shader-injected muscle tinting and a soft rim term.
 * Updated per frame with `setPose()`; never triggers React re-renders.
 *
 * Anatomy (V3-SPEC §8.1): `setAnatomy('clay' | 'muscles' | 'work')` switches the look without a new
 * mesh. Clay is the v2 look; Muscles and Work map use a second program (the `ANATOMY` define), built
 * the first time a viewer leaves clay and cached by three after that. The work map lives in one small
 * data texture (`../anatomy/workTexture.ts`); switching exercise rewrites that texture only.
 */
import * as THREE from 'three'
import type { MuscleId } from '@/core/types'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import type { DisplayRegion } from '@/data/anatomy/display'
import { BONES, MUSCLES, REST_POSE, anatomySheetSizes, boneFrames, isMannequinBaked, restBoneInverses } from './body'
import { anatomyReveal, mannequinGeometry, onAnatomyBake } from './anatomyBake'
import { frameToMatrixArray } from './math'
import type { SolvedPose } from './pose'
import { type AnatomyHit, anatomyHitAt } from '../anatomy/hit'
import { sideMuscles } from '../anatomy/ids'
import { MuscleMechanics } from '../anatomy/mechanics'
import { MUSCLE_TONE, TENDON_TONE, workRamp } from '../anatomy/palette'
import { ANATOMY_DEBUG, ANATOMY_MODE_CODE, type AnatomyDebug, patchMannequinShader } from '../anatomy/shader'
import { TEX_H, TEX_W, createAnatomyData, packParams, packWorkMap, writeGroupHighlight } from '../anatomy/workTexture'

export interface MuscleHighlight {
  primary: MuscleId[]
  secondary: MuscleId[]
}

export type AnatomyMode = keyof typeof ANATOMY_MODE_CODE
export type { AnatomyDebug }

export interface MannequinOptions {
  bodyColor?: THREE.ColorRepresentation
  accent?: THREE.ColorRepresentation
  /** Secondary-muscle colour. Default: 38 % of the way from the body colour to the accent. */
  secondaryAccent?: THREE.ColorRepresentation
}

export const DEFAULT_BODY_COLOR = '#d8cec3'
export const DEFAULT_ACCENT = '#FF6A2B'

const N = MUSCLES.length
/** vec4 uniforms for the per-band mechanics: two per muscle id (L / L_rest, dL/dt of bands 0 … 2). */
const N_STATE = Math.max(1, MUSCLE_DEFS.length * 4)
const ANY_BULGE = MUSCLE_DEFS.some((d) => d.bulge > 0)

export class MannequinView {
  readonly object3d = new THREE.Group()
  private bones: THREE.Bone[]
  private skeleton: THREE.Skeleton
  /** The figure's one skinned mesh (taps raycast it). */
  readonly mesh: THREE.SkinnedMesh
  private material: THREE.MeshStandardMaterial
  private prim = new Float32Array(N)
  private sec = new Float32Array(N)
  private primTarget = new Float32Array(N)
  private secTarget = new Float32Array(N)
  private data = createAnatomyData()
  private texture = new THREE.DataTexture(this.data, TEX_W, TEX_H, THREE.RGBAFormat, THREE.UnsignedByteType)
  private mode: AnatomyMode = 'clay'
  private regions: readonly DisplayRegion[] = []
  private pose: SolvedPose | null = null
  private poseDirty = false
  readonly mechanics: MuscleMechanics
  private uniforms = {
    uAnatTex: { value: this.texture as THREE.Texture },
    uAccent: { value: new THREE.Color(DEFAULT_ACCENT) },
    uSecondary: { value: new THREE.Color(DEFAULT_ACCENT) },
    uBody: { value: new THREE.Color(DEFAULT_BODY_COLOR) },
    uRestShade: { value: new THREE.Color(0.965, 0.952, 0.938) },
    uEffort: { value: 0 },
    uRimColor: { value: new THREE.Color('#fff4ea') },
    uRim: { value: 0.12 },
    // anatomy program only
    uAnatMode: { value: 0 },
    uAnatDebug: { value: 0 },
    /** 0 → 1 as the bake lands (`./anatomyBake.ts`): plain clay until then, no half-drawn muscles. */
    uAnatFade: { value: 0 },
    uAnatBulge: { value: ANY_BULGE ? 1 : 0 },
    uHatchPx: { value: 7 },
    uMuscleState: { value: [] as THREE.Vector4[] },
    uMuscleTone: { value: new THREE.Color(MUSCLE_TONE) },
    uTendonTone: { value: new THREE.Color(TENDON_TONE) },
    uWorkBase: { value: new THREE.Color() },
    uLevel1: { value: new THREE.Color() },
    uLevel2: { value: new THREE.Color() },
    uLevel3: { value: new THREE.Color() },
  }
  private tmp = new Array<number>(16)

  /** The sheet sizes are in the parameter rows (false until the bake lands). */
  private packed = false
  private offBake: () => void

  constructor(opts: MannequinOptions = {}) {
    // clay at once; the bake lands later from a worker (V3-SPEC §8.6)
    const geo = mannequinGeometry()
    this.object3d.name = 'mannequin'
    this.bones = BONES.map((name) => {
      const b = new THREE.Bone()
      b.name = name
      b.matrixAutoUpdate = false
      this.object3d.add(b)
      return b
    })
    this.skeleton = new THREE.Skeleton(this.bones, restBoneInverses())

    this.texture.magFilter = THREE.LinearFilter
    this.texture.minFilter = THREE.LinearFilter
    this.texture.generateMipmaps = false
    this.texture.wrapS = THREE.ClampToEdgeWrapping
    this.texture.wrapT = THREE.ClampToEdgeWrapping
    this.texture.colorSpace = THREE.NoColorSpace
    this.packed = isMannequinBaked()
    packParams(this.data, MUSCLE_DEFS, anatomySheetSizes())
    this.texture.needsUpdate = true
    this.uniforms.uAnatFade.value = anatomyReveal()
    this.offBake = onAnatomyBake(() => this.onBake())

    const muscles = sideMuscles(REST_POSE.frames)
    this.mechanics = new MuscleMechanics(muscles, REST_POSE.frames)
    this.uniforms.uMuscleState.value = Array.from({ length: N_STATE }, () => new THREE.Vector4(1, 1, 1, 1))
    this.syncMechanics()

    const mat = new THREE.MeshStandardMaterial({ color: '#ffffff', roughness: 0.72, metalness: 0, vertexColors: true })
    mat.onBeforeCompile = (shader) => {
      Object.assign(shader.uniforms, this.uniforms)
      patchMannequinShader(shader, N_STATE)
    }
    mat.customProgramCacheKey = () => `forma-mannequin-${N}-${N_STATE}-${mat.defines?.ANATOMY ? 'anat' : 'clay'}`
    this.material = mat

    this.mesh = new THREE.SkinnedMesh(geo, mat)
    this.mesh.frustumCulled = false
    this.mesh.castShadow = true
    this.mesh.receiveShadow = true
    // a fixed, generous bound: taps raycast the posed figure (the bind-pose sphere would go stale)
    this.mesh.boundingSphere = new THREE.Sphere(new THREE.Vector3(0, 1, 0), 3)
    this.object3d.add(this.mesh)
    this.mesh.bind(this.skeleton, new THREE.Matrix4())
    this.setColors(opts.bodyColor ?? DEFAULT_BODY_COLOR, opts.accent ?? DEFAULT_ACCENT, opts.secondaryAccent)
    this.writeGroupRow()
  }

  /** Pose all bones from a solved pose. */
  setPose(p: SolvedPose) {
    const frames = boneFrames(p)
    for (let i = 0; i < this.bones.length; i++) {
      const b = this.bones[i]
      const f = frames[i]
      if (f) {
        b.matrix.fromArray(frameToMatrixArray(f, this.tmp) as number[])
      } else {
        // collapsed (inactive hand shape)
        const w = p.frames[b.name.startsWith('l') ? 'lHand' : 'rHand'].o
        b.matrix.makeScale(1e-4, 1e-4, 1e-4).setPosition(w[0], w[1], w[2])
      }
      b.matrixWorldNeedsUpdate = true
    }
    this.pose = p
    this.poseDirty = true
  }

  /**
   * Body, primary-accent and (optional) secondary-accent colours. Without a
   * secondary colour, secondary muscles use a softer mix of body and accent.
   */
  setColors(body: THREE.ColorRepresentation, accent: THREE.ColorRepresentation, secondary?: THREE.ColorRepresentation) {
    this.uniforms.uBody.value.set(body)
    this.uniforms.uAccent.value.set(accent)
    if (secondary !== undefined) this.uniforms.uSecondary.value.set(secondary)
    else this.uniforms.uSecondary.value.copy(this.uniforms.uBody.value).lerp(this.uniforms.uAccent.value, 0.38)
    const ramp = workRamp(`#${this.uniforms.uAccent.value.getHexString()}`)
    this.uniforms.uWorkBase.value.set(ramp.base)
    this.uniforms.uLevel1.value.set(ramp.low)
    this.uniforms.uLevel2.value.set(ramp.moderate)
    this.uniforms.uLevel3.value.set(ramp.high)
  }

  setEffort(e: number) {
    this.uniforms.uEffort.value = Math.max(0, Math.min(1, e))
  }

  setHighlight(h: MuscleHighlight | undefined, immediate = false) {
    this.primTarget.fill(0)
    this.secTarget.fill(0)
    for (const m of h?.secondary ?? []) {
      const i = MUSCLES.indexOf(m)
      if (i >= 0) this.secTarget[i] = 1
    }
    for (const m of h?.primary ?? []) {
      const i = MUSCLES.indexOf(m)
      if (i >= 0) {
        this.primTarget[i] = 1
        this.secTarget[i] = 0
      }
    }
    if (immediate) {
      this.prim.set(this.primTarget)
      this.sec.set(this.secTarget)
      this.writeGroupRow()
    }
  }

  /** Clay (the v2 look), Muscles (anatomy) or Work map (anatomy + cited levels). */
  setAnatomy(mode: AnatomyMode) {
    if (mode === this.mode) return
    const wasAnatomy = this.mode !== 'clay'
    this.mode = mode
    const isAnatomy = mode !== 'clay'
    if (isAnatomy !== wasAnatomy) {
      if (isAnatomy) this.material.defines = { ...(this.material.defines ?? {}), ANATOMY: '' }
      else if (this.material.defines) delete this.material.defines.ANATOMY
      this.material.needsUpdate = true
    }
    this.uniforms.uAnatMode.value = ANATOMY_MODE_CODE[mode]
    this.writeGroupRow()
    if (isAnatomy && this.pose) {
      this.mechanics.update(this.pose, 0)
      this.syncMechanics()
    }
  }

  get anatomy(): AnatomyMode {
    return this.mode
  }

  /** The work map to draw (display regions after the §8.2 rules, or the v2 fallback). */
  setWorkMap(regions: readonly DisplayRegion[]) {
    this.regions = regions
    this.writeGroupRow()
  }

  /** Dev overlay: u/v, regions, fibre lines or slots instead of the styled look. */
  setDebug(debug: AnatomyDebug) {
    this.uniforms.uAnatDebug.value = ANATOMY_DEBUG[debug]
  }

  /** Writes the work-map tiles and the group row for the current mode. */
  private writeGroupRow() {
    if (this.mode === 'work' || this.uniforms.uAnatDebug.value === ANATOMY_DEBUG.regions) {
      packWorkMap(this.data, this.regions, MUSCLE_DEFS)
    } else {
      writeGroupHighlight(this.data, this.mode === 'clay' ? this.prim : this.prim.map(() => 0), this.mode === 'clay' ? this.sec : this.sec.map(() => 0))
    }
    this.texture.needsUpdate = true
  }

  private syncMechanics() {
    const st = this.mechanics.state
    const u = this.uniforms.uMuscleState.value
    for (let i = 0; i < u.length; i++) u[i].set(st[i * 4] ?? 1, st[i * 4 + 1] ?? 0, st[i * 4 + 2] ?? 1, st[i * 4 + 3] ?? 0)
  }

  /** The bake landed or its reveal moved on: the sheet sizes once, the fade every step. */
  private onBake() {
    if (!this.packed && isMannequinBaked()) {
      this.packed = true
      packParams(this.data, MUSCLE_DEFS, anatomySheetSizes())
      this.texture.needsUpdate = true
    }
    this.uniforms.uAnatFade.value = anatomyReveal()
  }

  /** Advance highlight fades and the computed muscle lengths. Returns true while still animating. */
  tick(dt: number): boolean {
    this.onBake()
    if (this.mode !== 'clay' && this.poseDirty && this.pose) {
      this.mechanics.update(this.pose, dt)
      this.syncMechanics()
    }
    this.poseDirty = false
    const k = 1 - Math.exp(-Math.min(dt, 0.1) * 7)
    let moving = false
    for (let i = 0; i < N; i++) {
      const dp = this.primTarget[i] - this.prim[i]
      const ds = this.secTarget[i] - this.sec[i]
      if (Math.abs(dp) > 0.002 || Math.abs(ds) > 0.002) moving = true
      this.prim[i] = Math.abs(dp) > 0.002 ? this.prim[i] + dp * k : this.primTarget[i]
      this.sec[i] = Math.abs(ds) > 0.002 ? this.sec[i] + ds * k : this.secTarget[i]
    }
    if (moving || this.fadeTail) {
      this.fadeTail = moving
      if (this.mode === 'clay') this.writeGroupRow()
    }
    return moving
  }
  private fadeTail = false

  /** What the ray hits on the figure (taps). Null when it misses the body. */
  pick(raycaster: THREE.Raycaster): AnatomyHit | null {
    const hit = raycaster.intersectObject(this.mesh, false)[0]
    if (!hit?.face || !hit.barycoord) return null
    const a = this.mesh.geometry.attributes as Record<string, THREE.BufferAttribute>
    const b = hit.barycoord
    return anatomyHitAt(
      { aAnatId: a.aAnatId, aAnatW: a.aAnatW, aAnatUV0: a.aAnatUV0, aAnatUV1: a.aAnatUV1, aMusIdx: a.aMusIdx, aMusW: a.aMusW },
      [hit.face.a, hit.face.b, hit.face.c],
      [b.x, b.y, b.z],
      MUSCLES,
    )
  }

  dispose() {
    this.offBake()
    this.material.dispose()
    this.texture.dispose()
    this.skeleton.dispose()
    // geometry is cached and shared between instances — not disposed here
  }
}
