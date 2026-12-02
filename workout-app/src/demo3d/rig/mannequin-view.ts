/**
 * Imperative three.js view of the mannequin: one skeleton, ONE skinned mesh
 * (single draw call), shader-injected muscle tinting and a soft rim term.
 * Updated per frame with `setPose()`; never triggers React re-renders.
 */
import * as THREE from 'three'
import type { MuscleId } from '@/core/types'
import { BONES, MUSCLES, boneFrames, buildMannequinGeometry, restBoneInverses } from './body'
import { frameToMatrixArray } from './math'
import type { SolvedPose } from './pose'

export interface MuscleHighlight {
  primary: MuscleId[]
  secondary: MuscleId[]
}

export interface MannequinOptions {
  bodyColor?: THREE.ColorRepresentation
  accent?: THREE.ColorRepresentation
  /** Secondary-muscle colour. Default: 38 % of the way from the body colour to the accent. */
  secondaryAccent?: THREE.ColorRepresentation
}

export const DEFAULT_BODY_COLOR = '#d8cec3'
export const DEFAULT_ACCENT = '#FF6A2B'

const N = MUSCLES.length

export class MannequinView {
  readonly object3d = new THREE.Group()
  private bones: THREE.Bone[]
  private skeleton: THREE.Skeleton
  private mesh: THREE.SkinnedMesh
  private material: THREE.MeshStandardMaterial
  private prim = new Float32Array(N)
  private sec = new Float32Array(N)
  private primTarget = new Float32Array(N)
  private secTarget = new Float32Array(N)
  private uniforms = {
    uPrim: { value: this.prim },
    uSec: { value: this.sec },
    uAccent: { value: new THREE.Color(DEFAULT_ACCENT) },
    uSecondary: { value: new THREE.Color(DEFAULT_ACCENT) },
    uBody: { value: new THREE.Color(DEFAULT_BODY_COLOR) },
    uRestShade: { value: new THREE.Color(0.965, 0.952, 0.938) },
    uEffort: { value: 0 },
    uRimColor: { value: new THREE.Color('#fff4ea') },
    uRim: { value: 0.12 },
  }
  private tmp = new Array<number>(16)

  constructor(opts: MannequinOptions = {}) {
    const geo = buildMannequinGeometry()
    this.object3d.name = 'mannequin'
    this.bones = BONES.map((name) => {
      const b = new THREE.Bone()
      b.name = name
      b.matrixAutoUpdate = false
      this.object3d.add(b)
      return b
    })
    this.skeleton = new THREE.Skeleton(this.bones, restBoneInverses())

    const mat = new THREE.MeshStandardMaterial({ color: '#ffffff', roughness: 0.72, metalness: 0, vertexColors: true })
    mat.onBeforeCompile = (shader) => {
      Object.assign(shader.uniforms, this.uniforms)
      shader.vertexShader = shader.vertexShader
        .replace(
          'void main() {',
          `attribute vec4 aMusIdx;
attribute vec4 aMusW;
uniform float uPrim[${N}];
uniform float uSec[${N}];
varying float vPrim;
varying float vSec;
varying float vMus;
void main() {
  ivec4 mi = ivec4(aMusIdx + 0.5);
  vPrim = aMusW.x * uPrim[mi.x] + aMusW.y * uPrim[mi.y] + aMusW.z * uPrim[mi.z] + aMusW.w * uPrim[mi.w];
  vSec = aMusW.x * uSec[mi.x] + aMusW.y * uSec[mi.y] + aMusW.z * uSec[mi.z] + aMusW.w * uSec[mi.w];
  vMus = clamp(aMusW.x + aMusW.y + aMusW.z + aMusW.w, 0.0, 1.0);`,
        )
      shader.fragmentShader = shader.fragmentShader
        .replace(
          'void main() {',
          `uniform vec3 uAccent;
uniform vec3 uSecondary;
uniform vec3 uBody;
uniform vec3 uRestShade;
uniform float uEffort;
uniform vec3 uRimColor;
uniform float uRim;
varying float vPrim;
varying float vSec;
varying float vMus;
void main() {`,
        )
        .replace(
          '#include <color_fragment>',
          `#include <color_fragment>
  float pr = clamp(vPrim, 0.0, 1.0);
  float se = clamp(vSec, 0.0, 1.0);
  // white vertex colour = skin (takes the body colour); anything else is an absolute colour (shoes)
  vec3 base = diffuseColor.r > 0.99 ? uBody : diffuseColor.rgb;
  vec3 col = mix(base, base * uRestShade, vMus);
  col = mix(col, uSecondary, se * 0.9);
  col = mix(col, uAccent, pr * 0.92);
  diffuseColor.rgb = col;
  float glow = pr * (0.03 + 0.2 * uEffort) + se * (0.006 + 0.04 * uEffort);`,
        )
        .replace(
          '#include <emissivemap_fragment>',
          `#include <emissivemap_fragment>
  {
    float ndv = clamp(dot(normalize(normal), normalize(vViewPosition)), 0.0, 1.0);
    totalEmissiveRadiance += uRimColor * pow(1.0 - ndv, 3.0) * uRim;
    totalEmissiveRadiance += uAccent * glow;
  }`,
        )
    }
    mat.customProgramCacheKey = () => `forma-mannequin-${N}`
    this.material = mat

    this.mesh = new THREE.SkinnedMesh(geo, mat)
    this.mesh.frustumCulled = false
    this.mesh.castShadow = true
    this.mesh.receiveShadow = true
    this.object3d.add(this.mesh)
    this.mesh.bind(this.skeleton, new THREE.Matrix4())
    this.setColors(opts.bodyColor ?? DEFAULT_BODY_COLOR, opts.accent ?? DEFAULT_ACCENT, opts.secondaryAccent)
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
    }
  }

  /** Advance highlight fades. Returns true while still animating. */
  tick(dt: number): boolean {
    const k = 1 - Math.exp(-Math.min(dt, 0.1) * 7)
    let moving = false
    for (let i = 0; i < N; i++) {
      const dp = this.primTarget[i] - this.prim[i]
      const ds = this.secTarget[i] - this.sec[i]
      if (Math.abs(dp) > 0.002 || Math.abs(ds) > 0.002) moving = true
      this.prim[i] = Math.abs(dp) > 0.002 ? this.prim[i] + dp * k : this.primTarget[i]
      this.sec[i] = Math.abs(ds) > 0.002 ? this.sec[i] + ds * k : this.secTarget[i]
    }
    return moving
  }

  dispose() {
    this.material.dispose()
    this.skeleton.dispose()
    // geometry is cached and shared between instances — not disposed here
  }
}
