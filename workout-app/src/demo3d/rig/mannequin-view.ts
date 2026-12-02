/**
 * Imperative three.js view of the mannequin: one skeleton, two skinned meshes
 * (base body + muscle overlays), shader-injected muscle tinting and rim light.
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
}

export const DEFAULT_BODY_COLOR = '#d6cdc2'
export const DEFAULT_ACCENT = '#FF6A2B'

const N = MUSCLES.length

const RIM_CHUNK = /* glsl */ `
#include <emissivemap_fragment>
{
  float ndv = clamp(dot(normalize(normal), normalize(vViewPosition)), 0.0, 1.0);
  totalEmissiveRadiance += uRimColor * pow(1.0 - ndv, 3.0) * uRim;
}
`

export class MannequinView {
  readonly object3d = new THREE.Group()
  private bones: THREE.Bone[]
  private skeleton: THREE.Skeleton
  private body: THREE.SkinnedMesh
  private muscles: THREE.SkinnedMesh
  private bodyMat: THREE.MeshStandardMaterial
  private muscleMat: THREE.MeshStandardMaterial
  private prim = new Float32Array(N)
  private sec = new Float32Array(N)
  private primTarget = new Float32Array(N)
  private secTarget = new Float32Array(N)
  private uniforms = {
    uPrim: { value: this.prim },
    uSec: { value: this.sec },
    uAccent: { value: new THREE.Color(DEFAULT_ACCENT) },
    uBody: { value: new THREE.Color(DEFAULT_BODY_COLOR) },
    uRestShade: { value: new THREE.Color(0.9, 0.875, 0.85) },
    uEffort: { value: 0 },
    uRimColor: { value: new THREE.Color('#fff4ea') },
    uRim: { value: 0.14 },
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

    this.bodyMat = new THREE.MeshStandardMaterial({ color: DEFAULT_BODY_COLOR, roughness: 0.74, metalness: 0, vertexColors: true })
    this.bodyMat.onBeforeCompile = (shader) => {
      shader.uniforms.uRimColor = this.uniforms.uRimColor
      shader.uniforms.uRim = this.uniforms.uRim
      shader.fragmentShader = shader.fragmentShader
        .replace('void main() {', 'uniform vec3 uRimColor;\nuniform float uRim;\nvoid main() {')
        .replace('#include <emissivemap_fragment>', RIM_CHUNK)
    }
    this.bodyMat.customProgramCacheKey = () => 'forma-body'

    this.muscleMat = new THREE.MeshStandardMaterial({ color: '#ffffff', roughness: 0.66, metalness: 0 })
    this.muscleMat.onBeforeCompile = (shader) => {
      Object.assign(shader.uniforms, this.uniforms)
      shader.vertexShader = shader.vertexShader
        .replace('void main() {', 'attribute float aMuscle;\nattribute float aEdge;\nvarying float vMuscle;\nvarying float vEdge;\nvoid main() {')
        .replace('#include <begin_vertex>', '#include <begin_vertex>\nvMuscle = aMuscle;\nvEdge = aEdge;')
      shader.fragmentShader = shader.fragmentShader
        .replace(
          'void main() {',
          `uniform float uPrim[${N}];
uniform float uSec[${N}];
uniform vec3 uAccent;
uniform vec3 uBody;
uniform vec3 uRestShade;
uniform float uEffort;
uniform vec3 uRimColor;
uniform float uRim;
varying float vMuscle;
varying float vEdge;
void main() {`,
        )
        .replace(
          '#include <color_fragment>',
          `#include <color_fragment>
  int mi = int(vMuscle + 0.5);
  float pr = uPrim[mi];
  float se = uSec[mi];
  float crown = smoothstep(0.0, 0.55, vEdge);
  vec3 restCol = mix(uBody, uBody * uRestShade, 0.35 + 0.65 * crown);
  vec3 secCol = mix(uBody, uAccent, 0.42);
  vec3 col = mix(restCol, secCol, se * (0.25 + 0.75 * crown));
  col = mix(col, uAccent * 0.92, pr * (0.3 + 0.7 * crown));
  diffuseColor.rgb = col;
  float glow = (pr * (0.05 + 0.22 * uEffort) + se * (0.015 + 0.06 * uEffort)) * crown;`,
        )
        .replace(
          '#include <emissivemap_fragment>',
          `${RIM_CHUNK}
  totalEmissiveRadiance += uAccent * glow;`,
        )
    }
    this.muscleMat.customProgramCacheKey = () => `forma-muscle-${N}`

    this.body = new THREE.SkinnedMesh(geo.body, this.bodyMat)
    this.muscles = new THREE.SkinnedMesh(geo.muscles, this.muscleMat)
    for (const m of [this.body, this.muscles]) {
      m.frustumCulled = false
      m.castShadow = true
      m.receiveShadow = true
      this.object3d.add(m)
      m.bind(this.skeleton, new THREE.Matrix4())
    }
    this.setColors(opts.bodyColor ?? DEFAULT_BODY_COLOR, opts.accent ?? DEFAULT_ACCENT)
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
        b.matrix.makeScale(1e-4, 1e-4, 1e-4)
        const w = p.frames[(b.name.startsWith('l') ? 'lHand' : 'rHand') as 'lHand'].o
        b.matrix.setPosition(w[0], w[1], w[2])
      }
      b.matrixWorldNeedsUpdate = true
    }
  }

  setColors(body: THREE.ColorRepresentation, accent: THREE.ColorRepresentation) {
    this.bodyMat.color.set(body)
    this.uniforms.uBody.value.set(body)
    this.uniforms.uAccent.value.set(accent)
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
    this.bodyMat.dispose()
    this.muscleMat.dispose()
    this.skeleton.dispose()
    // geometry is cached and shared between instances — not disposed here
  }
}
