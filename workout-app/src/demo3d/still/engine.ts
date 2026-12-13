/**
 * The pose stills' renderer (lazy chunk: PoseStill imports it with `import()`, so three.js and
 * the clips never reach the page chunk).
 *
 * ONE offscreen WebGL renderer for the whole app, created on the first still and torn down
 * (context released, unused cached images dropped) after IDLE_MS without work. A still is the
 * 3D viewer's picture frozen at `phase`: the same studio staging as scene/Stage (hemisphere +
 * camera-relative key / rim / fill, the Lightformer environment, the floor disc, the soft
 * contact shadow of scene/SoftShadow) and the viewer's camera presets framed on the figure
 * (still/camera). It is encoded to an image (WebP, PNG where WebP encoding is missing), handed
 * out as an object URL, and cached by `imageKey` with reference counts (still/cache).
 *
 * Equipment that hides the figure: a still cannot be orbited, so the viewer's 22% fade (a grey,
 * striped veil over the very joint a cue points at) is not used. Every mesh of the equipment that
 * covers the figure IN THIS FRAME from more than NEAR_CONTACT in front of it (`FrontProbe`, per
 * pixel on the GPU) is drawn as a thin outline of its silhouette with a faint fill instead
 * (`GhostPass`): the plate in front of the face becomes a circle, the cable tower in front of the
 * chest a frame, the leg-press sled an outline under the feet. Only the part of it in front of the
 * figure (or on open background) is outlined. Cables never count, and neither does what the hands
 * hold or a pad the body rests on (still/held: the clip's contacts and the meshes' surfaces).
 *
 * Renders are queued: one at a time, in request order; a request whose every holder has
 * released it before its turn is skipped. A lost context fails the render in progress (the
 * still shows its retry) and the next render starts on a fresh renderer.
 */
import * as THREE from 'three'
import { HorizontalBlurShader, VerticalBlurShader } from 'three-stdlib'
import type { MuscleId, PoseOverlay, PoseView } from '@/core/types'
import { getClip } from '../clips/registry'
import { clipBounds, evaluateClip, type EvaluatedFrame } from '../clips/evaluate'
import type { AnyClip } from '../clips/types'
import type { Bounds, PropModel } from '../props/types'
import { MannequinView } from '../rig/mannequin-view'
import { anatomyReady } from '../rig/anatomyBake'
import { displayRegions, fallbackDisplay } from '@/data/anatomy/display'
import { clipWorkMap } from '@/data/anatomy/workMaps'
import type { V3 } from '../rig/math'
import { boundsCenter } from '../scene/fit'
import type { LiveProp } from '../scene/occlusion'
import { type ImageSpec, StillCache, dprBucket, imageKey, imagePixels, wrapPhase } from './cache'
import { STILL_FAR, STILL_NEAR, stillCamera, tightCamera } from './camera'
import { loopPoints } from './loopFrame'
import { type Part, equipmentParts, outlined, solidParts } from './held'
import { buildOverlays, type StillShape } from './overlay'

/** Tear the renderer down after this long without a request. */
export const IDLE_MS = 15_000
/** Clips whose equipment views stay built. */
const PROP_SETS = 2
/** Layer of the equipment drawn as an outline (it hides the figure in this still). */
const GHOST_LAYER = 1
/** Outline colour: a neutral mid tone that reads on the clay figure and on dark and light surfaces. */
const GHOST_COLOR = '#8f877f'
/** Outline opacity, fill opacity inside the silhouette, line half-width in device px per dpr. */
const GHOST_LINE = 0.7
const GHOST_FILL = 0.05
const GHOST_WIDTH = 0.8
/** Equipment closer to the figure than this (along the view) is in contact with it: never outlined. */
const NEAR_CONTACT = 0.25
/** Size of the occlusion probe image (px) and the pixels a mesh must cover there to count. */
const PROBE_PX = 192
const PROBE_MIN_PIXELS = 3
/**
 * Only the near half of the figure counts: its surface up to this far behind the thorax (along
 * the view). The far arm behind a bench in a side view is meant to be hidden; the bench is not
 * outlined for it.
 */
const FAR_SLACK = 0.06
/** Highlight glow: a fixed effort, so the same muscle looks the same in every still. */
const EFFORT = 0.35

export interface StillImage {
  url: string
  /** Pixel width (= height). */
  pixels: number
  bytes: number
}

export interface StillHandle {
  readonly key: string
  readonly promise: Promise<StillImage>
  /** Give the image back (idempotent). Unreleased images are never evicted. */
  release(): void
}

export interface ShapeSpec {
  clipId: string
  phase: number
  view: PoseView
  highlight?: readonly string[]
  overlays?: readonly PoseOverlay[]
}

export class StillCancelled extends Error {
  constructor() {
    super('still request cancelled')
    this.name = 'StillCancelled'
  }
}

/* ───────────────────────── framing (per clip, pure) ───────────────────────── */

interface Framing {
  /** The figure over the loop: what a still frames. */
  figure: Bounds
  /** Floor disc / shadow centre (y = 0) and radius, as DemoCanvas. */
  floor: V3
  radius: number
  /** Where the lights aim (Stage `target`). */
  light: V3
}

const framings = new Map<string, Framing>()

function framingFor(clip: AnyClip): Framing {
  const hit = framings.get(clip.id)
  if (hit) return hit
  const bounds = clipBounds(clip, 12, clip.camera.fit !== 'figure')
  const figure = clipBounds(clip, 8, false)
  const c = boundsCenter(bounds)
  const span = Math.max(bounds.max[0] - bounds.min[0], bounds.max[2] - bounds.min[2])
  const f: Framing = { figure, floor: [c[0], 0, c[2]], radius: Math.max(1.3, span * 0.75 + 0.3), light: clip.camera.target ?? boundsCenter(figure) }
  framings.set(clip.id, f)
  return f
}

function clipOrThrow(id: string): AnyClip {
  const clip = getClip(id)
  if (!clip) throw new Error(`no clip "${id}"`)
  return clip
}

function evaluate(clip: AnyClip, phase: number): EvaluatedFrame {
  const e = evaluateClip(clip, wrapPhase(phase))
  const p = e.solved.joints.pelvis
  const h = e.solved.joints.headPivot
  if (![...p, ...h].every(Number.isFinite)) throw new Error(`clip "${clip.id}" produced a non-finite pose at t=${phase}`)
  return e
}

/** World positions of the clip's cable pulleys in a frame (anchors named pulley*). */
function pulleysOf(clip: AnyClip, e: EvaluatedFrame): V3[] {
  const out: V3[] = []
  for (const [k, m] of Object.entries(clip.props)) {
    const anchors = (m as PropModel<unknown>).anchors(e.propStates[k])
    for (const [name, a] of Object.entries(anchors)) if (name.startsWith('pulley')) out.push(a.p)
  }
  return out
}

/** The overlay shapes of a still (cheap: one clip evaluation; no GL). Throws for an unknown clip. */
export function stillShapes(spec: ShapeSpec): StillShape[] {
  const clip = clipOrThrow(spec.clipId)
  const fr = framingFor(clip)
  const e = evaluate(clip, spec.phase)
  const camera = stillCamera(clip.camera, fr.figure, spec.view)
  return buildOverlays({ solved: e.solved, camera, highlight: spec.highlight, overlays: spec.overlays, pulleys: pulleysOf(clip, e) })
}

/* ───────────────────────── contact shadow (scene/SoftShadow, imperative) ───────────────────────── */

class ContactShadow {
  readonly group = new THREE.Group()
  private rt: THREE.WebGLRenderTarget
  private rtBlur: THREE.WebGLRenderTarget
  private planeGeo = new THREE.PlaneGeometry(1, 1).rotateX(Math.PI / 2)
  private plane: THREE.Mesh
  private quadGeo = new THREE.PlaneGeometry(2, 2)
  private blurPlane: THREE.Mesh
  private quadCam = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
  private depth = new THREE.MeshDepthMaterial()
  private hBlur = new THREE.ShaderMaterial(HorizontalBlurShader)
  private vBlur = new THREE.ShaderMaterial(VerticalBlurShader)
  private cam: THREE.OrthographicCamera
  private display: THREE.MeshBasicMaterial

  constructor(
    resolution = 512,
    private readonly far = 1.7,
    private readonly blur = 2.4,
    opacity = 0.48,
    color: THREE.ColorRepresentation = '#140f0a',
  ) {
    this.rt = new THREE.WebGLRenderTarget(resolution, resolution)
    this.rtBlur = new THREE.WebGLRenderTarget(resolution, resolution)
    this.rt.texture.generateMipmaps = this.rtBlur.texture.generateMipmaps = false
    this.blurPlane = new THREE.Mesh(this.quadGeo)
    this.blurPlane.position.z = -0.5
    this.blurPlane.updateMatrixWorld()
    this.depth.depthTest = this.depth.depthWrite = false
    const col = new THREE.Color(color)
    this.depth.onBeforeCompile = (shader) => {
      shader.uniforms.ucolor = { value: col }
      shader.fragmentShader = shader.fragmentShader
        .replace('void main() {', 'uniform vec3 ucolor;\nvoid main() {')
        .replace('vec4( vec3( 1.0 - fragCoordZ ), opacity );', 'vec4( ucolor * fragCoordZ * 2.0, ( 1.0 - fragCoordZ ) * 1.0 );')
    }
    this.hBlur.depthTest = this.vBlur.depthTest = false
    this.cam = new THREE.OrthographicCamera(-0.5, 0.5, 0.5, -0.5, 0, far)
    this.display = new THREE.MeshBasicMaterial({ map: this.rt.texture, transparent: true, opacity, depthWrite: false })
    this.plane = new THREE.Mesh(this.planeGeo, this.display)
    this.plane.rotation.x = -Math.PI / 2
    this.group.rotation.x = Math.PI / 2
    this.group.add(this.plane, this.cam)
  }

  /** Centre (y ignored) and world size of the shadow square. */
  place(center: V3, size: number) {
    this.group.position.set(center[0], 0.001, center[2])
    this.plane.scale.set(size, -1, size)
    this.cam.left = this.cam.bottom = -size / 2
    this.cam.right = this.cam.top = size / 2
    this.cam.far = this.far
    this.cam.updateProjectionMatrix()
    this.group.updateMatrixWorld(true)
  }

  private blurPass(gl: THREE.WebGLRenderer, amount: number) {
    const { blurPlane, hBlur, vBlur, rt, rtBlur, quadCam } = this
    blurPlane.material = hBlur
    hBlur.uniforms.tDiffuse.value = rt.texture
    hBlur.uniforms.h.value = amount / 256
    gl.setRenderTarget(rtBlur)
    gl.render(blurPlane, quadCam)
    blurPlane.material = vBlur
    vBlur.uniforms.tDiffuse.value = rtBlur.texture
    vBlur.uniforms.v.value = amount / 256
    gl.setRenderTarget(rt)
    gl.render(blurPlane, quadCam)
  }

  render(gl: THREE.WebGLRenderer, scene: THREE.Scene) {
    const bg = scene.background
    const om = scene.overrideMaterial
    this.group.visible = false
    scene.background = null
    scene.overrideMaterial = this.depth
    gl.setRenderTarget(this.rt)
    gl.clear()
    gl.render(scene, this.cam)
    this.blurPass(gl, this.blur)
    this.blurPass(gl, this.blur * 0.4)
    gl.setRenderTarget(null)
    this.group.visible = true
    scene.overrideMaterial = om
    scene.background = bg
  }

  dispose() {
    this.rt.dispose()
    this.rtBlur.dispose()
    this.planeGeo.dispose()
    this.quadGeo.dispose()
    this.depth.dispose()
    this.hBlur.dispose()
    this.vBlur.dispose()
    this.display.dispose()
  }
}

/* ───────────────────────── outlined equipment ───────────────────────── */

const GHOST_VERT = /* glsl */ `
varying vec2 vUv;
void main() {
  vUv = uv;
  gl_Position = vec4(position.xy, 0.0, 1.0);
}`

/**
 * The mask holds the silhouette in red (every pixel of the outlined meshes, whatever is in front)
 * and its visible part in green (only where they are in front of the figure and the solid
 * equipment, or on open background). The line is the silhouette's edge (max − min over a ring
 * of 8 taps) where a visible pixel is next to it; the faint fill is the visible part. So a part
 * behind the body is never stroked over it, and where the outlined mesh passes behind the body
 * there is no edge to stroke at all.
 */
const GHOST_FRAG = /* glsl */ `
uniform sampler2D mask;
uniform vec2 texel;
uniform vec3 color;
uniform float line;
uniform float fill;
varying vec2 vUv;
vec2 m(vec2 o) { return texture2D(mask, vUv + o * texel).rg; }
void main() {
  vec2 c = m(vec2(0.0));
  vec2 a0 = m(vec2(1.0, 0.0)), a1 = m(vec2(-1.0, 0.0)), a2 = m(vec2(0.0, 1.0)), a3 = m(vec2(0.0, -1.0));
  vec2 a4 = m(vec2(0.7, 0.7)), a5 = m(vec2(-0.7, 0.7)), a6 = m(vec2(0.7, -0.7)), a7 = m(vec2(-0.7, -0.7));
  vec2 hi = max(max(max(a0, a1), max(a2, a3)), max(max(a4, a5), max(a6, a7)));
  vec2 lo = min(min(min(a0, a1), min(a2, a3)), min(min(a4, a5), min(a6, a7)));
  float edge = clamp(max(hi.r, c.r) - min(lo.r, c.r), 0.0, 1.0);
  float seen = max(hi.g, c.g);
  float a = max(edge * seen * line, c.g * fill);
  gl_FragColor = vec4(color * a, a);
}`

/**
 * Draws the meshes on GHOST_LAYER as an outline over the finished image: their union
 * silhouette is rendered flat into a multisampled mask, then a full-screen pass strokes its
 * edge (and tints its inside very lightly) on top. One outline for the union, so a weight
 * stack or a rack reads as one shape, not as stripes. The visible part of the silhouette is
 * depth-tested against the figure and the solid equipment (drawn first into the mask's depth
 * buffer only), so only what is in front of them is outlined (see GHOST_FRAG).
 */
class GhostPass {
  private rt = new THREE.WebGLRenderTarget(1, 1, { samples: 4, depthBuffer: true })
  private depthOnly = new THREE.MeshBasicMaterial({ colorWrite: false, side: THREE.DoubleSide })
  private silhouette = this.flatMaterial(1, 0, false)
  private visible = this.flatMaterial(1, 1, true)
  private geo = new THREE.PlaneGeometry(2, 2)
  private mat = new THREE.ShaderMaterial({
    uniforms: {
      mask: { value: null },
      texel: { value: new THREE.Vector2(1, 1) },
      color: { value: new THREE.Color(GHOST_COLOR) },
      line: { value: GHOST_LINE },
      fill: { value: GHOST_FILL },
    },
    vertexShader: GHOST_VERT,
    fragmentShader: GHOST_FRAG,
    transparent: true,
    premultipliedAlpha: true,
    depthTest: false,
    depthWrite: false,
  })
  private quad = new THREE.Mesh(this.geo, this.mat)
  private cam = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)

  constructor() {
    // the colour is given in display (sRGB) values: no conversion on the way out
    ;(this.mat.uniforms.color.value as THREE.Color).setStyle(GHOST_COLOR, THREE.LinearSRGBColorSpace)
  }

  private flatMaterial(r: number, g: number, depthTest: boolean): THREE.MeshBasicMaterial {
    const m = new THREE.MeshBasicMaterial({ side: THREE.DoubleSide, depthTest, depthWrite: false, toneMapped: false })
    m.color.setRGB(r, g, 0, THREE.LinearSRGBColorSpace)
    return m
  }

  /** `hide`: what must not hide an outline (the floor disc, the contact shadow). */
  render(gl: THREE.WebGLRenderer, scene: THREE.Scene, camera: THREE.Camera, px: number, dpr: number, hide: readonly THREE.Object3D[]) {
    this.rt.setSize(px, px)
    const layers = camera.layers.mask
    const om = scene.overrideMaterial
    const autoClear = gl.autoClear
    const shown = hide.map((o) => o.visible)
    try {
      gl.autoClear = false
      gl.setRenderTarget(this.rt)
      gl.clear(true, true, true)
      // 1. depth of the figure and the solid equipment (the outlined meshes are on GHOST_LAYER only)
      for (const o of hide) o.visible = false
      scene.overrideMaterial = this.depthOnly
      gl.render(scene, camera)
      for (let i = 0; i < hide.length; i++) hide[i].visible = shown[i]
      // 2. the whole silhouette (red), 3. its part in front of them (red + green)
      camera.layers.set(GHOST_LAYER)
      scene.overrideMaterial = this.silhouette
      gl.render(scene, camera)
      scene.overrideMaterial = this.visible
      gl.render(scene, camera)
      camera.layers.mask = layers
      scene.overrideMaterial = om
      gl.setRenderTarget(null)
      // 4. the line and the fill over the finished image
      const w = Math.max(1, GHOST_WIDTH * dpr)
      this.mat.uniforms.mask.value = this.rt.texture
      ;(this.mat.uniforms.texel.value as THREE.Vector2).set(w / px, w / px)
      gl.render(this.quad, this.cam)
    } finally {
      for (let i = 0; i < hide.length; i++) hide[i].visible = shown[i]
      camera.layers.mask = layers
      scene.overrideMaterial = om
      gl.autoClear = autoClear
      gl.setRenderTarget(null)
    }
  }

  dispose() {
    this.rt.dispose()
    this.depthOnly.dispose()
    this.silhouette.dispose()
    this.visible.dispose()
    this.geo.dispose()
    this.mat.dispose()
  }
}

/* ───────────────────────── what hides the figure ───────────────────────── */

/**
 * Finds the equipment meshes that hide the figure, per pixel on the GPU (a 192 px image):
 *  1. the near half of the figure (FAR_SLACK) is drawn into the stencil (1 where it is) and
 *     into the depth buffer as if it were NEAR_CONTACT closer to the camera;
 *  2. every candidate mesh is drawn in its own ID colour, only where the stencil is 1 and only
 *     where it passes that depth: in front of the figure by more than NEAR_CONTACT;
 *  3. the IDs on screen are read back. A mesh drawn later can cover an earlier one's pixels,
 *     so the found meshes are hidden and step 2 repeats until nothing new shows.
 * Each found mesh comes with the figure pixels it covers (in the round it was found; for a mesh
 * in `alone`, drawn on its own), and the figure's own pixel count, so a caller can tell a sliver
 * from a wall.
 */
interface ProbeResult {
  /** Each mesh found, with the figure pixels it covers. */
  found: Map<THREE.Mesh, number>
  /** Pixels of the figure's near half. */
  figure: number
}

class FrontProbe {
  private rt = new THREE.WebGLRenderTarget(PROBE_PX, PROBE_PX, { depthBuffer: true, stencilBuffer: true })
  private figure = new THREE.MeshBasicMaterial({ side: THREE.DoubleSide, toneMapped: false })
  private maxDepth = { value: 0 }
  private ids: THREE.MeshBasicMaterial[] = []
  private buf = new Uint8Array(PROBE_PX * PROBE_PX * 4)

  constructor() {
    const f = this.figure
    // blue: the figure's pixels (counted in the first round), never an ID colour
    f.color.setRGB(0, 0, 1, THREE.LinearSRGBColorSpace)
    f.stencilWrite = true
    f.stencilRef = 1
    f.stencilFunc = THREE.AlwaysStencilFunc
    f.stencilZPass = f.stencilZFail = THREE.ReplaceStencilOp
    f.onBeforeCompile = (shader) => {
      shader.uniforms.uMaxDepth = this.maxDepth
      shader.vertexShader = shader.vertexShader
        .replace('void main() {', 'varying float vViewDepth;\nvoid main() {')
        .replace(
          '#include <project_vertex>',
          `#include <project_vertex>\n\tvViewDepth = -mvPosition.z;\n\tmvPosition.z += ${NEAR_CONTACT.toFixed(3)};\n\tgl_Position = projectionMatrix * mvPosition;`,
        )
      shader.fragmentShader = shader.fragmentShader.replace(
        'void main() {',
        'varying float vViewDepth;\nuniform float uMaxDepth;\nvoid main() {\n\tif (vViewDepth > uMaxDepth) discard;',
      )
    }
    f.customProgramCacheKey = () => 'still-front-probe'
  }

  private idMaterial(i: number): THREE.MeshBasicMaterial {
    let m = this.ids[i]
    if (!m) {
      const id = i + 1
      m = new THREE.MeshBasicMaterial({ side: THREE.DoubleSide, toneMapped: false, depthWrite: false })
      m.color.setRGB((id & 255) / 255, (id >> 8) / 255, 0, THREE.LinearSRGBColorSpace)
      m.stencilWrite = true
      m.stencilRef = 1
      m.stencilFunc = THREE.EqualStencilFunc
      m.stencilFail = m.stencilZFail = m.stencilZPass = THREE.KeepStencilOp
      this.ids[i] = m
    }
    return m
  }

  /** The candidates that hide `figure` (its near half, behind `centre`) from `camera`, all in their current state, with the pixels each covers. */
  find(
    gl: THREE.WebGLRenderer,
    camera: THREE.Camera,
    figure: THREE.Object3D,
    centre: V3,
    equipment: THREE.Object3D,
    candidates: readonly THREE.Mesh[],
    alone?: ReadonlySet<THREE.Mesh>,
  ): ProbeResult {
    const found = new Map<THREE.Mesh, number>()
    if (!candidates.length) return { found, figure: 0 }
    this.maxDepth.value = -new THREE.Vector3(...centre).applyMatrix4(camera.matrixWorldInverse).z + FAR_SLACK
    const keep = new Set<THREE.Object3D>(candidates)
    const restore: Array<() => void> = []
    const swap = (m: THREE.Mesh, mat: THREE.Material) => {
      const old = m.material
      m.material = mat
      restore.push(() => (m.material = old))
    }
    const hide = (o: THREE.Object3D) => {
      if (!o.visible) return
      o.visible = false
      restore.push(() => (o.visible = true))
    }
    const autoClear = gl.autoClear
    let figurePixels = 0
    try {
      gl.autoClear = false
      gl.setRenderTarget(this.rt)
      gl.clear(true, true, true)
      figure.traverse((o) => {
        if ((o as THREE.Mesh).isMesh) swap(o as THREE.Mesh, this.figure)
      })
      gl.render(figure, camera)
      // equipment that is not a candidate (cables) draws nothing
      equipment.traverse((o) => {
        if ((o as THREE.Mesh).isMesh && !keep.has(o)) hide(o)
      })
      candidates.forEach((m, i) => swap(m, this.idMaterial(i)))
      for (let round = 0; round < 4; round++) {
        if (round) gl.clear(true, false, false)
        gl.render(equipment, camera)
        gl.readRenderTargetPixels(this.rt, 0, 0, PROBE_PX, PROBE_PX, this.buf)
        const count = new Map<number, number>()
        for (let k = 0; k < this.buf.length; k += 4) {
          const id = this.buf[k] | (this.buf[k + 1] << 8)
          if (id) count.set(id, (count.get(id) ?? 0) + 1)
          if (!round && (id || this.buf[k + 2])) figurePixels++
        }
        const fresh = [...count].filter(([, n]) => n >= PROBE_MIN_PIXELS)
        if (!fresh.length) break
        for (const [id, n] of fresh) {
          const m = candidates[id - 1]
          found.set(m, n)
          hide(m)
        }
      }
      // the meshes to be measured on their own: each drawn alone
      const solo = [...found.keys()].filter((m) => alone?.has(m))
      if (solo.length) {
        const shown = candidates.map((c) => c.visible)
        for (const c of candidates) c.visible = false
        try {
          for (const m of solo) {
            m.visible = true
            gl.clear(true, false, false)
            gl.render(equipment, camera)
            m.visible = false
            gl.readRenderTargetPixels(this.rt, 0, 0, PROBE_PX, PROBE_PX, this.buf)
            let n = 0
            for (let k = 0; k < this.buf.length; k += 4) if (this.buf[k] | this.buf[k + 1]) n++
            found.set(m, n)
          }
        } finally {
          candidates.forEach((c, i) => (c.visible = shown[i]))
        }
      }
    } finally {
      for (let i = restore.length - 1; i >= 0; i--) restore[i]()
      gl.autoClear = autoClear
      gl.setRenderTarget(null)
    }
    return { found, figure: figurePixels }
  }

  dispose() {
    this.rt.dispose()
    this.figure.dispose()
    for (const m of this.ids) m.dispose()
  }
}

/* ───────────────────────── the renderer ───────────────────────── */

interface PropSetView {
  group: THREE.Group
  live: LiveProp[]
  /** Every mesh of the equipment with its unit (built on first use; still/held). */
  parts?: Part[]
}

interface Gl {
  canvas: HTMLCanvasElement
  renderer: THREE.WebGLRenderer
  scene: THREE.Scene
  camera: THREE.PerspectiveCamera
  key: THREE.DirectionalLight
  rim: THREE.DirectionalLight
  fill: THREE.DirectionalLight
  env: THREE.WebGLRenderTarget
  floor: THREE.Mesh<THREE.CircleGeometry, THREE.MeshBasicMaterial>
  alpha: THREE.DataTexture
  shadow: ContactShadow
  ghost: GhostPass
  probe: FrontProbe
  mannequin: MannequinView
  /** Insertion order = least recently used first. */
  sets: Map<string, PropSetView>
  current: string | null
  lost: boolean
}

let gl: Gl | null = null

/** Same radial fade as scene/Stage's floor disc. */
function radialAlphaTexture(): THREE.DataTexture {
  const n = 128
  const data = new Uint8Array(n * n * 4)
  for (let y = 0; y < n; y++) {
    for (let x = 0; x < n; x++) {
      const dx = (x + 0.5) / n - 0.5
      const dy = (y + 0.5) / n - 0.5
      const r = Math.min(1, Math.hypot(dx, dy) * 2)
      const a = Math.pow(1 - r, 1.6) * (1 - Math.pow(r, 6))
      const i = (y * n + x) * 4
      data[i] = data[i + 1] = data[i + 2] = Math.round(a * 255)
      data[i + 3] = 255
    }
  }
  const t = new THREE.DataTexture(data, n, n, THREE.RGBAFormat)
  t.needsUpdate = true
  t.magFilter = THREE.LinearFilter
  t.minFilter = THREE.LinearFilter
  return t
}

/** scene/Stage's Lightformers (drei: white planes, colour × intensity, facing their target). */
function lightformerScene(): THREE.Scene {
  const s = new THREE.Scene()
  const add = (intensity: number, pos: V3, scale: [number, number], target: V3, color = '#ffffff') => {
    const mat = new THREE.MeshBasicMaterial({ color, side: THREE.DoubleSide, toneMapped: false })
    mat.color.multiplyScalar(intensity)
    const m = new THREE.Mesh(new THREE.PlaneGeometry(1, 1), mat)
    m.position.set(...pos)
    m.scale.set(scale[0], scale[1], 1)
    m.lookAt(...target)
    s.add(m)
  }
  add(1.4, [0, 5, 0], [8, 8], [0, 0, 0])
  add(0.9, [5, 1.6, 2], [3, 2.5], [0, 1, 0])
  add(0.7, [-5, 1.8, -1], [3, 2.5], [0, 1, 0])
  add(0.45, [0, 1.5, -5], [6, 2], [0, 1, 0], '#e6eeff')
  add(0.35, [0, 1.2, 5], [6, 2], [0, 1, 0], '#fff1e2')
  return s
}

function disposeObject(o: THREE.Object3D) {
  o.traverse((c) => {
    const m = c as THREE.Mesh
    m.geometry?.dispose()
    const mat = m.material
    if (mat) for (const x of Array.isArray(mat) ? mat : [mat]) x.dispose()
  })
}

function createGl(): Gl {
  const canvas = document.createElement('canvas')
  canvas.width = canvas.height = 1
  const renderer = new THREE.WebGLRenderer({ canvas, antialias: true, alpha: true, preserveDrawingBuffer: true, powerPreference: 'default' })
  renderer.setPixelRatio(1)
  renderer.toneMapping = THREE.NeutralToneMapping
  renderer.toneMappingExposure = 1
  renderer.setClearColor(0x000000, 0)

  const scene = new THREE.Scene()
  scene.add(new THREE.HemisphereLight('#fbf7f2', '#a89e92', 0.75))
  const key = new THREE.DirectionalLight('#fff3e6', 1.85)
  const rim = new THREE.DirectionalLight('#eef3ff', 1.35)
  const fill = new THREE.DirectionalLight('#f3eee8', 0.32)
  for (const l of [key, rim, fill]) scene.add(l, l.target)

  const pmrem = new THREE.PMREMGenerator(renderer)
  const forms = lightformerScene()
  const env = pmrem.fromScene(forms, 0, 0.1, 100, { size: 128 })
  disposeObject(forms)
  pmrem.dispose()
  scene.environment = env.texture
  scene.environmentIntensity = 0.65

  const alpha = radialAlphaTexture()
  const floor = new THREE.Mesh(
    new THREE.CircleGeometry(1, 96),
    new THREE.MeshBasicMaterial({ color: '#7d7670', transparent: true, opacity: 0.16, alphaMap: alpha, depthWrite: false, toneMapped: false }),
  )
  floor.rotation.x = -Math.PI / 2
  floor.renderOrder = -2
  scene.add(floor)

  const shadow = new ContactShadow()
  scene.add(shadow.group)
  const ghost = new GhostPass()
  const probe = new FrontProbe()
  const mannequin = new MannequinView()
  scene.add(mannequin.object3d)

  const camera = new THREE.PerspectiveCamera(30, 1, STILL_NEAR, STILL_FAR)
  const g: Gl = { canvas, renderer, scene, camera, key, rim, fill, env, floor, alpha, shadow, ghost, probe, mannequin, sets: new Map(), current: null, lost: false }
  canvas.addEventListener('webglcontextlost', () => {
    g.lost = true
  })
  return g
}

function disposeSet(set: PropSetView) {
  for (const p of set.live) {
    try {
      p.view.dispose()
    } catch {
      /* a prop's own teardown must not stop the rest */
    }
  }
}

/** Free everything the renderer created and release its WebGL context. */
export function disposeStillRenderer(): void {
  const g = gl
  gl = null
  if (!g) return
  for (const set of g.sets.values()) disposeSet(set)
  g.sets.clear()
  g.mannequin.dispose()
  g.shadow.dispose()
  g.ghost.dispose()
  g.probe.dispose()
  g.floor.geometry.dispose()
  g.floor.material.dispose()
  g.alpha.dispose()
  g.env.dispose()
  g.renderer.dispose()
  g.renderer.forceContextLoss()
  // images nobody shows any more go with the renderer; the ones on screen stay valid
  cache.clearUnused()
}

function ensureGl(): Gl {
  if (gl && (gl.lost || gl.renderer.getContext().isContextLost())) disposeStillRenderer()
  if (!gl) gl = createGl()
  return gl
}

/** The clip's equipment views, built once and kept for the last PROP_SETS clips. */
function propSetFor(g: Gl, clip: AnyClip): PropSetView {
  let set = g.sets.get(clip.id)
  if (set) {
    g.sets.delete(clip.id) // re-insert: most recently used
    g.sets.set(clip.id, set)
  } else {
    const live: LiveProp[] = []
    const group = new THREE.Group()
    try {
      for (const [key, model] of Object.entries(clip.props)) {
        const m = model as PropModel<unknown>
        const view = m.build()
        live.push({ key, model: m, view })
        group.add(view.object3d)
      }
    } catch (err) {
      for (const p of live) p.view.dispose()
      throw err
    }
    set = { group, live }
    g.sets.set(clip.id, set)
    while (g.sets.size > PROP_SETS) {
      const [oldId, old] = g.sets.entries().next().value as [string, PropSetView]
      g.sets.delete(oldId)
      g.scene.remove(old.group)
      if (g.current === oldId) g.current = null
      disposeSet(old)
    }
  }
  if (g.current !== clip.id) {
    const prev = g.current ? g.sets.get(g.current) : undefined
    if (prev) g.scene.remove(prev.group)
    g.scene.add(set.group)
    g.current = clip.id
  }
  return set
}

/** The equipment meshes with their units (still/held). */
function partsOf(set: PropSetView): Part[] {
  if (!set.parts) set.parts = equipmentParts(set.live)
  return set.parts
}

/** Camera-relative light rig of scene/Stage. */
function placeLights(g: Gl, target: V3) {
  const f = new THREE.Vector3()
  g.camera.getWorldDirection(f)
  f.y = 0
  if (f.lengthSq() < 1e-6) f.set(0, 0, -1)
  f.normalize()
  const r = new THREE.Vector3(-f.z, 0, f.x)
  const place = (l: THREE.DirectionalLight, x: number, y: number, z: number) => {
    l.position.set(target[0] + r.x * x - f.x * z, target[1] + y, target[2] + r.z * x - f.z * z)
    l.target.position.set(...target)
    l.target.updateMatrixWorld()
  }
  place(g.key, -2.2, 3.2, 2.6)
  place(g.rim, 2.4, 2.2, -3.2)
  place(g.fill, 2.8, 0.6, 1.6)
}

function toBlob(canvas: HTMLCanvasElement): Promise<Blob> {
  return new Promise((resolve, reject) =>
    canvas.toBlob((b) => (b ? resolve(b) : reject(new Error('the still could not be encoded'))), 'image/webp', 0.92),
  )
}

/** A work-map still paints the regions it is given (a stretch still), else the clip's own map (§8.2 rule 3), else the tinted muscles at level 3. */
function stillWorkRegions(spec: ImageSpec) {
  if (spec.regions) return spec.regions
  const map = clipWorkMap(spec.clipId)
  return map ? displayRegions(map, { showReasoningSplits: false }) : fallbackDisplay(spec.muscles as MuscleId[], [])
}

async function renderImage(spec: ImageSpec): Promise<StillImage> {
  const clip = clipOrThrow(spec.clipId)
  const fr = framingFor(clip)
  const e = evaluate(clip, spec.phase)
  const view = spec.view as PoseView
  const cam =
    spec.tight && !spec.frameBox
      ? tightCamera(clip.camera, loopPoints(clip), view)
      : stillCamera(clip.camera, spec.frameBox ? { min: [...spec.frameBox.min], max: [...spec.frameBox.max] } : fr.figure, view)
  // a still shows the baked figure (the belly relief is part of the clay shape too): wait for the worker
  await anatomyReady()
  const g = ensureGl()
  const { renderer, scene, camera } = g

  // equipment in this frame
  const set = propSetFor(g, clip)
  for (const p of set.live) p.view.update(e.propStates[p.key])
  set.group.updateMatrixWorld(true)

  // the figure
  const m = g.mannequin
  m.setPose(e.solved)
  m.setColors(spec.body, spec.accent)
  m.setHighlight({ primary: spec.muscles as MuscleId[], secondary: [] }, true)
  m.setEffort(EFFORT)
  m.setAnatomy(spec.mode ?? 'clay')
  if (spec.mode === 'work') m.setWorkMap(stillWorkRegions(spec))
  m.tick(0) // the muscle lengths of this pose (no fades: the highlight is already set)

  // camera, lights, floor, shadow
  camera.fov = cam.fovDeg
  camera.aspect = 1
  camera.near = STILL_NEAR
  camera.far = STILL_FAR
  camera.up.set(0, 1, 0)
  camera.position.set(...cam.eye)
  camera.lookAt(...cam.target)
  camera.updateProjectionMatrix()
  camera.updateMatrixWorld()
  placeLights(g, fr.light)
  g.floor.position.set(fr.floor[0], -0.004, fr.floor[2])
  g.floor.scale.setScalar(fr.radius)
  g.floor.visible = spec.floorDisc !== false
  g.shadow.place(fr.floor, fr.radius * 2)
  scene.updateMatrixWorld(true)
  g.shadow.render(renderer, scene)
  // what hides the figure is outlined (GhostPass), not drawn; never what the hands hold, and a pad
  // the body rests on only when it hides a lot of the figure (still/held)
  const parts = partsOf(set)
  const solid = solidParts(clip, e, parts)
  const candidates = parts.filter((p) => !p.cable && !solid.held.has(p.mesh)).map((p) => p.mesh)
  const probe = g.probe.find(renderer, camera, m.object3d, e.solved.joints.thorax, set.group, candidates, solid.resting)
  const ghosts = outlined(probe.found, probe.figure, solid)

  const px = imagePixels(spec.size, spec.dpr)
  renderer.setSize(px, px, false)
  renderer.setRenderTarget(null)
  const layers = ghosts.map((m) => m.layers.mask)
  try {
    for (const m of ghosts) m.layers.set(GHOST_LAYER)
    renderer.clear()
    renderer.render(scene, camera)
    if (ghosts.length) g.ghost.render(renderer, scene, camera, px, dprBucket(spec.dpr), [g.floor, g.shadow.group])
  } finally {
    ghosts.forEach((m, i) => (m.layers.mask = layers[i]))
  }
  if (g.lost || renderer.getContext().isContextLost()) throw new Error('WebGL context lost while rendering a still')
  const blob = await toBlob(g.canvas)
  return { url: URL.createObjectURL(blob), pixels: px, bytes: blob.size }
}

/* ───────────────────────── queue + cache ───────────────────────── */

const cache = new StillCache<StillImage>((img) => URL.revokeObjectURL(img.url))
const pending = new Map<string, Promise<StillImage>>()
let chain: Promise<unknown> = Promise.resolve()
let queued = 0
let idleTimer: ReturnType<typeof setTimeout> | undefined

function scheduleIdle() {
  if (idleTimer) clearTimeout(idleTimer)
  idleTimer = setTimeout(() => {
    idleTimer = undefined
    if (queued === 0) disposeStillRenderer()
  }, IDLE_MS)
}

function enqueue(key: string, spec: ImageSpec): Promise<StillImage> {
  queued++
  if (idleTimer) {
    clearTimeout(idleTimer)
    idleTimer = undefined
  }
  const run = async (): Promise<StillImage> => {
    try {
      const entry = cache.get(key)
      if (!entry || entry.refs === 0) {
        // every holder let go before its turn
        cache.delete(key)
        throw new StillCancelled()
      }
      let img: StillImage
      try {
        img = await renderImage(spec)
      } catch (err) {
        cache.delete(key)
        throw err
      }
      if (!cache.get(key)) {
        URL.revokeObjectURL(img.url)
        throw new StillCancelled()
      }
      cache.fulfil(key, img, img.bytes)
      return img
    } finally {
      pending.delete(key)
      queued--
      if (queued === 0) scheduleIdle()
    }
  }
  const p = chain.then(run, run)
  chain = p.catch(() => undefined)
  return p
}

/**
 * Take the image for `spec`: from the cache, or queued for rendering. `release()` when it is no
 * longer shown (the URL stays valid until then).
 */
export function acquireStill(spec: ImageSpec): StillHandle {
  const key = imageKey(spec)
  const entry = cache.acquire(key)
  let promise: Promise<StillImage>
  if (entry.value) promise = Promise.resolve(entry.value)
  else {
    let p = pending.get(key)
    if (!p) {
      p = enqueue(key, spec)
      pending.set(key, p)
    }
    promise = p
  }
  let released = false
  return {
    key,
    promise,
    release() {
      if (released) return
      released = true
      cache.release(key)
    },
  }
}

/** Test / dev hook: how many images are cached and whether the renderer exists. */
export function stillStats() {
  return { cached: cache.size, renderer: gl !== null, queued }
}
