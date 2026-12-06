/**
 * The pose stills' renderer (lazy chunk: PoseStill imports it with `import()`, so three.js and
 * the clips never reach the page chunk).
 *
 * ONE offscreen WebGL renderer for the whole app, created on the first still and torn down
 * (context released) after IDLE_MS without work. A still is the 3D viewer's picture frozen at
 * `phase`: the same studio staging as scene/Stage (hemisphere + camera-relative key / rim / fill,
 * the Lightformer environment, the floor disc, the soft contact shadow of scene/SoftShadow), the
 * viewer's camera presets framed on the figure (still/camera), the same equipment fades (scene/occlusion, decided over the loop
 * for that view). It is encoded to an image (WebP, PNG where WebP encoding is missing), handed
 * out as an object URL, and cached by `imageKey` with reference counts (still/cache).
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
import type { V3 } from '../rig/math'
import { boundsCenter } from '../scene/fit'
import { type LiveProp, type Occluder, blocksView, collectOccluders, loopOcclusion, occlusionAims } from '../scene/occlusion'
import { type ImageSpec, StillCache, imageKey, imagePixels, wrapPhase } from './cache'
import { STILL_FAR, STILL_NEAR, stillCamera } from './camera'
import { buildOverlays, type StillShape } from './overlay'

/** Tear the renderer down after this long without a request. */
export const IDLE_MS = 15_000
/** Clips whose equipment views stay built. */
const PROP_SETS = 2
/** Opacity of equipment that hides the figure (as the viewer). */
const FADED = 0.22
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

/* ───────────────────────── the renderer ───────────────────────── */

interface PropSetView {
  group: THREE.Group
  live: LiveProp[]
  occluders: Occluder[]
  /** Occluder fades per view (decided over the loop). */
  blocked: Map<string, boolean[]>
  /** Every other mesh, for the still-only fades (built on first use). */
  parts?: PartFade[]
}

/** A mesh that fades on its own (its own material copies, so the rest of the prop stays solid). */
interface PartFade {
  probe: Occluder
  mesh: THREE.Mesh
  solid: THREE.Material | THREE.Material[]
  faded?: THREE.Material | THREE.Material[]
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
  const mannequin = new MannequinView()
  scene.add(mannequin.object3d)

  const camera = new THREE.PerspectiveCamera(30, 1, STILL_NEAR, STILL_FAR)
  const g: Gl = { canvas, renderer, scene, camera, key, rim, fill, env, floor, alpha, shadow, mannequin, sets: new Map(), current: null, lost: false }
  canvas.addEventListener('webglcontextlost', () => {
    g.lost = true
  })
  return g
}

function disposeSet(set: PropSetView) {
  for (const f of set.parts ?? []) {
    f.mesh.material = f.solid
    if (f.faded) for (const m of Array.isArray(f.faded) ? f.faded : [f.faded]) m.dispose()
  }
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
  g.floor.geometry.dispose()
  g.floor.material.dispose()
  g.alpha.dispose()
  g.env.dispose()
  g.renderer.dispose()
  g.renderer.forceContextLoss()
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
    set = { group, live, occluders: collectOccluders(live), blocked: new Map() }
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

function setFade(o: Occluder, goal: number) {
  o.opacity = goal
  for (const mat of o.materials) {
    const base = (mat.userData.baseOpacity as number | undefined) ?? (mat.userData.baseOpacity = mat.opacity)
    mat.opacity = base * goal
    const tr = goal < 0.999 || base < 1
    if (mat.transparent !== tr) {
      mat.transparent = tr
      mat.needsUpdate = true
    }
  }
}

/**
 * Still-only fades: a still cannot be orbited, so any other part of the equipment that sits
 * between the camera and the figure in THIS frame (a crossover's top beam seen from above, a
 * machine arm in front of the chest) fades too, mesh by mesh. Parts within 25 cm of a joint are
 * never faded (scene/occlusion `blocksView`), so handles, pads and seats in contact stay solid.
 */
function fadeBlockingParts(set: PropSetView, eye: THREE.Vector3, e: EvaluatedFrame) {
  if (!set.parts) {
    const inOccluder = new Set<THREE.Object3D>()
    for (const o of set.occluders) o.object.traverse((c) => inOccluder.add(c))
    set.parts = []
    set.group.traverse((c) => {
      const mesh = c as THREE.Mesh
      if (!mesh.isMesh || inOccluder.has(mesh)) return
      set.parts!.push({ probe: { object: mesh, opacity: 1, box: new THREE.Box3(), materials: [] }, mesh, solid: mesh.material })
    })
  }
  const aims = occlusionAims(e.solved.joints)
  for (const f of set.parts) {
    const block = f.mesh.visible && blocksView(f.probe, eye, aims)
    if (block && !f.faded) {
      const fade = (m: THREE.Material) => {
        const c = m.clone()
        c.transparent = true
        c.opacity = m.opacity * FADED
        return c
      }
      f.faded = Array.isArray(f.solid) ? f.solid.map(fade) : fade(f.solid)
    }
    f.mesh.material = block ? f.faded! : f.solid
  }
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

async function renderImage(spec: ImageSpec): Promise<StillImage> {
  const clip = clipOrThrow(spec.clipId)
  const fr = framingFor(clip)
  const e = evaluate(clip, spec.phase)
  const view = spec.view as PoseView
  const cam = stillCamera(clip.camera, fr.figure, view)
  const g = ensureGl()
  const { renderer, scene, camera } = g

  // equipment in this frame, faded where it hides the figure anywhere in the loop (this view)
  const set = propSetFor(g, clip)
  if (set.occluders.length) {
    let blocked = set.blocked.get(view)
    if (!blocked) {
      blocked = loopOcclusion(clip, set.live, set.occluders, new THREE.Vector3(...cam.eye))
      set.blocked.set(view, blocked)
    }
    set.occluders.forEach((o, i) => setFade(o, blocked[i] ? FADED : 1))
  }
  for (const p of set.live) p.view.update(e.propStates[p.key])
  set.group.updateMatrixWorld(true)
  fadeBlockingParts(set, new THREE.Vector3(...cam.eye), e)

  // the figure
  const m = g.mannequin
  m.setPose(e.solved)
  m.setColors(spec.body, spec.accent)
  m.setHighlight({ primary: spec.muscles as MuscleId[], secondary: [] }, true)
  m.setEffort(EFFORT)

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
  g.shadow.place(fr.floor, fr.radius * 2)
  scene.updateMatrixWorld(true)
  g.shadow.render(renderer, scene)

  const px = imagePixels(spec.size, spec.dpr)
  renderer.setSize(px, px, false)
  renderer.setRenderTarget(null)
  renderer.clear()
  renderer.render(scene, camera)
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
