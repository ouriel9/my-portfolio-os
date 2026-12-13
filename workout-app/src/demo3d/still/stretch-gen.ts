/**
 * Browser side of the stretch-still generator (scripts/stretch-stills.mjs opens
 * scripts/stretch-stills.html, which runs `run()`). Dev tool only: never imported by the app.
 *
 * For every stretch still (clips/stretch) and side it registers the still clip, renders each
 * frame with the pose-still engine (the same staging, camera framing and clay as the v2 stills),
 * tints the stretched muscles of the stretched side (V3-SPEC §9.7) and re-encodes the image as a
 * small WebP. Motion arrows are projected with the still's own camera into image units and drawn
 * by the app in theme colours (still/stretchStills.ts), so they are never baked into the image.
 *
 * The tint: in the anatomy layer's Work-map style (one side's regions at level 3, in the stretch
 * hue) when the layer draws every stretched muscle that is not deep; otherwise clay with the
 * muscles tinted (both sides: the clay highlight has no side).
 *
 * Query: ?only=<slug,…>&size=<css px>&dpr=<n>&q=<webp quality 0..1>&review=1 (show the stills on
 * dark and light surfaces at phone size). Sets window.__stretchStills (the results) and
 * window.__demoReady.
 */
import type { MuscleId } from '@/core/types'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { regionsOfMuscle, type RegionId } from '@/data/anatomy/regions'
import type { DisplayRegion } from '@/data/anatomy/display'
import { clipBounds } from '../clips/evaluate'
import { getClip, registerClip } from '../clips/registry'
import { STRETCH_STILLS, framePhase, leftFrames, sidesOf, sideFrames, stillClip, stillClipId, type AnyStillDef } from '../clips/stretch'
import type { StillFrame, StillSide, Stretched } from '../clips/stretch/types'
import type { JointId, SolvedPose } from '../rig/pose'
import { solvePose } from '../rig/pose'
import type { V3 } from '../rig/math'
import { forEachVertex } from '../rig/skin-probe'
import { type ImageSpec, STILL_BODY } from './cache'
import { type StillCamera, project, stillCamera } from './camera'
import { acquireStill } from './engine'
import { STRETCH_TINT } from './stretchTint'

const DRAWN = new Set<string>(MUSCLE_DEFS.flatMap((d) => d.regions.map((r) => r.id)))

export interface GeneratedStill {
  slug: string
  item: number
  side: StillSide
  frame: number
  frames: number
  mode: 'work' | 'clay'
  /** Image as a data: URL (WebP). */
  data: string
  bytes: number
  pixels: number
  /** Arrows in image units (x, y in 0..1, y down). */
  arrows: Array<{ points: Array<[number, number]>; both: boolean }>
  /** Tinted regions (work) or muscles (clay). */
  tinted: string[]
}

declare global {
  interface Window {
    __stretchStills?: GeneratedStill[]
    __stretchErrors?: string[]
    __demoReady?: boolean
  }
}

/** The figure's side a stretched entry tints on a still of `side`. */
function sideOfTint(st: Stretched['side'], side: StillSide): 'l' | 'r' | 'both' {
  if (st === 'l' || st === 'r') return side === 'r' ? (st === 'l' ? 'r' : 'l') : st
  if (side === 'x' || st === 'both') return 'both'
  return st === 'same' ? side : side === 'l' ? 'r' : 'l'
}

/** The regions a stretched entry tints for a side, and whether the anatomy layer draws them all. */
export function tintFor(def: AnyStillDef, side: StillSide): { regions: DisplayRegion[]; muscles: MuscleId[]; drawable: boolean; claySide: 'l' | 'r' | null } {
  const regions: DisplayRegion[] = []
  let drawable = true
  for (const st of def.stretched) {
    const ids = (st.regions ?? regionsOfMuscle(st.muscle)) as RegionId[]
    const drawn = ids.filter((id) => DRAWN.has(id))
    if (!drawn.length && !st.deepOnly) drawable = false
    const s = sideOfTint(st.side, side)
    for (const region of drawn) {
      regions.push({ region, side: s, level: 3, hatched: false, reasoningSplit: false, stabiliser: false, deep: false, evidence: null, contested: false })
    }
  }
  const clayed = def.stretched.filter((s) => !s.deepOnly)
  const sides = new Set(clayed.map((st) => sideOfTint(st.side, side)))
  // the clay highlight has no side: one side's tint is cut out of a tinted render (see `oneSide`)
  const claySide = sides.size === 1 && !sides.has('both') ? ([...sides][0] as 'l' | 'r') : null
  return { regions, muscles: [...new Set(clayed.map((s) => s.muscle))], drawable, claySide }
}

/** The box a close still frames: the named joints of every frame (names swapped for the right side), padded. */
function closeBox(def: AnyStillDef, side: StillSide, frames: readonly StillFrame[]): ImageSpec['frameBox'] {
  if (!def.closeOn) return undefined
  const min: [number, number, number] = [Infinity, Infinity, Infinity]
  const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
  const pad = 0.1
  for (const fr of frames) {
    const s = solvePose(fr.pose)
    for (const j of def.closeOn) {
      const name = (side === 'r' && /^[lr][A-Z]/.test(j) ? `${j[0] === 'l' ? 'r' : 'l'}${j.slice(1)}` : j) as JointId
      const p = s.joints[name]
      for (let i = 0; i < 3; i++) {
        min[i] = Math.min(min[i], p[i] - pad)
        max[i] = Math.max(max[i], p[i] + pad)
      }
    }
  }
  return { min, max }
}

async function pixelsOf(url: string, px: number): Promise<ImageData> {
  const img = new Image()
  img.src = url
  await img.decode()
  const c = document.createElement('canvas')
  c.width = c.height = px
  const g = c.getContext('2d', { willReadFrequently: true })!
  g.drawImage(img, 0, 0, px, px)
  return g.getImageData(0, 0, px, px)
}

/**
 * The tinted render with the tint kept on one side of the figure only: every pixel is labelled by
 * the nearest skinned vertex in front (a splatted depth buffer of the skin, the label being the
 * vertex's side in the bind pose), and pixels of the other side come from the untinted render.
 */
async function oneSide(tinted: string, plain: string, px: number, keep: 'l' | 'r', solved: SolvedPose, cam: StillCamera): Promise<string> {
  const a = await pixelsOf(tinted, px)
  const b = await pixelsOf(plain, px)
  const depth = new Float32Array(px * px).fill(Infinity)
  const label = new Int8Array(px * px)
  const r = Math.max(2, Math.round(px / 220))
  forEachVertex(solved, undefined, (x, y, z, _bone, restX) => {
    const p = project(cam, [x, y, z])
    const cx = Math.round(p.x * px)
    const cy = Math.round(p.y * px)
    const lab = restX > 0.004 ? 1 : restX < -0.004 ? -1 : 0
    for (let dy = -r; dy <= r; dy++) {
      const yy = cy + dy
      if (yy < 0 || yy >= px) continue
      for (let dx = -r; dx <= r; dx++) {
        const xx = cx + dx
        if (xx < 0 || xx >= px) continue
        const k = yy * px + xx
        if (p.depth < depth[k]) {
          depth[k] = p.depth
          label[k] = lab
        }
      }
    }
  })
  const want = keep === 'l' ? 1 : -1
  const out = new ImageData(px, px)
  for (let k = 0; k < px * px; k++) {
    const src = label[k] === want ? a : b
    out.data[k * 4] = src.data[k * 4]
    out.data[k * 4 + 1] = src.data[k * 4 + 1]
    out.data[k * 4 + 2] = src.data[k * 4 + 2]
    out.data[k * 4 + 3] = src.data[k * 4 + 3]
  }
  const c = document.createElement('canvas')
  c.width = c.height = px
  c.getContext('2d')!.putImageData(out, 0, 0)
  return c.toDataURL('image/png')
}

/** Alpha quantisation step (?alpha=): 4 keeps the shadow's gradient free of visible bands. */
let ALPHA_STEP = 4

async function reencode(url: string, px: number, quality: number): Promise<{ data: string; bytes: number }> {
  const img = new Image()
  img.src = url
  await img.decode()
  const c = document.createElement('canvas')
  c.width = c.height = px
  const g = c.getContext('2d', { willReadFrequently: true })!
  g.drawImage(img, 0, 0, px, px)
  // the alpha plane is stored losslessly: the soft floor disc and shadow cost most of the file.
  // Quantise it (ALPHA_STEP), drop the faintest haze and clear the colour where nothing shows.
  const d = g.getImageData(0, 0, px, px)
  const a = d.data
  for (let k = 0; k < a.length; k += 4) {
    let al = a[k + 3]
    al = al < 3 ? 0 : al > 251 ? 255 : Math.round(al / ALPHA_STEP) * ALPHA_STEP
    a[k + 3] = al
    if (al === 0) a[k] = a[k + 1] = a[k + 2] = 0
  }
  g.putImageData(d, 0, 0)
  const blob = await new Promise<Blob>((res, rej) => c.toBlob((b) => (b ? res(b) : rej(new Error('encode failed'))), 'image/webp', quality))
  const data = await new Promise<string>((res) => {
    const r = new FileReader()
    r.onload = () => res(r.result as string)
    r.readAsDataURL(blob)
  })
  return { data, bytes: blob.size }
}

export async function run(): Promise<void> {
  const q = new URLSearchParams(location.search)
  const only = q.get('only')?.split(',').filter(Boolean)
  const size = Number(q.get('size') ?? 320)
  const dpr = Number(q.get('dpr') ?? 2)
  const quality = Number(q.get('q') ?? 0.82)
  ALPHA_STEP = Number(q.get('alpha') ?? 4)
  const defs = STRETCH_STILLS.filter((d) => !only || only.includes(d.slug))
  const out: GeneratedStill[] = []
  const errors: string[] = []
  for (const def of defs) {
    for (const side of sidesOf(def)) {
      try {
        const clip = stillClip(def, side)
        if (!getClip(clip.id)) registerClip(clip)
        const frames = sideFrames(def, side)
        const n = leftFrames(def).length
        const tint = tintFor(def, side)
        const mode = tint.drawable && tint.regions.length ? 'work' : 'clay'
        const frameBox = closeBox(def, side, frames)
        const figure = frameBox ? { min: [...frameBox.min] as V3, max: [...frameBox.max] as V3 } : clipBounds(clip, 8, false)
        const cam = stillCamera(clip.camera, figure, 'three-quarter')
        for (let k = 0; k < n; k++) {
          const spec: ImageSpec = {
            clipId: stillClipId(def, side),
            phase: framePhase(k, n),
            view: 'three-quarter',
            muscles: mode === 'clay' ? tint.muscles : [],
            body: STILL_BODY,
            accent: STRETCH_TINT,
            size,
            dpr,
            mode,
            regions: mode === 'work' ? tint.regions : undefined,
            frameBox,
            floorDisc: false,
          }
          const h = acquireStill(spec)
          const img = await h.promise
          let url = img.url
          let plain: ReturnType<typeof acquireStill> | null = null
          if (mode === 'clay' && tint.claySide && tint.muscles.length) {
            plain = acquireStill({ ...spec, muscles: [] })
            const p = await plain.promise
            url = await oneSide(img.url, p.url, img.pixels, tint.claySide, solvePose(frames[k].pose), cam)
          }
          const enc = await reencode(url, img.pixels, quality)
          h.release()
          plain?.release()
          const arrows = (frames[k].arrows ?? []).map((a) => ({
            points: a.path.map((p) => {
              const pr = project(cam, p)
              return [Math.round(pr.x * 1000) / 1000, Math.round(pr.y * 1000) / 1000] as [number, number]
            }),
            both: !!a.both,
          }))
          out.push({
            slug: def.slug,
            item: def.item,
            side,
            frame: k,
            frames: n,
            mode,
            data: enc.data,
            bytes: enc.bytes,
            pixels: img.pixels,
            arrows,
            tinted: mode === 'work' ? tint.regions.map((r) => `${r.region}:${r.side}`) : tint.muscles.map((m) => `${m}:${tint.claySide ?? 'both'}`),
          })
        }
      } catch (e) {
        errors.push(`${def.slug} ${side}: ${(e as Error).stack ?? e}`)
      }
    }
  }
  window.__stretchStills = out
  window.__stretchErrors = errors
  if (q.get('review') === '1') review(out, size)
  window.__demoReady = true
}

/** The review sheet: every still at its CSS size on a dark and a light surface, arrows drawn. */
function review(stills: GeneratedStill[], size: number) {
  const root = document.getElementById('root')!
  root.innerHTML = ''
  for (const [bg, ink] of [
    ['#252020', '#f0eeea'],
    ['#ffffff', '#1c1716'],
  ]) {
    const sec = document.createElement('section')
    sec.style.cssText = `background:${bg};color:${ink};padding:12px;display:flex;flex-wrap:wrap;gap:10px`
    for (const s of stills) {
      const fig = document.createElement('figure')
      fig.style.cssText = `margin:0;width:${size}px`
      const box = document.createElement('div')
      box.style.cssText = `position:relative;width:${size}px;height:${size}px;border-radius:12px;background:color-mix(in oklab, ${ink} 10%, transparent);overflow:hidden`
      const img = document.createElement('img')
      img.src = s.data
      img.style.cssText = 'position:absolute;inset:0;width:100%;height:100%'
      box.appendChild(img)
      if (s.arrows.length) box.insertAdjacentHTML('beforeend', arrowSvg(s.arrows, size, ink, bg))
      fig.appendChild(box)
      const cap = document.createElement('figcaption')
      cap.style.cssText = 'font:11px ui-monospace,monospace;margin-top:4px'
      cap.textContent = `${s.item} ${s.slug} ${s.side} ${s.frame + 1}/${s.frames} · ${s.mode} · ${(s.bytes / 1024).toFixed(1)} KB`
      fig.appendChild(cap)
      sec.appendChild(fig)
    }
    root.appendChild(sec)
  }
}

function arrowSvg(arrows: GeneratedStill['arrows'], S: number, ink: string, halo: string): string {
  const paths = arrows
    .map((a) => {
      const pts = a.points.map(([x, y]) => [x * S, y * S])
      const d = pts.map((p, i) => `${i ? 'L' : 'M'}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join('')
      const head = (p: number[], q: number[]) => {
        const dx = p[0] - q[0]
        const dy = p[1] - q[1]
        const l = Math.hypot(dx, dy) || 1
        const ux = dx / l
        const uy = dy / l
        const s = 9
        return `M${(p[0] - ux * s - uy * s * 0.6).toFixed(1)},${(p[1] - uy * s + ux * s * 0.6).toFixed(1)}L${p[0].toFixed(1)},${p[1].toFixed(1)}L${(p[0] - ux * s + uy * s * 0.6).toFixed(1)},${(p[1] - uy * s - ux * s * 0.6).toFixed(1)}`
      }
      const n = pts.length
      let h = head(pts[n - 1], pts[n - 2])
      if (a.both) h += head(pts[0], pts[1])
      return `<path d="${d}${h}" fill="none" stroke="${halo}" stroke-width="6" stroke-linecap="round" stroke-linejoin="round"/><path d="${d}${h}" fill="none" stroke="${ink}" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/>`
    })
    .join('')
  return `<svg viewBox="0 0 ${S} ${S}" style="position:absolute;inset:0" aria-hidden="true">${paths}</svg>`
}
