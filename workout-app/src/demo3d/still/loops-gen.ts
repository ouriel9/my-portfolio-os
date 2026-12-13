/**
 * Browser side of the exercise-loop generator (scripts/exercise-loops.mjs opens
 * scripts/exercise-loops.html, which runs `run()`). Dev tool only: never imported by the app.
 *
 * For every registered lifting clip it renders ONE rep (t in [0, 1)) as `frames` stills with the
 * pose-still engine (the same staging, hero camera and clay as the demo's first look, no muscle
 * tint, no floor disc, a transparent background; framed tightly on the figure's joints over the rep), fits them side by side in one horizontal strip
 * and encodes it as a single WebP. The camera is fixed for the whole loop (it frames the joints of every
 * phase), so the figure keeps its place and scale in every frame. The renderer works at `render` px per cell
 * (supersampling) and the cell is scaled down to `cell` px, which is the largest CSS size the app
 * shows it at, times 2 (dpr 2).
 *
 * Query: ?only=<id,…>&frames=<n>&cell=<px>&render=<px>&q=<webp quality 0..1>&alpha=<step>&review=1
 * Sets window.__loops (the results), window.__loopErrors and window.__demoReady.
 */
import { evaluateClip } from '../clips/evaluate'
import { getClip, listClipIds } from '../clips/registry'
import { STILL_BODY, STILL_ACCENT } from './cache'
import { project, tightCamera } from './camera'
import { acquireStill } from './engine'
import { loopPoints } from './loopFrame'

export interface GeneratedLoop {
  id: string
  frames: number
  cell: number
  /** Strip as a data: URL (WebP). */
  data: string
  bytes: number
  /**
   * Where the figure's joints reach over the whole loop (24 phases, projected with the strip's own
   * camera), as the room left on each side in cell fractions (0..1). A margin under 0.03 on a side is a clip.
   */
  margin: { left: number; right: number; top: number; bottom: number }
}

declare global {
  interface Window {
    __loops?: GeneratedLoop[]
    __loopErrors?: string[]
    __demoReady?: boolean
  }
}

/** Not exercises: the neutral pose the viewer falls back to. */
const SKIP = new Set(['idle-stand'])

async function decode(url: string): Promise<HTMLImageElement> {
  const img = new Image()
  img.src = url
  await img.decode()
  return img
}

/** The room the figure's joints leave on each side of the cell over the loop (see GeneratedLoop.margin). */
function figureMargin(id: string): GeneratedLoop['margin'] {
  const clip = getClip(id)!
  const cam = tightCamera(clip.camera, loopPoints(clip), 'three-quarter')
  let x0 = 1
  let x1 = 0
  let y0 = 1
  let y1 = 0
  for (let i = 0; i < 24; i++) {
    for (const j of Object.values(evaluateClip(clip, i / 24).solved.joints)) {
      const p = project(cam, j)
      x0 = Math.min(x0, p.x)
      x1 = Math.max(x1, p.x)
      y0 = Math.min(y0, p.y)
      y1 = Math.max(y1, p.y)
    }
  }
  const f = (n: number) => Math.round(n * 1000) / 1000
  return { left: f(x0), right: f(1 - x1), top: f(y0), bottom: f(1 - y1) }
}

export async function run(): Promise<void> {
  const q = new URLSearchParams(location.search)
  const only = q.get('only')?.split(',').filter(Boolean)
  const frames = Number(q.get('frames') ?? 10)
  const cell = Number(q.get('cell') ?? 192)
  const render = Number(q.get('render') ?? 480)
  const quality = Number(q.get('q') ?? 0.66)
  const alphaStep = Number(q.get('alpha') ?? 16)
  const ids = listClipIds().filter((id) => !SKIP.has(id) && (!only || only.includes(id)))
  const out: GeneratedLoop[] = []
  const errors: string[] = []
  // the renderer buckets sizes in 40 px steps: ask for `render` px at dpr 2
  const size = render / 2
  for (const id of ids) {
    try {
      const strip = document.createElement('canvas')
      strip.width = cell * frames
      strip.height = cell
      const g = strip.getContext('2d', { willReadFrequently: true })!
      g.imageSmoothingEnabled = true
      g.imageSmoothingQuality = 'high'
      for (let k = 0; k < frames; k++) {
        const h = acquireStill({
          clipId: id,
          phase: k / frames,
          view: 'three-quarter',
          muscles: [],
          body: STILL_BODY,
          accent: STILL_ACCENT,
          size,
          dpr: 2,
          mode: 'clay',
          floorDisc: false,
          tight: true,
        })
        try {
          const img = await h.promise
          if (img.pixels !== render) throw new Error(`rendered ${img.pixels} px, wanted ${render}`)
          g.drawImage(await decode(img.url), k * cell, 0, cell, cell)
        } finally {
          h.release()
        }
      }
      // alpha: quantise (the soft shadow's gradient is what a lossless alpha plane costs), drop the
      // faintest haze, clear the colour where nothing shows. Measure where the figure reaches.
      const d = g.getImageData(0, 0, strip.width, strip.height)
      const a = d.data
      for (let k = 0; k < a.length; k += 4) {
        const al = a[k + 3]
        const v = al < 4 ? 0 : al > 251 ? 255 : Math.round(al / alphaStep) * alphaStep
        a[k + 3] = v
        if (v === 0) a[k] = a[k + 1] = a[k + 2] = 0
      }
      g.putImageData(d, 0, 0)
      const blob = await new Promise<Blob>((res, rej) => strip.toBlob((x) => (x ? res(x) : rej(new Error('encode failed'))), 'image/webp', quality))
      const data = await new Promise<string>((res) => {
        const fr = new FileReader()
        fr.onload = () => res(fr.result as string)
        fr.readAsDataURL(blob)
      })
      out.push({ id, frames, cell, data, bytes: blob.size, margin: figureMargin(id) })
    } catch (e) {
      errors.push(`${id}: ${(e as Error).stack ?? e}`)
    }
  }
  window.__loops = out
  window.__loopErrors = errors
  window.__demoReady = true
}
