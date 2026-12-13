/**
 * Cache keys and the image cache of the pose stills (pure, no DOM / three.js: the object-URL
 * revoke is injected, so the LRU is unit-tested in node).
 *
 * An image depends on the clip, the phase, the view, the tinted muscles and their colour, the
 * anatomy mode, and the pixel size; joint rings, arcs, levels and arrows are SVG on top, so they never cost a
 * render. Size is bucketed (40 px steps) and the device pixel ratio rounded to 1 / 1.5 / 2, so
 * neighbouring sizes share one image.
 */
import { MUSCLES } from '@/core/types'
import type { DisplayRegion } from '@/data/anatomy/display'

export interface ImageSpec {
  clipId: string
  /** Normalised clip time; wrapped into [0, 1). */
  phase: number
  view: string
  /** Muscle ids to tint (sorted, de-duplicated by `imageKey`). */
  muscles: readonly string[]
  /** Resolved colours (#rrggbb). The accent only matters when muscles are tinted. */
  body: string
  accent: string
  /** CSS px of the box and the device pixel ratio. */
  size: number
  dpr: number
  /** The figure's look (V3-SPEC §8.1): clay (default), muscles or the clip's work map. */
  mode?: 'clay' | 'muscles' | 'work'
  /**
   * Work map to paint instead of the clip's own (mode 'work' only), e.g. one side's stretched
   * muscles in a stretch still (V3-SPEC §9.7). `regionsKey` names it in the cache key.
   */
  regions?: readonly DisplayRegion[]
  regionsKey?: string
  /**
   * Frame this box instead of the whole figure (a close still: the wrist stretches). World axes,
   * metres. The floor disc and the lights stay those of the whole figure.
   */
  frameBox?: { min: readonly [number, number, number]; max: readonly [number, number, number] }
  /**
   * Frame the figure's joints over the whole loop as tightly as the image allows (camera.tightCamera)
   * instead of the loose bounds box: the exercise loops, where the figure is small. Ignored with `frameBox`.
   */
  tight?: boolean
  /** false: no floor disc, only the contact shadow (smaller images with an alpha plane). Default true. */
  floorDisc?: boolean
}

/** The viewer's clay and default accent (rig/mannequin-view DEFAULT_BODY_COLOR / DEFAULT_ACCENT,
 *  repeated here so the page chunk never imports three.js; a test keeps them equal). */
export const STILL_BODY = '#d8cec3'
export const STILL_ACCENT = '#FF6A2B'

const MUSCLE_SET = new Set<string>(MUSCLES)

/** Muscle ids among highlight names (tinted in the image); the rest are rings drawn on top. */
export function splitHighlight(highlight: readonly string[] | undefined): { muscles: string[]; targets: string[] } {
  const muscles: string[] = []
  const targets: string[] = []
  for (const h of highlight ?? []) (MUSCLE_SET.has(h) ? muscles : targets).push(h)
  return { muscles, targets }
}

export const SIZE_STEP = 40
export const MIN_SIZE = 80
export const MAX_SIZE = 480

/** The CSS size an image is rendered for: the next 40 px step up (80–480). */
export const sizeBucket = (size: number) =>
  Math.min(MAX_SIZE, Math.max(MIN_SIZE, Math.ceil((Number.isFinite(size) ? size : 240) / SIZE_STEP) * SIZE_STEP))

/** Device pixel ratio, rounded to halves and capped at 2. */
export const dprBucket = (dpr: number) => Math.min(2, Math.max(1, Math.round((Number.isFinite(dpr) ? dpr : 1) * 2) / 2))

/** Pixel width (= height) of the rendered image. */
export const imagePixels = (size: number, dpr: number) => Math.round(sizeBucket(size) * dprBucket(dpr))

export const wrapPhase = (t: number) => (Number.isFinite(t) ? ((t % 1) + 1) % 1 : 0)

export function imageKey(s: ImageSpec): string {
  const muscles = [...new Set(s.muscles)].sort()
  const tint = muscles.length ? `${muscles.join(',')}@${s.accent.toLowerCase()}` : '-'
  const parts: (string | number)[] = [s.clipId, wrapPhase(s.phase).toFixed(3), s.view, s.body.toLowerCase(), tint, imagePixels(s.size, s.dpr)]
  // clay keys stay as they were; the other looks are separate images
  if (s.mode && s.mode !== 'clay') parts.push(`m:${s.mode}`)
  if (s.floorDisc === false) parts.push('nodisc')
  if (s.tight && !s.frameBox) parts.push('tight')
  if (s.frameBox) parts.push(`f:${[...s.frameBox.min, ...s.frameBox.max].map((v) => v.toFixed(3)).join(',')}`)
  if (s.mode === 'work' && s.regions) parts.push(`r:${s.regionsKey ?? s.regions.map((r) => `${r.region}/${r.side}/${r.level}`).join(',')}`)
  return parts.join('|')
}

/* ───────────────────────── LRU with reference counts ───────────────────────── */

export interface CacheEntry<V> {
  key: string
  refs: number
  /** Set once rendered. */
  value?: V
  bytes: number
  used: number
}

/**
 * Entries that are referenced (`refs > 0`) or still pending are never evicted. When a finished,
 * unreferenced entry pushes the cache past `maxEntries` or `maxBytes`, the least recently used
 * such entries are dropped and `onEvict` is called (the engine revokes the object URL there).
 */
export class StillCache<V> {
  private map = new Map<string, CacheEntry<V>>()
  private clock = 0

  constructor(
    private readonly onEvict: (value: V, key: string) => void,
    readonly maxEntries = 32,
    readonly maxBytes = 24 * 1024 * 1024,
  ) {}

  get size() {
    return this.map.size
  }

  get(key: string): CacheEntry<V> | undefined {
    return this.map.get(key)
  }

  /** Take a reference (creating a pending entry). */
  acquire(key: string): CacheEntry<V> {
    let e = this.map.get(key)
    if (!e) {
      e = { key, refs: 0, bytes: 0, used: 0 }
      this.map.set(key, e)
    }
    e.refs++
    e.used = ++this.clock
    return e
  }

  /** Drop a reference; finished entries without references become evictable. */
  release(key: string): void {
    const e = this.map.get(key)
    if (!e) return
    e.refs = Math.max(0, e.refs - 1)
    e.used = ++this.clock
    this.trim()
  }

  /** Store the rendered value of a (pending) entry. */
  fulfil(key: string, value: V, bytes: number): void {
    const e = this.map.get(key)
    if (!e) return
    e.value = value
    e.bytes = bytes
    this.trim()
  }

  /** Forget an entry (failed or cancelled render); evicts its value if it had one. */
  delete(key: string): void {
    const e = this.map.get(key)
    if (!e) return
    this.map.delete(key)
    if (e.value !== undefined) this.onEvict(e.value, key)
  }

  /** Drop every unreferenced finished entry (e.g. when the renderer is torn down). */
  clearUnused(): void {
    for (const e of [...this.map.values()]) if (e.refs === 0 && e.value !== undefined) this.delete(e.key)
  }

  private trim() {
    let bytes = 0
    for (const e of this.map.values()) bytes += e.bytes
    if (this.map.size <= this.maxEntries && bytes <= this.maxBytes) return
    const evictable = [...this.map.values()].filter((e) => e.refs === 0 && e.value !== undefined).sort((a, b) => a.used - b.used)
    for (const e of evictable) {
      if (this.map.size <= this.maxEntries && bytes <= this.maxBytes) break
      bytes -= e.bytes
      this.delete(e.key)
    }
  }
}
