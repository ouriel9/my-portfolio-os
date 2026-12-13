/**
 * The mannequin geometry for the app's views, with the anatomy bake off the main thread (V3-SPEC §8.6:
 * "Bake ≤ 200 ms", request "Anatomy bake: over the 200 ms budget" in docs/v3-requests/ana.md, option b).
 *
 * The first call builds the clay geometry (the v2 mesh: patch relief, empty slot attributes) and returns
 * it at once, so the first frame draws clay; the bake runs in a Web Worker (`./bake.worker.ts`) on the
 * clay's layout. When it posts back, the main thread copies the arrays in (a few ms), and over
 * `REVEAL_MS` the belly relief grows in and the Muscles / Work map colours fade in (`anatomyReveal`,
 * the shader's `uAnatFade`); at once under reduced motion or in a hidden tab. Same mesh, same size: no
 * layout shift, no flash.
 *
 * Without workers (node, tests) the geometry is baked in place (`buildMannequinGeometry`). If the worker
 * fails, the bake runs here after the first frame, and `anatomyBakeStats().workerError` says why.
 */
import type * as THREE from 'three'
import {
  type AnatomyBakeStats,
  type BakeResult,
  applyBakedShape,
  bakeAnatomy,
  buildMannequinGeometry,
  clayBuildMs,
  clayMannequinGeometry,
  clayShapeOf,
  clearMannequinGeometryCache,
  amendAnatomyBakeStats,
  isMannequinBaked,
  landAnatomyBake,
} from './body'

/** How long the relief and the colours take to come in when the bake lands (ms). */
export const REVEAL_MS = 450

type Listener = () => void
const listeners = new Set<Listener>()
let reveal = 0
let started = false
let resolveReady: () => void = () => {}
let ready = new Promise<void>((r) => (resolveReady = r))
let clayStart = 0

const now = () => (typeof performance !== 'undefined' ? performance.now() : Date.now())

function emit() {
  for (const fn of [...listeners]) fn()
}

function finish() {
  reveal = 1
  resolveReady()
  emit()
}

/** Workers are used in a browser that has them; node and jsdom bake in place. */
function workersAvailable(): boolean {
  return typeof window !== 'undefined' && typeof Worker !== 'undefined'
}

function instantReveal(): boolean {
  if (typeof requestAnimationFrame === 'undefined') return true
  if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return true
  return typeof matchMedia !== 'undefined' && matchMedia('(prefers-reduced-motion: reduce)').matches
}

/**
 * The shared mannequin geometry: clay until the worker's bake lands, then baked (the same object).
 * Starts the bake the first time.
 */
export function mannequinGeometry(): THREE.BufferGeometry {
  if (!workersAvailable()) {
    const g = buildMannequinGeometry()
    if (reveal < 1) finish()
    return g
  }
  const t0 = now()
  const c = clayMannequinGeometry()
  if (c.baked) {
    if (reveal < 1) finish()
    return c.geometry
  }
  if (!started) {
    started = true
    clayStart = t0
    startWorker(c.layout)
  }
  return c.geometry
}

function startWorker(layout: ReturnType<typeof clayMannequinGeometry>['layout']) {
  let worker: Worker
  try {
    worker = new Worker(new URL('./bake.worker.ts', import.meta.url), { type: 'module' })
  } catch (err) {
    bakeHere(err)
    return
  }
  let done = false
  worker.onmessage = (e: MessageEvent<{ ok: true; result: BakeResult } | { ok: false; error: string }>) => {
    if (done) return
    done = true
    worker.terminate()
    if (e.data.ok) land(e.data.result, { worker: true })
    else bakeHere(e.data.error)
  }
  worker.onerror = (e) => {
    e.preventDefault()
    if (done) return
    done = true
    worker.terminate()
    bakeHere(e.message || 'worker error')
  }
  // the index is copied: the clay keeps its own for a bake in place
  const index = layout.index.slice()
  worker.postMessage({ layout: { ...layout, index } }, [index.buffer])
}

/** The worker failed: bake on this thread, after the first frame has drawn. */
function bakeHere(err: unknown) {
  setTimeout(() => {
    if (isMannequinBaked()) return finish()
    const c = clayMannequinGeometry()
    land(bakeAnatomy(c.layout), { worker: false, workerError: err instanceof Error ? err.message : String(err) })
  }, 0)
}

function land(result: BakeResult, extra: Partial<AnatomyBakeStats>) {
  if (isMannequinBaked()) return finish()
  const t0 = now()
  const clay = clayShapeOf(result.parts)
  landAnatomyBake(result)
  amendAnatomyBakeStats({ ...extra, clayMs: clayBuildMs(), applyMs: now() - t0, landedMs: now() - clayStart })
  if (instantReveal()) {
    applyBakedShape(result.parts)
    return finish()
  }
  const start = now()
  let raf = 0
  // animation frames stop in a hidden tab: end the reveal anyway
  const guard = setTimeout(() => {
    if (reveal >= 1) return
    cancelAnimationFrame(raf)
    applyBakedShape(result.parts)
    finish()
  }, REVEAL_MS + 250)
  const step = () => {
    const k = Math.min(1, (now() - start) / REVEAL_MS)
    if (k >= 1) {
      clearTimeout(guard)
      applyBakedShape(result.parts)
      return finish()
    }
    const e = k * k * (3 - 2 * k)
    applyBakedShape(result.parts, e, clay)
    reveal = e
    emit()
    raf = requestAnimationFrame(step)
  }
  step()
}

/**
 * 0 until the bake lands, then up to 1 over the reveal; 1 once the geometry is baked and shown in full
 * (the views' `uAnatFade`).
 */
export const anatomyReveal = (): number => reveal

/** Resolves once the geometry is baked and the reveal is over (stills, the dev harness). Starts the bake. */
export function anatomyReady(): Promise<void> {
  mannequinGeometry()
  return ready
}

/** Called when the bake lands and on every reveal step (views request a frame). Returns the unsubscribe. */
export function onAnatomyBake(fn: Listener): () => void {
  listeners.add(fn)
  return () => listeners.delete(fn)
}

/** Tests: forget the geometry and the bake so the next `mannequinGeometry()` starts over. */
export function resetAnatomyBake(): void {
  clearMannequinGeometryCache()
  reveal = 0
  started = false
  ready = new Promise<void>((r) => (resolveReady = r))
}
