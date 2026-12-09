/**
 * The anatomy bake off the main thread (V3-SPEC §8.6; request "Anatomy bake: over the 200 ms budget",
 * option b). Guards: the main thread's first build runs no bake (no sheet, no projection, empty slots)
 * and costs well under the in-place build; the worker's result, landed on the clay geometry, is the
 * in-place bake bit for bit (shape, skin, slots); landing it is a small fraction of the bake.
 *
 * Wall-clock bounds compare two runs in the same process (best of three, interleaved), never an
 * absolute time, so a slow shared runner moves both sides alike.
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import type * as THREE from 'three'
import { type BakeLayout, anatomyBakeStats, bakeAnatomy, buildMannequinGeometry, clayMannequinGeometry, clearMannequinGeometryCache, isMannequinBaked } from './body'
import { anatomyReady, anatomyReveal, mannequinGeometry, resetAnatomyBake } from './anatomyBake'

const ATTRS = ['position', 'normal', 'color', 'skinIndex', 'skinWeight', 'aMusIdx', 'aMusW', 'aAnatId', 'aAnatW', 'aAnatUV0', 'aAnatUV1'] as const

function snapshot(g: THREE.BufferGeometry): Record<string, ArrayLike<number>> {
  const out: Record<string, ArrayLike<number>> = {}
  for (const k of ATTRS) out[k] = (g.attributes[k].array as Float32Array).slice()
  out.index = (g.index!.array as Uint16Array).slice()
  return out
}

/** Index of the first element that differs bit for bit (NaN-safe), or -1. */
function firstDiff(a: ArrayLike<number>, b: ArrayLike<number>): number {
  if (a.length !== b.length) return 0
  for (let i = 0; i < a.length; i++) if (!Object.is(a[i], b[i])) return i
  return -1
}

const time = (fn: () => void) => {
  const t = performance.now()
  fn()
  return performance.now() - t
}

/** A worker on this thread: runs the bake on a structured clone of the message, as a real one would. */
class FakeWorker {
  static made = 0
  onmessage: ((e: { data: unknown }) => void) | null = null
  onerror: ((e: { message: string; preventDefault(): void }) => void) | null = null
  constructor(
    readonly url: URL,
    readonly opts: { type?: string },
  ) {
    FakeWorker.made++
  }
  postMessage(msg: { layout: BakeLayout }) {
    const data = structuredClone(msg)
    setTimeout(() => this.onmessage?.({ data: structuredClone({ ok: true, result: bakeAnatomy(data.layout) }) }), 0)
  }
  terminate() {}
}

afterEach(() => {
  vi.unstubAllGlobals()
  resetAnatomyBake()
})

describe('anatomy bake off the main thread', () => {
  it('the first build runs no bake: clay shape, empty slots, and well under the in-place build (best of three each, same process)', () => {
    let clay = Infinity
    let full = Infinity
    for (let i = 0; i < 3; i++) {
      clearMannequinGeometryCache()
      clay = Math.min(clay, time(() => clayMannequinGeometry()))
      clearMannequinGeometryCache()
      full = Math.min(full, time(() => buildMannequinGeometry()))
    }
    clearMannequinGeometryCache()
    const c = clayMannequinGeometry()
    expect(c.baked).toBe(false)
    expect(isMannequinBaked()).toBe(false)
    for (const k of ['aAnatId', 'aAnatW', 'aAnatUV0', 'aAnatUV1']) expect((c.geometry.attributes[k].array as Uint8Array).every((x) => x === 0)).toBe(true)
    // the torso, both arms and both legs: the meshes the worker builds again and projects
    expect(c.layout.parts.map((p) => p.key)).toEqual(['torso', 'lArm', 'lLeg', 'rArm', 'rLeg'])
    expect(c.layout.vertexCount).toBe(39455)
    // the bake is about 60 % of the in-place build (sheets, projection, slots); the clay is the rest
    expect(clay / full, `clay ${clay.toFixed(0)} ms, in place ${full.toFixed(0)} ms`).toBeLessThan(0.7)
  }, 30_000)

  it('the worker path: clay at once, then the in-place bake bit for bit, landed in a small fraction of the bake', async () => {
    clearMannequinGeometryCache()
    const ref = snapshot(buildMannequinGeometry())
    const bakeMs = anatomyBakeStats()!.ms

    resetAnatomyBake()
    vi.stubGlobal('Worker', FakeWorker)
    FakeWorker.made = 0
    const g = mannequinGeometry()
    expect(FakeWorker.made).toBe(1)
    expect(isMannequinBaked()).toBe(false)
    expect(anatomyReveal()).toBe(0)
    expect((g.attributes.aAnatW.array as Uint8Array).every((x) => x === 0)).toBe(true)
    // a second view shares the same geometry and starts no second bake
    expect(mannequinGeometry()).toBe(g)
    expect(FakeWorker.made).toBe(1)

    await anatomyReady()
    expect(isMannequinBaked()).toBe(true)
    expect(anatomyReveal()).toBe(1)
    expect(mannequinGeometry()).toBe(g)
    const got = snapshot(g)
    for (const k of [...ATTRS, 'index']) expect(firstDiff(got[k], ref[k]), k).toBe(-1)

    const st = anatomyBakeStats()!
    expect(st.worker).toBe(true)
    expect(st.workerError).toBeUndefined()
    expect(st.clayMs).toBeGreaterThan(0)
    expect(st.landedMs).toBeGreaterThan(0)
    // landing copies arrays: a few ms against the bake's hundreds
    expect(st.applyMs!, `landing ${st.applyMs!.toFixed(1)} ms, bake ${bakeMs.toFixed(0)} ms`).toBeLessThan(bakeMs * 0.1)
  }, 30_000)

  it('a worker that fails: the bake runs here after the first frame, and the stats say why', async () => {
    class BrokenWorker extends FakeWorker {
      postMessage() {
        setTimeout(() => this.onerror?.({ message: 'no worker here', preventDefault() {} }), 0)
      }
    }
    vi.stubGlobal('Worker', BrokenWorker)
    const g = mannequinGeometry()
    expect(isMannequinBaked()).toBe(false)
    await anatomyReady()
    expect(isMannequinBaked()).toBe(true)
    expect((g.attributes.aAnatW.array as Uint8Array).some((x) => x > 0)).toBe(true)
    expect(anatomyBakeStats()!.worker).toBe(false)
    expect(anatomyBakeStats()!.workerError).toBe('no worker here')
  }, 30_000)

  it('without workers (node, tests) the geometry is baked in place and ready at once', async () => {
    vi.stubGlobal('Worker', undefined)
    const g = mannequinGeometry()
    expect(isMannequinBaked()).toBe(true)
    expect(anatomyReveal()).toBe(1)
    await anatomyReady()
    expect((g.attributes.aAnatW.array as Uint8Array).some((x) => x > 0)).toBe(true)
  }, 30_000)
})
