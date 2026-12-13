/**
 * The stretch stills (V3-SPEC §9.7): every item of docs/v3-research/stretching.md §6.1 that has a
 * picture is a valid rig pose for each of its sides (no reach misses or clamps, the body on and not
 * in the floor or the wall, the hands and the shin where the set-up puts them), the right side is
 * the left side's mirror, and the committed images cover every (item, side, frame) within budget.
 */
import { describe, expect, it } from 'vitest'
import { solvePose } from '../../rig/pose'
import { SINK } from '../../rig/ground-poses'
import { bonesOf, lowest, nearest, touching, type Plane } from '../../rig/skin-probe'
import { validateClip } from '../../rig/validate'
import { Wall } from '../../props/wall'
import { STRETCH_STILL_DATA } from '../../still/stretchStills.data'
import { STRETCH_STILL_ITEMS, stretchStill, stretchStillBytes, stretchStillItem } from '../../still/stretchStills'
import { STRETCH_STILLS, frameClip, leftFrames, sideFrames, sidesOf, stillClip, type AnyStillDef } from './index'
import type { StillSide } from './types'

// the base is a variable so Vite does not rewrite this `new URL` into an asset URL
const HERE = import.meta.url
const ASSETS = new URL('../../../assets/stretch-stills/', HERE)
type Fs = { existsSync(path: URL): boolean; statSync(path: URL): { size: number } }
const fsOnly = async () => (await import(/* @vite-ignore */ 'node:fs' as string)) as Fs
const TEXT_ONLY = [16, 17, 27, 28, 29, 30]

const cases = STRETCH_STILLS.flatMap((def) => sidesOf(def).flatMap((side) => leftFrames(def).map((_, k) => ({ def, side, k, name: `${def.item} ${def.slug} ${side} ${k + 1}` }))))

const swap = (f: string, side: StillSide) => (side === 'r' ? f.replace(/:([lr])$/, (_, s: string) => `:${s === 'l' ? 'r' : 'l'}`) : f)

/** Where the set-up puts the body on the wall (left side; mirrored for the right). */
const ON_WALL: Record<string, string[]> = {
  'doorway-pec-low': ['arm:l'],
  'couch-stretch': ['leg:l'],
  'calf-wall-straight': ['arm:l', 'arm:r'],
  'calf-wall-bent': ['arm:l', 'arm:r'],
  'leg-swing-sagittal': ['arm:r'],
  'leg-swing-frontal': ['arm:l', 'arm:r'],
  'band-er-0': ['arm:l'],
}

/** How deep the skin may go into a surface: the rest sink plus slack, more for a palm pressed flat (its pads give). */
const sinkLimit = (bone: string) => -(/Hand/.test(bone) ? 0.015 : SINK + 0.006)

const wallOf = (def: AnyStillDef, side: StillSide): Wall | undefined => {
  const props = (side === 'r' && def.mirrorProps ? def.mirrorProps() : def.props) as { wall?: Wall }
  return props.wall
}

describe('stretch still definitions', () => {
  it('cover §6.1 items 1–15 and 18–26, then 31–34 of 3.1.0, in order, with the visuals of §9.7', () => {
    expect(STRETCH_STILLS.map((d) => d.item)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 18, 19, 20, 21, 22, 23, 24, 25, 26, 31, 32, 33, 34])
    for (const d of STRETCH_STILLS) {
      expect(STRETCH_STILL_ITEMS[d.item], d.slug).toEqual({ slug: d.slug, visual: d.visual })
      const n = leftFrames(d).length
      if (d.visual === 'strip') expect(n, d.slug).toBeGreaterThanOrEqual(2)
      if (d.visual === 'strip') expect(n, d.slug).toBeLessThanOrEqual(3)
      else expect(n, d.slug).toBe(1)
      const arrows = leftFrames(d).flatMap((f) => f.arrows ?? [])
      if (d.visual === 'arrow') expect(arrows.length, d.slug).toBeGreaterThan(0)
      else expect(arrows, d.slug).toEqual([])
      for (const a of arrows) expect(a.path.length).toBeGreaterThanOrEqual(2)
      if (d.sided && Object.keys(d.props).length) expect(d.mirrorProps, `${d.slug} needs mirrored props`).toBeDefined()
    }
    for (const n of TEXT_ONLY) expect(STRETCH_STILL_ITEMS[n]).toBeUndefined()
  })

  it('never draws equipment the owner has not got (no strap, band, bench, door frame or fence)', () => {
    for (const d of STRETCH_STILLS) for (const side of sidesOf(d)) for (const p of Object.values(stillClip(d, side).props)) expect(['wall'], d.slug).toContain((p as { kind: string }).kind)
  })

  it.each(cases)('$name: a valid pose (no misses, clamps or NaN; only flat palms touch the floor)', ({ def, side, k }) => {
    const report = validateClip(frameClip(def, side, k), { samples: 2 })
    for (const issue of report.issues) {
      if (issue.kind === 'floor') expect(issue.message).toMatch(/^[lr](Grip|Wrist) touches the floor$/)
      else if (issue.kind === 'warning') {
        // a palm flat on the floor or turned up under the body twists the forearm past 90°
        const m = /^[lr]Forearm: twisted (-?\d+)°/.exec(issue.message)
        expect(m, issue.message).not.toBeNull()
        expect(Math.abs(Number(m![1]))).toBeLessThanOrEqual(160)
      } else expect.fail(`${issue.kind}: ${issue.message}`)
    }
  })

  it.each(cases)('$name: the skin rests on the floor without sinking into it', ({ def, side, k }) => {
    const s = solvePose(sideFrames(def, side)[k].pose)
    const low = lowest(s)
    expect(low.d, `${low.bone}`).toBeGreaterThanOrEqual(sinkLimit(low.bone))
    expect(low.d, 'floating').toBeLessThanOrEqual(0.02)
  })

  const wallCases = cases.filter((c) => ON_WALL[c.def.slug])
  it('every wall item has a wall', () => {
    for (const d of STRETCH_STILLS) expect(!!wallOf(d, 'l'), d.slug).toBe(!!ON_WALL[d.slug])
  })

  it.each(wallCases)('$name: on the wall where the set-up puts it, and not in it', ({ def, side, k }) => {
    const wall = wallOf(def, side)!
    const plane: Plane = wall.plane
    const s = solvePose(sideFrames(def, side)[k].pose)
    const deepest = nearest(s, plane)
    expect(deepest.d, `${deepest.bone} in the wall`).toBeGreaterThanOrEqual(sinkLimit(deepest.bone))
    for (const part of ON_WALL[def.slug]) expect(touching(s, plane, 0.012, bonesOf(swap(part, side))), `${swap(part, side)} on the wall`).toBeGreaterThan(0)
  })

  it('the right side is the left side mirrored (pose, not image)', () => {
    for (const d of STRETCH_STILLS.filter((x) => x.sided)) {
      const L = sideFrames(d, 'l')
      const R = sideFrames(d, 'r')
      L.forEach((f, k) => {
        const a = solvePose(f.pose).joints as Record<string, readonly number[]>
        const b = solvePose(R[k].pose).joints as Record<string, readonly number[]>
        for (const [name, p] of Object.entries(a)) {
          const other = /^[lr][A-Z]/.test(name) ? `${name[0] === 'l' ? 'r' : 'l'}${name.slice(1)}` : name
          const q = b[other]
          expect(Math.hypot(p[0] + q[0], p[1] - q[1], p[2] - q[2]), `${d.slug} ${name}`).toBeLessThan(0.002)
        }
      })
      const wl = wallOf(d, 'l')
      const wr = wallOf(d, 'r')
      if (wl && wr) {
        expect(wr.plane.n[0]).toBeCloseTo(-wl.plane.n[0], 6)
        expect(wr.plane.p[0]).toBeCloseTo(-wl.plane.p[0], 6)
      }
    }
  })
})

describe('committed stretch stills', () => {
  it('one image per (item, side, frame), on disk at its recorded size, within budget', async () => {
    const fs = await fsOnly()
    const want = new Set(cases.map(({ def, side, k }) => `${def.slug}-${side}-${k + 1}.webp`))
    expect(new Set(STRETCH_STILL_DATA.map((e) => e.file))).toEqual(want)
    for (const e of STRETCH_STILL_DATA) {
      const path = new URL(e.file, ASSETS) // a file URL: its pathname is "/C:/..." on Windows
      expect(fs.existsSync(path), e.file).toBe(true)
      expect(fs.statSync(path).size, e.file).toBe(e.bytes)
      expect(e.px).toBe(640)
      expect(e.bytes, e.file).toBeLessThan(24 * 1024)
      expect(STRETCH_STILL_ITEMS[e.item].slug).toBe(e.slug)
      for (const a of e.arrows) for (const [x, y] of a.points) expect(x >= -0.05 && x <= 1.05 && y >= -0.05 && y <= 1.05, e.file).toBe(true)
    }
    // stated in the reports: 53 images at 640 px, about 0.5 MB; 60 with the 3.1.0 items, 653 KB
    expect(stretchStillBytes()).toBeLessThan(800 * 1024)
  })

  it('arrow items carry their arrows; the stretched muscle is tinted where one is stretched', () => {
    for (const e of STRETCH_STILL_DATA) {
      const def = STRETCH_STILLS.find((d) => d.slug === e.slug)!
      expect(e.arrows.length > 0, e.file).toBe(def.visual === 'arrow')
      expect(e.tinted.length > 0, e.file).toBe(def.stretched.length > 0)
    }
  })
})

describe('stretchStill lookup', () => {
  it('finds an item by slug or number, for the side asked', () => {
    expect(stretchStillItem('figure-4')).toBe(8)
    expect(stretchStillItem(8)).toBe(8)
    const r = stretchStill('half-kneeling-hip-flexor', 'right')!
    expect(r.side).toBe('r')
    expect(r.frames.map((f) => f.file)).toEqual(['half-kneeling-hip-flexor-r-1.webp'])
    expect(r.frames[0].url).toBeTruthy()
    expect(stretchStill(5, 'l')!.frames[0].file).toBe('half-kneeling-hip-flexor-l-1.webp')
    // a sided item asked for no side shows its left
    expect(stretchStill('figure-4')!.side).toBe('l')
  })

  it('an item without a side ignores the side; a strip comes in order', () => {
    const s = stretchStill('hip-90-90', 'right')!
    expect(s.side).toBe('x')
    expect(s.visual).toBe('strip')
    expect(s.frames.map((f) => f.frame)).toEqual([0, 1, 2])
  })

  it('text-only and unknown items have none', () => {
    for (const n of TEXT_ONLY) expect(stretchStill(n, 'left')).toBeNull()
    expect(stretchStill('no-such-stretch')).toBeNull()
  })
})
