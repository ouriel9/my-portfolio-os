/**
 * The work-map data texture (V3-SPEC §8.1): one 8 × 4 tile per muscle and side, R = level read with
 * linear filtering at clamped texel centres, G / B / A categorical (texelFetch), the v2 groups in one
 * row (no more uniform arrays), and switching exercise rewrites the texture only.
 */
import { describe, expect, it } from 'vitest'
import { MUSCLES } from '@/core/types'
import { MUSCLE_DEFS, coversAnother } from '@/data/anatomy/muscles'
import { clipWorkMap, displayRegions, fallbackDisplay, type DisplayRegion } from '@/data/anatomy'
import { MAX_MUSCLE_IDS, anatId } from './ids'
import { bandsFor } from './pattern'
import { ANATOMY_GLSL } from './shader'
import {
  ARCH_CODE,
  A_COVERS,
  A_DEEP,
  BAND_ROW,
  GROUP_ROW,
  INSET_ROW,
  PARAM_ROW,
  TEX_H,
  TEX_W,
  TILE_U,
  TILE_V,
  WORK_ROWS,
  clampedTileCoord,
  createAnatomyData,
  fetchCategorical,
  packParams,
  packWorkMap,
  readBands,
  sampleLevel,
  tileOrigin,
  writeGroupHighlight,
} from './workTexture'

const benchRegions = () => displayRegions(clipWorkMap('barbell-bench-press')!, { showReasoningSplits: false })
const texel = (x: number, y: number) => (y * TEX_W + x) * 4

describe('anatomy data texture', () => {
  it('lays out one 8 × 4 tile per muscle id in 80 × 32, then the group row and 7 parameter rows', () => {
    expect([TILE_U, TILE_V]).toEqual([8, 4])
    expect([TEX_W, WORK_ROWS]).toEqual([80, 32])
    expect(GROUP_ROW).toBe(32)
    expect(TEX_H).toBe(40)
    expect(BAND_ROW).toBe(36)
    expect(INSET_ROW).toBe(39)
    expect(tileOrigin(0)).toEqual([0, 0])
    expect(tileOrigin(1)).toEqual([8, 0])
    expect(tileOrigin(10)).toEqual([0, 4])
    expect(tileOrigin(MAX_MUSCLE_IDS - 1)).toEqual([72, 28])
    // about 12.8 KB in all: a work-map switch rewrites rows 0–32 (about 10.5 KB)
    expect(createAnatomyData().byteLength).toBe(80 * 40 * 4)
    expect(MUSCLE_DEFS.length * 2).toBeLessThanOrEqual(MAX_MUSCLE_IDS)
  })

  it('paints the bench press map into the pec tiles by region (clavicular u < 0.3, sternocostal, abdominal)', () => {
    const data = createAnatomyData()
    const regions = benchRegions()
    packWorkMap(data, regions, MUSCLE_DEFS)
    const level = (r: string) => regions.find((d) => d.region === r)!.level
    for (const side of ['l', 'r'] as const) {
      const id = anatId(0, side)
      expect(Math.round(sampleLevel(data, id, 0.12, 0.5))).toBe(level('pec-major.clavicular'))
      expect(Math.round(sampleLevel(data, id, 0.56, 0.5))).toBe(level('pec-major.sternocostal'))
      expect(Math.round(sampleLevel(data, id, 0.94, 0.5))).toBe(level('pec-major.abdominal'))
      const cat = fetchCategorical(data, id, 0.56, 0.5)
      const d = regions.find((r) => r.region === 'pec-major.sternocostal')!
      expect(cat.painted).toBe(true)
      expect(cat.grade).toBe(d.evidence)
      expect(cat.hatched).toBe(d.hatched)
      expect(cat.deep).toBe(false)
    }
  })

  it('never bleeds from the neighbouring tile at u or v = 0 and 1 (R clamped to texel centres)', () => {
    const data = createAnatomyData()
    // fill every tile but id 11's with level 3; id 11 has neighbours on all four sides
    for (let y = 0; y < WORK_ROWS; y++) for (let x = 0; x < TEX_W; x++) data[texel(x, y)] = 255
    const [ox, oy] = tileOrigin(11)
    for (let j = 0; j < TILE_V; j++) for (let i = 0; i < TILE_U; i++) data[texel(ox + i, oy + j)] = 0
    for (const [u, v] of [[0, 0], [1, 0], [0, 1], [1, 1], [0.5, 0], [0.5, 1], [0, 0.5], [1, 0.5]]) {
      expect(sampleLevel(data, 11, u, v), `u=${u} v=${v}`).toBe(0)
    }
    expect(clampedTileCoord(0, 0)).toEqual([0.5, 0.5])
    expect(clampedTileCoord(1, 1)).toEqual([TILE_U - 0.5, TILE_V - 0.5])
  })

  it('the shader reads R with textureLod() at the clamped coordinate and G / B / A with texelFetch only', () => {
    const f = ANATOMY_GLSL.fragment
    expect(f).toMatch(/clamp\(vec2\(u \* float\(ANAT_TILE_U\), v \* float\(ANAT_TILE_V\)\), vec2\(0\.5\)/)
    // explicit LOD: the read sits inside a branch, where an implicit-LOD read's derivatives are undefined
    expect(f).toMatch(/textureLod\(uAnatTex, \(vec2\(tile\) \+ tc\) \/ vec2\(ANAT_TEX_W, ANAT_TEX_H\), 0\.0\)\.r/)
    expect(f).not.toMatch(/\btexture\(uAnatTex/)
    expect(f).toMatch(/vec4 cat = texelFetch\(uAnatTex, cell, 0\)/)
    // the categorical channels are never taken from a filtered read
    expect(f).not.toMatch(/texture(Lod)?\([^)]*\)\.(g|b|a)\b/)
    expect(f).toMatch(/precision highp|highp sampler2D/)
  })

  it('keeps the uniform budget small: no per-muscle arrays beyond two vec4 per muscle id (3 bands)', () => {
    const src = ANATOMY_GLSL.vertex + ANATOMY_GLSL.fragment
    expect(src).not.toMatch(/uPrim\[|uSec\[/)
    const arrays = [...src.matchAll(/uniform\s+\w+\s+(\w+)\[(\w+)\]/g)].map((m) => m[1])
    expect(arrays).toEqual(['uMuscleState'])
    // 2 sides × 2 vec4 per muscle: 44 vec4 with the shoulder girdle, 120 with the hip, the leg and the
    // trunk (30 muscles, P5b), 140 with the arm (35, P5c), 160 at the 40-muscle cap (the work-map tiles), of the 256 / 224 minimums
    expect(MUSCLE_DEFS.length * 4).toBeLessThanOrEqual(MAX_MUSCLE_IDS * 2)
    expect(MAX_MUSCLE_IDS * 2).toBeLessThanOrEqual(160)
    expect(src).toMatch(/uMuscleState\[id \* 2\]/)
  })

  it('moves the v2 highlight into the group row (clay) and the group-level work map (a region without a sheet)', () => {
    const data = createAnatomyData()
    const prim = new Float32Array(MUSCLES.length)
    const sec = new Float32Array(MUSCLES.length)
    prim[MUSCLES.indexOf('quads')] = 1
    sec[MUSCLES.indexOf('glutes')] = 0.5
    writeGroupHighlight(data, prim, sec)
    expect(data[texel(MUSCLES.indexOf('quads'), GROUP_ROW)]).toBe(255)
    expect(data[texel(MUSCLES.indexOf('glutes'), GROUP_ROW) + 1]).toBe(128)

    // work mode: a region without a sheet → its v2 group carries the level. Every atlas region has a
    // sheet since P5c, so the path is exercised with the biceps' sheet left out of the list
    const curl = displayRegions(clipWorkMap('barbell-curl')!, { showReasoningSplits: false })
    packWorkMap(data, curl, MUSCLE_DEFS.filter((d) => d.id !== 'biceps-brachii'))
    const bi = curl.filter((d) => d.region.startsWith('biceps'))
    const k = texel(MUSCLES.indexOf('biceps'), GROUP_ROW)
    expect(Math.round((data[k] / 255) * 3)).toBe(Math.max(...bi.map((d) => d.level)))
    expect(data[k + 1]).toBe(255) // present
    expect(data[k + 2]).toBe(bi.some((d) => d.hatched) ? 255 : 0)
    // with every sheet, the curl's regions all land in their tiles and the group row stays empty
    packWorkMap(data, curl, MUSCLE_DEFS)
    for (const g of ['biceps', 'brachialis', 'forearms'] as const) expect(data[texel(MUSCLES.indexOf(g), GROUP_ROW) + 1], g).toBe(0)
    const bic = MUSCLE_DEFS.findIndex((d) => d.id === 'biceps-brachii')
    const long = curl.find((d) => d.region === 'biceps.long')!
    expect(Math.round(sampleLevel(data, anatId(bic, 'l'), 0.75, 0.5))).toBe(long.level)
    // the P1 groups are drawn by their sheets (bench press: the triceps heads, the anterior deltoid):
    // their tiles carry the level, and the group row stays empty under them
    packWorkMap(data, benchRegions(), MUSCLE_DEFS)
    for (const g of ['chest', 'upper-chest', 'triceps', 'front-delts', 'quads'] as const) expect(data[texel(MUSCLES.indexOf(g), GROUP_ROW) + 1], g).toBe(0)
    const tri = benchRegions().find((d) => d.region === 'triceps.lateral')!
    expect(Math.round(sampleLevel(data, anatId(2, 'l'), 0.75, 0.5))).toBe(tri.level)
    const delt = benchRegions().find((d) => d.region === 'deltoid.anterior')!
    expect(Math.round(sampleLevel(data, anatId(1, 'r'), 0.12, 0.5))).toBe(delt.level)
  })

  it('switching exercise rewrites the tiles completely (nothing left from the previous map)', () => {
    const data = createAnatomyData()
    packWorkMap(data, benchRegions(), MUSCLE_DEFS)
    const squat = clipWorkMap('barbell-back-squat')
    const next: DisplayRegion[] = squat ? displayRegions(squat, { showReasoningSplits: false }) : fallbackDisplay(['quads'], [])
    packWorkMap(data, next, MUSCLE_DEFS)
    expect(sampleLevel(data, anatId(0, 'l'), 0.5, 0.5)).toBe(0)
    expect(fetchCategorical(data, anatId(0, 'l'), 0.5, 0.5).painted).toBe(false)
  })

  it('paints a region inside a band over the band, whatever the order of the display regions', () => {
    const tri = MUSCLE_DEFS.findIndex((d) => d.id === 'triceps-brachii')
    const mk = (region: DisplayRegion['region'], level: number): DisplayRegion =>
      ({ region, side: 'both', level: level as DisplayRegion['level'], evidence: 'B', contested: false, hatched: false, reasoningSplit: false, stabiliser: false, deep: false })
    for (const order of [
      [mk('triceps.medial', 1), mk('triceps.long', 3)],
      [mk('triceps.long', 3), mk('triceps.medial', 1)],
    ]) {
      const data = createAnatomyData()
      packWorkMap(data, order, MUSCLE_DEFS)
      // the medial box (u 0 … 0.25, v 0.75 … 1) keeps its own level; the long head above it keeps 3
      expect(sampleLevel(data, anatId(tri, 'l'), 0.1, 0.9)).toBeCloseTo(1, 1)
      expect(sampleLevel(data, anatId(tri, 'l'), 0.1, 0.3)).toBeCloseTo(3, 1)
    }
  })

  it('stores the inset region\'s box in row 39 (the medial triceps, the upper rectus abdominis, the thoracic erector spinae), and the vertex shader takes the 4th state inside it', () => {
    const data = createAnatomyData()
    packParams(data, MUSCLE_DEFS, new Map())
    // u0, u1, v0, v1 in bytes: the medial triceps a box low on the long head's side; the upper rectus and
    // the thoracic erector the whole width above v 0.5
    const BOX: Record<string, number[]> = {
      'triceps-brachii': [0, 64, 191, 255],
      'rectus-abdominis': [0, 255, 128, 255],
      'erector-spinae': [0, 255, 128, 255],
    }
    MUSCLE_DEFS.forEach((def, di) => {
      const o = texel(anatId(di, 'l'), INSET_ROW)
      const box = [...data.slice(o, o + 4)]
      expect(box, def.id).toEqual(BOX[def.id] ?? [0, 0, 0, 0])
    })
    const v = ANATOMY_GLSL.vertex
    expect(v).toMatch(/texelFetch\(uAnatTex, ivec2\(id, ANAT_INSET_ROW\), 0\)/)
    expect(v).toMatch(/ib\.y > ib\.x && uv\.x >= ib\.x && uv\.x <= ib\.y && uv\.y >= ib\.z && uv\.y <= ib\.w\) return vec2\(r\.w, d\.w\)/)
    // every slot takes its state at its own (u, v)
    expect(v).toMatch(/anatState\(int\(aAnatId\.x \+ 0\.5\), vAnatUV0\.xy\)\.y, anatState\(int\(aAnatId\.y \+ 0\.5\), vAnatUV0\.zw\)\.y/)
    expect(v).toMatch(/anatState\(int\(aAnatId\.z \+ 0\.5\), vAnatUV1\.xy\)\.y, anatState\(int\(aAnatId\.w \+ 0\.5\), vAnatUV1\.zw\)\.y/)
  })

  it('stores the static parameters per id: fibre lines, tendons, deep, bands and their patterns, belly', () => {
    const data = createAnatomyData()
    const sizes = new Map(MUSCLE_DEFS.flatMap((_, i) => [anatId(i, 'l'), anatId(i, 'r')].map((id) => [id, { length: 0.2, width: 0.15 }] as const)))
    packParams(data, MUSCLE_DEFS, sizes)
    MUSCLE_DEFS.forEach((def, i) => {
      for (const id of [anatId(i, 'l'), anatId(i, 'r')]) {
        const o = texel(id, PARAM_ROW)
        expect(data[o]).toBe(def.fibreLines)
        expect(data[o + 1]).toBe(Math.round(def.tendon.proximal * 255))
        expect(data[o + 2]).toBe(Math.round(def.tendon.distal * 255))
        expect(data[o + 3]).toBe(def.layer === 'deep' ? A_DEEP : coversAnother(def) ? A_COVERS : 0)
        expect(data[texel(id, PARAM_ROW + 2) + 2]).toBe(Math.round(def.belly.peakV * 255))
        // the shader reads back exactly the bands the CPU pattern uses
        const bands = bandsFor(def, sizes.get(id)!)
        const back = readBands(data, id)
        expect(back.length).toBe(bands.length)
        back.forEach((b, k) => {
          expect(b.arch).toBe(bands[k].arch)
          expect(b.k).toBeCloseTo(bands[k].k, 6)
          expect(b.global).toBe(bands[k].global)
          expect(b.u1).toBeCloseTo(bands[k].u1, 6)
          if (b.arch === 2) expect(b.raphe).toBeCloseTo(bands[k].raphe, 6)
        })
      }
    })
    // the pec stays one fan over its three parts; the quadriceps heads each draw their own pattern
    expect(readBands(data, 0).map((b) => [b.arch, b.global])).toEqual([[ARCH_CODE.fan, true], [ARCH_CODE.fan, true], [ARCH_CODE.fan, true]])
    expect(readBands(data, anatId(3, 'l')).map((b) => b.arch)).toEqual([ARCH_CODE.unipennate, ARCH_CODE.bipennate, ARCH_CODE.unipennate])
    expect(readBands(data, anatId(3, 'l'))[1].k).toBeLessThan(0) // the rectus femoris feather opens toward the knee
    expect(readBands(data, anatId(1, 'l'))[1].arch).toBe(ARCH_CODE.multipennate)
  })
})
