// @vitest-environment node
/**
 * Label placement of the pose stills, on the real stills: the content's cue diagrams and the
 * dev gallery's reference set. A label never sits on a ring, a depth marker or another label.
 */
import { describe, expect, it } from 'vitest'
import type { DiagramSpec, PoseOverlay, PoseView } from '@/core/types'
import { stillShapes } from './engine'
import { type Box, depthRadius, distSegBox, placeLabels, ringRadius, textWidth } from './labels'
import type { P2, StillShape } from './overlay'

interface Case {
  id: string
  phase: number
  view: PoseView
  highlight?: string[]
  overlays?: PoseOverlay[]
  note: string
}

type CueFile = { id: string; cues?: Array<{ id: string; diagram?: DiagramSpec }> }
const CUE_FILES = import.meta.glob<CueFile>('../../../docs/research/cues/*.json', { eager: true, import: 'default' })

function contentCases(): Case[] {
  const out: Case[] = []
  for (const [path, file] of Object.entries(CUE_FILES)) {
    if (/\/_[^/]*$/.test(path) || !file?.cues) continue
    const walk = (d: DiagramSpec | undefined, cue: string) => {
      if (!d) return
      if (d.kind === 'pose') out.push({ id: file.id, phase: d.phase, view: d.view, highlight: d.highlight, overlays: d.overlays, note: cue })
      if (d.kind === 'compare') {
        walk(d.good, `${cue} (good)`)
        walk(d.bad, `${cue} (bad)`)
      }
    }
    for (const c of file.cues ?? []) walk(c.diagram, c.id)
  }
  return out
}

/** The cases the review named, plus the gallery's busiest ones. */
const REFERENCE: Case[] = [
  { id: 'cable-reverse-fly', phase: 0.33, view: 'front', highlight: ['lGrip', 'rGrip'], overlays: [{ type: 'level', at: 'shoulder' }, { type: 'level', at: 'pulley' }], note: 'T front' },
  { id: 'cable-reverse-fly', phase: 0.33, view: 'side', highlight: ['lElbow', 'rElbow'], overlays: [{ type: 'angle', joint: 'lElbow' }], note: 'T side' },
  { id: 'seated-hammer-curl', phase: 0.33, view: 'side', highlight: ['lWrist', 'lGrip'], overlays: [{ type: 'angle', joint: 'lWrist' }], note: 'hammer wrist' },
  { id: 'face-pull', phase: 0.34, view: 'front', highlight: ['lWrist', 'rWrist', 'lElbow', 'rElbow'], overlays: [{ type: 'angle', joint: 'lElbow' }], note: 'face pull' },
  { id: 'dumbbell-lateral-raise', phase: 0.33, view: 'front', highlight: ['lGrip', 'rGrip'], overlays: [{ type: 'level', at: 'shoulder' }], note: 'lateral raise' },
  { id: 'barbell-back-squat', phase: 0.56, view: 'side', highlight: ['lHip', 'lKnee'], overlays: [{ type: 'level', at: 'hip' }, { type: 'angle', joint: 'lAnkle' }], note: 'squat' },
  { id: 'one-arm-dumbbell-row', phase: 0.32, view: 'back', highlight: ['lShoulder', 'rShoulder', 'lHip', 'rHip'], overlays: [{ type: 'level', at: 'shoulder' }, { type: 'level', at: 'hip' }], note: 'row' },
]

const SIZES = [200, 240, 320]
const levelText = (at: string) => ({ pulley: 'Pulley', shoulder: 'Shoulders', hip: 'Hips' })[at] ?? at
const heLevelText = (at: string) => ({ pulley: 'פולי', shoulder: 'כתפיים', hip: 'אגן' })[at] ?? at

function boxHitsCircle(b: Box, c: P2, r: number) {
  const dx = Math.max(b.x0 - c[0], 0, c[0] - b.x1)
  const dy = Math.max(b.y0 - c[1], 0, c[1] - b.y1)
  return Math.hypot(dx, dy) < r
}
const overlap = (a: Box, b: Box) => a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1

function check(c: Case, S: number, rtl: boolean) {
  const shapes: StillShape[] = stillShapes({ clipId: c.id, phase: c.phase, view: c.view, highlight: c.highlight, overlays: c.overlays })
  const font = S >= 200 ? 12 : 11
  const ringR = ringRadius(S)
  const labels = placeLabels({ shapes, size: S, font, ringR, rtl, levelText: rtl ? heLevelText : levelText })
  const tag = `${c.id} ${c.note} @${c.phase} ${c.view} ${S}px ${rtl ? 'he' : 'en'}`
  for (const l of labels) {
    // inside the image
    expect(l.box.x0, tag).toBeGreaterThanOrEqual(-0.5)
    expect(l.box.x1, tag).toBeLessThanOrEqual(S + 0.5)
    for (const sh of shapes) {
      if (sh.kind === 'ring') expect(boxHitsCircle(l.box, [sh.at[0] * S, sh.at[1] * S], ringR + 1.2), `${tag}: "${l.text}" on ring ${sh.name}`).toBe(false)
      if (sh.kind === 'depth') expect(boxHitsCircle(l.box, [sh.at[0] * S, sh.at[1] * S], depthRadius(S) + 1), `${tag}: "${l.text}" on a depth marker`).toBe(false)
    }
    for (const m of labels) if (m !== l) expect(overlap(l.box, m.box), `${tag}: "${l.text}" on "${m.text}"`).toBe(false)
  }
  return { shapes, labels }
}

describe('label placement', () => {
  it('box maths', () => {
    const b: Box = { x0: 0, y0: 0, x1: 10, y1: 10 }
    expect(distSegBox([-5, 5], [15, 5], b)).toBe(0) // passes through
    expect(distSegBox([-5, -5], [-1, -1], b)).toBeCloseTo(Math.SQRT2, 9)
    expect(distSegBox([12, -5], [12, 15], b)).toBeCloseTo(2, 9)
    expect(textWidth('165°', 12)).toBeCloseTo(28.8, 6)
  })

  it('reference stills: labels clear of rings, markers, arrows and each other (he + en, three sizes)', () => {
    for (const c of REFERENCE)
      for (const S of SIZES)
        for (const rtl of [false, true]) {
          const { labels } = check(c, S, rtl)
          // these have room: every label is fully clear (figure included)
          if (S >= 240) for (const l of labels) expect(l.penalty, `${c.note} ${S} ${rtl} "${l.text}"`).toBe(0)
        }
  })

  it('the shoulder label at the reverse fly T stays off the arms and hands', () => {
    const c = REFERENCE[0]
    for (const rtl of [false, true]) {
      const { shapes, labels } = check(c, 300, rtl)
      const body = shapes.find((s) => s.kind === 'body')!
      const sh = labels.find((l) => l.kind === 'level' && l.of === 'shoulder')!
      for (const [a, b, r] of body.bones) expect(distSegBox([a[0] * 300, a[1] * 300], [b[0] * 300, b[1] * 300], sh.box)).toBeGreaterThanOrEqual(r * 300 - 1e-6)
    }
  })

  it('every cue diagram of the content: labels clear of rings, markers and each other', () => {
    const cases = contentCases()
    expect(cases.length).toBeGreaterThan(50)
    for (const c of cases) for (const S of [240, 320]) check(c, S, true)
  })
})
