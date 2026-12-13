/**
 * Where the text labels of a pose still go (pure: px maths only, unit-tested in node).
 *
 * Every mark of the overlay is an obstacle: rings, depth markers, arrows, angle arcs and rays,
 * level lines, labels already placed, and the figure's projected bones (with the hands fattened
 * to cover what they hold). Each label tries a short list of candidate spots and takes the first
 * one that hits nothing; when every spot hits something it takes the one that hits the least
 * (rings, markers and labels weigh most, the figure least).
 *
 *  - angle labels ("165°") first, tied to their joint: along the arc's bisector at 2× the arc
 *    radius (at least clear of the joint's ring), turned ±20° / ±40° about the joint, then
 *    1.3×, 1.6× and 2× as far; last, round the joint;
 *  - level labels ("Shoulders") then: at the reading-start edge above / below the line, the
 *    reading-end edge, then one row further out.
 */
import type { LevelAt } from '@/core/types'
import type { P2, StillShape } from './overlay'

export interface Box {
  x0: number
  y0: number
  x1: number
  y1: number
}

export interface PlacedLabel {
  kind: 'level' | 'angle'
  /** The level (`at`) or the joint the label belongs to. */
  of: string
  text: string
  /** Text position (px) as drawn: `anchor` / `baseline` say how the text sits on it. */
  x: number
  y: number
  anchor: 'start' | 'middle' | 'end'
  baseline: 'alphabetic' | 'central'
  box: Box
  /** Weighted obstacles the chosen spot still touches (0 = clear). */
  penalty: number
}

export interface LabelInput {
  shapes: readonly StillShape[]
  /** CSS px of the square. */
  size: number
  font: number
  ringR: number
  rtl: boolean
  levelText: (at: LevelAt) => string
}

/** Halo stroke around text, px (each side). */
const HALO = 2
/** Margin kept from the image edge, px. */
const EDGE = 6

/** Approximate rendered width of a label (tabular digits ≈ 0.6 em, letters a little less). */
export const textWidth = (text: string, font: number) => [...text].length * font * 0.6

/** Ring and depth-marker radii (px) as StillOverlay draws them. */
export const ringRadius = (S: number) => Math.min(10, Math.max(6.5, S * 0.034))
export const depthRadius = (S: number) => Math.min(10, Math.max(7, S * 0.035))
export const arrowHead = (S: number) => Math.min(11, Math.max(8, S * 0.04))

type Obstacle =
  | { t: 'circle'; c: P2; r: number; w: number }
  | { t: 'seg'; a: P2; b: P2; r: number; w: number }
  | { t: 'box'; b: Box; w: number }

/** Weights: what a label must never cover weighs most. */
const W = { ring: 4, marker: 4, label: 5, arrow: 3, arc: 2, line: 2, body: 1 } as const

function distPointBox(p: P2, b: Box): number {
  const dx = Math.max(b.x0 - p[0], 0, p[0] - b.x1)
  const dy = Math.max(b.y0 - p[1], 0, p[1] - b.y1)
  return Math.hypot(dx, dy)
}

function distPointSeg(p: P2, a: P2, b: P2): number {
  const abx = b[0] - a[0]
  const aby = b[1] - a[1]
  const L = abx * abx + aby * aby
  const t = L > 1e-12 ? Math.max(0, Math.min(1, ((p[0] - a[0]) * abx + (p[1] - a[1]) * aby) / L)) : 0
  return Math.hypot(p[0] - a[0] - abx * t, p[1] - a[1] - aby * t)
}

const inside = (p: P2, b: Box) => p[0] >= b.x0 && p[0] <= b.x1 && p[1] >= b.y0 && p[1] <= b.y1

function segCrossesSeg(a: P2, b: P2, c: P2, d: P2): boolean {
  const o = (p: P2, q: P2, r: P2) => (q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0])
  const d1 = o(c, d, a)
  const d2 = o(c, d, b)
  const d3 = o(a, b, c)
  const d4 = o(a, b, d)
  return d1 * d2 < 0 && d3 * d4 < 0
}

/** Shortest distance between a segment and a box (0 when they touch). */
export function distSegBox(a: P2, b: P2, box: Box): number {
  if (inside(a, box) || inside(b, box)) return 0
  const c: P2[] = [
    [box.x0, box.y0],
    [box.x1, box.y0],
    [box.x1, box.y1],
    [box.x0, box.y1],
  ]
  for (let i = 0; i < 4; i++) if (segCrossesSeg(a, b, c[i], c[(i + 1) % 4])) return 0
  return Math.min(distPointBox(a, box), distPointBox(b, box), ...c.map((p) => distPointSeg(p, a, b)))
}

const boxesOverlap = (a: Box, b: Box) => a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1

function hits(o: Obstacle, box: Box): boolean {
  if (o.t === 'circle') return distPointBox(o.c, box) < o.r
  if (o.t === 'seg') return distSegBox(o.a, o.b, box) < o.r
  return boxesOverlap(o.b, box)
}

const penaltyOf = (obstacles: readonly Obstacle[], box: Box) => obstacles.reduce((n, o) => (hits(o, box) ? n + o.w : n), 0)

/** Everything drawn on the still (and the figure), in px. */
export function obstaclesOf(shapes: readonly StillShape[], S: number, ringR: number): Obstacle[] {
  const px = (p: P2): P2 => [p[0] * S, p[1] * S]
  const out: Obstacle[] = []
  const head = arrowHead(S)
  for (const sh of shapes) {
    switch (sh.kind) {
      case 'ring':
        out.push({ t: 'circle', c: px(sh.at), r: ringR + 3, w: W.ring })
        break
      case 'depth':
        out.push({ t: 'circle', c: px(sh.at), r: depthRadius(S) + 3, w: W.marker })
        break
      case 'arrow':
        out.push({ t: 'seg', a: px(sh.from), b: px(sh.to), r: head * 0.62 + 2, w: W.arrow })
        break
      case 'angle': {
        const arc = sh.arc.map(px)
        for (let i = 1; i < arc.length; i++) out.push({ t: 'seg', a: arc[i - 1], b: arc[i], r: 3, w: W.arc })
        for (const r of sh.rays) out.push({ t: 'seg', a: px(sh.vertex), b: px(r), r: 2.5, w: W.arc })
        break
      }
      case 'level':
        out.push({ t: 'seg', a: [0, sh.y * S], b: [S, sh.y * S], r: 2, w: W.line })
        break
      case 'body':
        for (const [a, b, r] of sh.bones) out.push({ t: 'seg', a: px(a), b: px(b), r: Math.max(2, r * S), w: W.body })
        break
    }
  }
  return out
}

const clamp = (x: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, x))

/** Pick the first clear candidate, else the least obstructed one (ties: the earlier). */
function pick<C extends { box: Box }>(cands: readonly C[], obstacles: readonly Obstacle[]): C & { penalty: number } {
  let best: (C & { penalty: number }) | undefined
  for (const c of cands) {
    const penalty = penaltyOf(obstacles, c.box)
    if (penalty === 0) return { ...c, penalty }
    if (!best || penalty < best.penalty) best = { ...c, penalty }
  }
  return best!
}

export function placeLabels({ shapes, size: S, font, ringR, rtl, levelText }: LabelInput): PlacedLabel[] {
  const obstacles = obstaclesOf(shapes, S, ringR)
  const placed: PlacedLabel[] = []
  const keep = (l: PlacedLabel) => {
    placed.push(l)
    obstacles.push({ t: 'box', b: grow(l.box, 2), w: W.label })
  }
  const grow = (b: Box, k: number): Box => ({ x0: b.x0 - k, y0: b.y0 - k, x1: b.x1 + k, y1: b.y1 + k })

  // angle labels: centred on a point along the bisector
  for (const a of shapes) {
    if (a.kind !== 'angle') continue
    const text = `${a.degrees}°`
    const w = textWidth(text, font) + 2 * HALO
    const h = font + 2 * HALO
    const v: P2 = [a.vertex[0] * S, a.vertex[1] * S]
    let dx = a.label[0] * S - v[0]
    let dy = a.label[1] * S - v[1]
    let L = Math.hypot(dx, dy)
    // a degenerate bisector (arc seen edge-on): above the joint
    if (L < 1) [dx, dy, L] = [0, -1, 1]
    // never closer than just clear of the joint's ring (a bisector toward the camera is short)
    const ux = dx / L
    const uy = dy / L
    const clear = ringR + 5 + Math.abs(ux) * (w / 2) + Math.abs(uy) * (h / 2)
    if (L < clear) [dx, dy] = [ux * clear, uy * clear]
    const cands = []
    const turns = [0, 20, -20, 40, -40]
    const spots: Array<readonly [number, number]> = [
      ...[1, 1.3, 1.6, 2].flatMap((k) => turns.map((t) => [k, t] as const)),
      // last resorts: round the joint, the far side included
      ...[70, -70, 110, -110, 180].map((t) => [1.3, t] as const),
    ]
    for (const [k, deg] of spots) {
      const r = (deg * Math.PI) / 180
      const x = clamp(v[0] + k * (dx * Math.cos(r) - dy * Math.sin(r)), w / 2 + 1, S - w / 2 - 1)
      const y = clamp(v[1] + k * (dx * Math.sin(r) + dy * Math.cos(r)), h / 2 + 1, S - h / 2 - 1)
      cands.push({ x, y, box: { x0: x - w / 2, x1: x + w / 2, y0: y - h / 2, y1: y + h / 2 } })
    }
    const c = pick(cands, obstacles)
    keep({ kind: 'angle', of: a.joint, text, x: c.x, y: c.y, anchor: 'middle', baseline: 'central', box: c.box, penalty: c.penalty })
  }

  // level labels: at an edge of the image, just above or below their line
  const levels = shapes.filter((s): s is Extract<StillShape, { kind: 'level' }> => s.kind === 'level' && s.y * S > -2 && s.y * S < S + 2)
  for (const l of [...levels].sort((a, b) => a.y - b.y)) {
    const text = levelText(l.at)
    const w = textWidth(text, font) + 2 * HALO
    const y0 = l.y * S
    const row = font + 5
    const edges = rtl ? (['end', 'start'] as const) : (['start', 'end'] as const)
    const cands = []
    for (const [dy, edge] of [
      [-5, 0],
      [font + 3, 0],
      [-5, 1],
      [font + 3, 1],
      [-5 - row, 0],
      [font + 3 + row, 0],
      [-5 - row, 1],
      [font + 3 + row, 1],
    ] as const) {
      const anchor = edges[edge]
      const x = anchor === 'start' ? EDGE : S - EDGE
      const y = clamp(y0 + dy, font + 2, S - 4)
      const x0 = anchor === 'start' ? x - HALO : x - w + HALO
      cands.push({ x, y, anchor, box: { x0, x1: x0 + w, y0: y - font * 0.8 - HALO, y1: y + font * 0.22 + HALO } })
    }
    const c = pick(cands, obstacles)
    keep({ kind: 'level', of: l.at, text, x: c.x, y: c.y, anchor: c.anchor, baseline: 'alphabetic', box: c.box, penalty: c.penalty })
  }
  return placed
}
