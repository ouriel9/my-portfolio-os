/**
 * Pure geometry for the cue diagrams (tested in geometry.test.ts).
 *
 * Angles are MATH degrees at a vertex: 0 = east (screen right), 90 = north (screen up),
 * counter-clockwise positive. SVG y grows downward, so `polar` flips the sine.
 * Physical geometry is never mirrored in RTL (a 30° bench is the same picture in both languages);
 * only text and timelines follow the reading direction.
 */
import type { AngleSubject, PathShape, PulleyHeight } from '@/core/types'

export interface Pt {
  x: number
  y: number
}

const rad = (deg: number) => (deg * Math.PI) / 180
const r2 = (n: number) => Math.round(n * 100) / 100 || 0

/** Point at `r` from (cx, cy) in direction `deg` (math degrees). */
export function polar(cx: number, cy: number, r: number, deg: number): Pt {
  return { x: r2(cx + r * Math.cos(rad(deg))), y: r2(cy - r * Math.sin(rad(deg))) }
}

/**
 * SVG arc from direction a0 to a1 around (cx, cy), the short way when |a1 − a0| ≤ 180
 * (always counter-clockwise from the smaller to the larger angle).
 */
export function arcPath(cx: number, cy: number, r: number, a0: number, a1: number): string {
  const lo = Math.min(a0, a1)
  const hi = Math.max(a0, a1)
  const p0 = polar(cx, cy, r, lo)
  const p1 = polar(cx, cy, r, hi)
  const large = hi - lo > 180 ? 1 : 0
  // Counter-clockwise in math terms = sweep-flag 0 in SVG's y-down space.
  return `M ${p0.x} ${p0.y} A ${r} ${r} 0 ${large} 0 ${p1.x} ${p1.y}`
}

/** Closed pie slice between a0 and a1 (a range band). */
export function wedgePath(cx: number, cy: number, r: number, a0: number, a1: number): string {
  return `M ${cx} ${cy} L ${arcPath(cx, cy, r, a0, a1).slice(2)} Z`
}

/**
 * The direction (math degrees) of the measured element for a diagram value, and the direction
 * of the reference it is measured from (see docs/V2-CONTRACTS.md §3 "angle"):
 *  - bench: pivot at the seat end, backrest rising to the left; reference = horizontal (left).
 *  - torso: hip pivot, the lifter faces right; 0 = upright (north), + leans forward (right).
 *  - joint: segment A points left, B opens by the interior angle (180 = straight, pointing right).
 *  - cable: from the hands, the cable rises (+) to the right toward the pulley; reference = horizontal.
 */
export function angleDirection(subject: AngleSubject, value: number): { element: number; reference: number } {
  switch (subject) {
    case 'bench':
      return { element: 180 - clamp(value, 0, 90), reference: 180 }
    case 'torso':
      return { element: 90 - clamp(value, -90, 90), reference: 90 }
    case 'joint':
      return { element: 180 - clamp(value, 0, 180), reference: 180 }
    case 'cable':
      return { element: clamp(value, -90, 90), reference: 0 }
  }
}

export const clamp = (v: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, v))

/** "65°", "15–30°" (ascending magnitudes); a minus is U+2212. */
export function formatDegrees(from: number, to: number, signed = false): string {
  const f = (n: number) => {
    const v = Math.round(n * 10) / 10
    const s = String(Math.abs(v))
    return signed && v < 0 ? `−${s}` : s
  }
  if (from === to) return `${f(from)}°`
  const lo = Math.min(from, to)
  const hi = Math.max(from, to)
  if (!signed) {
    // Magnitudes on one side of zero ("10–20°" for −20…−10).
    const a = Math.min(Math.abs(lo), Math.abs(hi))
    const b = Math.max(Math.abs(lo), Math.abs(hi))
    return a === b ? `${f(a)}°` : `${f(a)}–${f(b)}°`
  }
  return `${f(lo)}–${f(hi)}°`
}

/** A range that crosses the reference (e.g. a torso rocking from 3° back to 12° forward). */
export const crossesZero = (from: number, to: number) => Math.min(from, to) < 0 && Math.max(from, to) > 0

/** The words for the two sides of a signed angle (torso: back / forward; cable: below / above). */
export interface AngleSideWords {
  forward: string
  back: string
  above: string
  below: string
}

/**
 * An angle diagram's degrees in words, for its accessible name. Torso and cable angles say their
 * side, so −20 reads "20° back" and never just "20°": "10–20° back", "15° below horizontal",
 * "3° back – 12° forward". Bench and joint angles have no side ("65°", "30–45°").
 */
export function angleValueText(subject: AngleSubject, from: number, to: number, words: AngleSideWords): string {
  const lo = Math.min(from, to)
  const hi = Math.max(from, to)
  const sides = subject === 'torso' ? [words.back, words.forward] : subject === 'cable' ? [words.below, words.above] : null
  if (!sides) return formatDegrees(lo, hi)
  const [neg, pos] = sides
  if (crossesZero(lo, hi)) return `${formatDegrees(lo, lo)} ${neg} – ${formatDegrees(hi, hi)} ${pos}`
  const deg = formatDegrees(lo, hi)
  // One side of zero (0 itself counts with the side the range reaches into).
  if (lo < 0) return `${deg} ${neg}`
  if (hi > 0) return `${deg} ${pos}`
  return deg
}

/** Where a text label sits around a vertex at `deg`: anchor + a small baseline nudge. */
export function labelAnchor(deg: number): { anchor: 'start' | 'middle' | 'end'; dy: number } {
  const c = Math.cos(rad(deg))
  const s = Math.sin(rad(deg))
  const anchor = c > 0.35 ? 'start' : c < -0.35 ? 'end' : 'middle'
  // Labels below the vertex hang from their top edge, above it sit on their baseline.
  const dy = s > 0.35 ? 0 : s < -0.35 ? 0.8 : 0.35
  return { anchor, dy }
}

/** Bounding box of points, padded; returns an SVG viewBox string and its size. */
export function viewBoxOf(points: Pt[], pad: number | { x: number; y: number }): { viewBox: string; w: number; h: number; x: number; y: number } {
  const px = typeof pad === 'number' ? pad : pad.x
  const py = typeof pad === 'number' ? pad : pad.y
  const xs = points.map((p) => p.x)
  const ys = points.map((p) => p.y)
  const x = Math.floor(Math.min(...xs) - px)
  const y = Math.floor(Math.min(...ys) - py)
  const w = Math.ceil(Math.max(...xs) + px) - x
  const h = Math.ceil(Math.max(...ys) + py) - y
  return { viewBox: `${x} ${y} ${w} ${h}`, w, h, x, y }
}

/** Arrowhead triangle at `tip`, pointing along (dx, dy) (SVG space). */
export function arrowHead(tip: Pt, dx: number, dy: number, size = 10): string {
  const len = Math.hypot(dx, dy) || 1
  const ux = dx / len
  const uy = dy / len
  const bx = tip.x - ux * size
  const by = tip.y - uy * size
  const w = size * 0.55
  const a = { x: r2(bx - uy * w), y: r2(by + ux * w) }
  const b = { x: r2(bx + uy * w), y: r2(by - ux * w) }
  return `${r2(tip.x)},${r2(tip.y)} ${a.x},${a.y} ${b.x},${b.y}`
}

/* ───────────────────────── angle scenes ───────────────────────── */

export type Posture = 'stand' | 'sit' | 'hang'

/** How a torso figure's legs are drawn, from the exercise (no seat for a standing press). */
export function postureFor(exerciseId: string): Posture {
  if (/(^|-)seated(-|$)|lat-pulldown|leg-extension|machine|preacher/.test(exerciseId)) return 'sit'
  if (/dip|hanging|pull-up|chin-up/.test(exerciseId)) return 'hang'
  return 'stand'
}

export interface AngleFrame {
  /** Radius of a single angle's arc and of a range's band. */
  arc: { r: number; band: number }
  /** Distance from the vertex to the end of the measured element. */
  tip: number
  /** What the drawing covers (the viewBox holds these). */
  points: Pt[]
}

/**
 * The fixed geometry of each angle scene, vertex at (0, 0), the measured element at direction
 * `d` (AngleDiagram draws it; this is what the viewBox must hold).
 */
export function angleFrame(subject: AngleSubject, d: number, posture: Posture): AngleFrame {
  switch (subject) {
    case 'bench':
      return {
        arc: { r: 48, band: 88 },
        tip: 104,
        points: [polar(0, 0, 104, d), { x: -112, y: 0 }, { x: 76, y: 0 }, { x: 0, y: 52 }, polar(0, 0, 100, 180), polar(0, 0, 100, 90)],
      }
    case 'torso':
      return {
        // The band sits past the head, where the range stays visible beside a thick torso.
        arc: { r: 46, band: 122 },
        tip: 124,
        points: [
          polar(0, 0, 96, d),
          polar(0, 0, 78, d),
          { x: 0, y: -116 },
          { x: -46, y: posture === 'sit' ? 56 : 96 },
          { x: posture === 'sit' ? 96 : 70, y: 0 },
          polar(0, 0, 100, 90 + 35),
          polar(0, 0, 100, 90 - 35),
        ],
      }
    case 'joint':
      return {
        arc: { r: 40, band: 72 },
        tip: 96,
        // The whole upper half-circle, so every joint angle (and both sides of a compare) gets
        // the same box; its labels are placed inside it.
        points: [{ x: -96, y: 0 }, { x: 96, y: 0 }, polar(0, 0, 96, 90), polar(0, 0, 96, d), { x: 0, y: 12 }],
      }
    case 'cable':
      return {
        arc: { r: 62, band: 108 },
        tip: 162,
        points: [{ x: -14, y: 0 }, { x: 160, y: 0 }, polar(0, 0, 150, d), polar(0, 0, 60, d + 30), polar(0, 0, 60, d - 30)],
      }
  }
}

/** A joint angle closer than this to segment A has no room for its label between the limbs. */
const JOINT_TIGHT = 55

export interface AngleLayout {
  subject: AngleSubject
  lo: number
  hi: number
  single: boolean
  /** Torso and cable angles have a side (− back / below, + forward / above). */
  signed: boolean
  /** The direction (math degrees) of a diagram value. */
  dir: (value: number) => number
  /** The reference direction (horizontal / vertical / segment A). */
  ref: number
  /** A range's edge nearest the reference, when a thin arc should show what it is measured from. */
  measure: number | null
  frame: AngleFrame
  labels: TextBox[]
  /** Frame points plus a range's end points. */
  points: Pt[]
}

/**
 * Everything about an angle diagram except the drawing: directions, the reference, where the
 * degree labels go, and the points the viewBox must hold.
 * Labels: a single angle inside its arc (beside the element when the angle is small); a joint
 * range the same way, from its near edge, so it stays inside the half-circle; other ranges past
 * the element's tip, where nothing else is drawn; a range that crosses zero (a torso rocking 3°
 * back to 12° forward) gets a number at each end.
 * A joint closed to under 55° leaves no room between the two limbs: its label goes past the
 * element's tip too (push-up 30–45°, dumbbell bench press 45–60°).
 */
export function angleLayout(spec: { subject: AngleSubject; from: number; to: number }, posture: Posture): AngleLayout {
  const { subject } = spec
  const lo = Math.min(spec.from, spec.to)
  const hi = Math.max(spec.from, spec.to)
  const single = lo === hi
  const signed = subject === 'torso' || subject === 'cable'
  const dir = (v: number) => angleDirection(subject, v).element
  const ref = angleDirection(subject, (lo + hi) / 2).reference
  const frame = angleFrame(subject, dir((lo + hi) / 2), posture)
  const crosses = signed && crossesZero(lo, hi)
  const near = Math.abs(dir(lo) - ref) <= Math.abs(dir(hi) - ref) ? dir(lo) : dir(hi)
  const measure = single || crosses || Math.abs(near - ref) < 6 ? null : near

  const inside = (d: number, text: string): TextBox => {
    const gap = d - ref
    const at = Math.abs(gap) < 30 ? d + (gap >= 0 ? 22 : -22) : (d + ref) / 2
    return { at: polar(0, 0, frame.arc.r + 12, at), deg: at, text }
  }
  const past = (d: number, text: string): TextBox => ({ at: polar(0, 0, frame.tip + 14, d), deg: d, text })
  // A nearly closed joint: no room between the two limbs.
  const closed = subject === 'joint' && Math.abs(near - ref) < JOINT_TIGHT

  const labels: TextBox[] = []
  if (single) labels.push(closed ? past(dir(lo), formatDegrees(lo, lo)) : inside(dir(lo), formatDegrees(lo, lo)))
  else if (crosses) labels.push(past(dir(lo), formatDegrees(lo, lo)), past(dir(hi), formatDegrees(hi, hi)))
  else if (subject === 'joint' && !closed) labels.push(inside(near, formatDegrees(lo, hi)))
  else labels.push(past((dir(lo) + dir(hi)) / 2, formatDegrees(lo, hi)))

  const points = single ? frame.points : [...frame.points, polar(0, 0, frame.tip, dir(lo)), polar(0, 0, frame.tip, dir(hi))]
  return { subject, lo, hi, single, signed, dir, ref, measure, frame, labels, points }
}

/**
 * One viewBox for one or more angle layouts: the two sides of a compare pass both, so they are
 * drawn at the same scale (each side's box also holds the other's labels).
 */
export function angleBox(layouts: readonly AngleLayout[], opts: { containerPx: number; compact?: boolean }) {
  return fitViewBox(
    layouts.flatMap((l) => l.points),
    layouts.flatMap((l) => l.labels),
    { containerPx: opts.containerPx, maxHeightPx: opts.compact ? 160 : 220, fontPx: opts.compact ? 14 : 16, pad: 10 },
  )
}

/* ───────────────────────── pulley ───────────────────────── */

/**
 * Pulley height as a fraction of the lifter's standing height (floor = 0, top of the head = 1).
 * Anthropometric averages: knee ≈ 0.285, hip crease ≈ 0.5, navel ≈ 0.6, nipple line ≈ 0.72,
 * acromion ≈ 0.82; above-shoulder ≈ 5–12 cm over it; a crossover tower ≈ 1.2× a person.
 */
export const PULLEY_FRACTION: Record<PulleyHeight, number> = {
  floor: 0.045,
  shin: 0.16,
  knee: 0.285,
  hip: 0.5,
  navel: 0.6,
  chest: 0.72,
  shoulder: 0.82,
  'above-shoulder': 0.875,
  forehead: 0.935,
  'above-head': 1.05,
  top: 1.17,
}

/** Tower height as a fraction of the lifter's height. */
export const TOWER_FRACTION = 1.22

/* ───────────────────────── path ───────────────────────── */

export interface PathGeometry {
  d: string
  start: Pt
  end: Pt
  /** Direction of travel at the end (SVG space), for the arrowhead. */
  endDir: { dx: number; dy: number }
  /** Direction away from the start, for a second arrowhead on two-way paths. */
  startDir?: { dx: number; dy: number }
  /** Faint reference lines (plumb line, radius lines). */
  guides: string[]
  /** Pivot of an arc. */
  pivot?: Pt
  twoWay?: boolean
}

/** The hand / bar path shapes in a 200 × 200 box. */
export function pathGeometry(shape: PathShape): PathGeometry {
  switch (shape) {
    case 'vertical':
      return {
        d: 'M 100 166 L 100 34',
        start: { x: 100, y: 166 },
        end: { x: 100, y: 34 },
        endDir: { dx: 0, dy: -1 },
        startDir: { dx: 0, dy: 1 },
        guides: ['M 100 190 L 100 10'],
        twoWay: true,
      }
    case 'j-curve': {
      // Bench press: from the lower chest the bar drifts back toward the shoulders, then finishes
      // straight up over them (the hook of the J at the bottom, the stem at the top).
      return {
        d: 'M 128 168 C 126 128, 84 112, 82 72 L 82 36',
        start: { x: 128, y: 168 },
        end: { x: 82, y: 36 },
        endDir: { dx: 0, dy: -1 },
        guides: ['M 82 190 L 82 12'],
      }
    }
    case 'arc': {
      const c = { x: 100, y: 150 }
      const a0 = 160
      const a1 = 20
      const s = polar(c.x, c.y, 92, a0)
      const e = polar(c.x, c.y, 92, a1)
      // Tangent at the end of a clockwise (on screen) sweep from a0 to a1.
      const t = rad(a1)
      return {
        d: `M ${s.x} ${s.y} A 92 92 0 0 1 ${e.x} ${e.y}`,
        start: s,
        end: e,
        endDir: { dx: r2(Math.sin(t)), dy: r2(Math.cos(t)) },
        guides: [`M ${c.x} ${c.y} L ${s.x} ${s.y}`, `M ${c.x} ${c.y} L ${e.x} ${e.y}`],
        pivot: c,
      }
    }
    case 'diagonal':
      return {
        d: 'M 58 162 L 142 38',
        start: { x: 58, y: 162 },
        end: { x: 142, y: 38 },
        endDir: { dx: 84, dy: -124 },
        guides: ['M 58 186 L 58 20'],
      }
  }
}

/* ───────────────────────── tempo ───────────────────────── */

/** Total seconds of a rep, to one decimal. */
export function tempoTotal(phases: ReadonlyArray<{ sec: number }>): number {
  return Math.round(phases.reduce((s, p) => s + Math.max(0, p.sec), 0) * 10) / 10
}

/**
 * Relative widths (flex-grow) of the tempo segments: proportional to seconds, but no segment
 * narrower than `minShare` of the whole, so a 0.3 s phase still has room for its label.
 */
export function tempoShares(phases: ReadonlyArray<{ sec: number }>, minShare = 0.14): number[] {
  const total = tempoTotal(phases)
  if (!phases.length) return []
  if (total <= 0) return phases.map(() => 1 / phases.length)
  const raw = phases.map((p) => Math.max(0, p.sec) / total)
  const floor = Math.min(minShare, 1 / phases.length)
  const small = raw.map((s) => s < floor)
  const fixed = small.filter(Boolean).length * floor
  const restRaw = raw.reduce((s, v, i) => (small[i] ? s : s + v), 0)
  return raw.map((s, i) => (small[i] ? floor : restRaw > 0 ? (s / restRaw) * (1 - fixed) : 0)).map((s) => Math.round(s * 1000) / 1000)
}

/* ───────────────────────── fitting text into a drawing ───────────────────────── */

export interface TextBox {
  at: Pt
  deg: number
  text: string
}

/** The box a label's text covers at `fontSize` viewbox units (estimated glyph widths). */
export function labelBox(l: TextBox, fontSize: number): { x0: number; y0: number; x1: number; y1: number } {
  const { anchor, dy } = labelAnchor(l.deg)
  const w = l.text.length * fontSize * 0.58
  const x0 = anchor === 'start' ? l.at.x : anchor === 'end' ? l.at.x - w : l.at.x - w / 2
  const y0 = l.at.y + dy * fontSize - 0.78 * fontSize
  return { x0, y0, x1: x0 + w, y1: y0 + fontSize }
}

/**
 * A viewBox that holds the drawing's points AND its labels drawn at `fontPx` CSS pixels, for a
 * drawing shown `containerPx` wide and at most `maxHeightPx` tall. The text size in viewbox units
 * depends on the scale, which depends on the box, so it settles in a few rounds.
 * Returns the box, the label font size in units (`fontSize`) and the CSS width to give the <svg>.
 */
export function fitViewBox(
  points: Pt[],
  labels: TextBox[],
  opts: { containerPx: number; maxHeightPx: number; fontPx: number; pad: number },
): { x: number; y: number; w: number; h: number; fontSize: number; widthPx: number } {
  const container = opts.containerPx > 0 ? opts.containerPx : 300
  let box = viewBoxOf(points, opts.pad)
  let fontSize = opts.fontPx
  let widthPx = container
  for (let round = 0; round < 5; round++) {
    widthPx = Math.min(container, (opts.maxHeightPx * box.w) / box.h)
    fontSize = (opts.fontPx * box.w) / widthPx
    const all = [...points]
    for (const l of labels) {
      const b = labelBox(l, fontSize)
      all.push({ x: b.x0, y: b.y0 }, { x: b.x1, y: b.y1 })
    }
    const next = viewBoxOf(all, opts.pad)
    if (next.w === box.w && next.h === box.h && next.x === box.x && next.y === box.y) break
    box = next
  }
  return { x: box.x, y: box.y, w: box.w, h: box.h, fontSize: r2(fontSize), widthPx: Math.round(widthPx) }
}
