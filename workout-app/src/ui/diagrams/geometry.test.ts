import { describe, expect, it } from 'vitest'
import { PULLEY_HEIGHTS } from '@/core/types'
import { angleBox, angleDirection, angleLayout, angleValueText, arcPath, arrowHead, crossesZero, formatDegrees, labelAnchor, labelBox, PULLEY_FRACTION, pathGeometry, polar, tempoShares, tempoTotal, TOWER_FRACTION, type Pt } from './geometry'

describe('diagram geometry', () => {
  it('maps math degrees to SVG space (y down)', () => {
    expect(polar(0, 0, 10, 0)).toEqual({ x: 10, y: 0 })
    expect(polar(0, 0, 10, 90)).toEqual({ x: 0, y: -10 })
    expect(polar(0, 0, 10, 180)).toEqual({ x: -10, y: 0 })
  })

  it('draws the short arc counter-clockwise from the smaller angle', () => {
    expect(arcPath(0, 0, 10, 90, 0)).toBe('M 10 0 A 10 10 0 0 0 0 -10')
    expect(arcPath(0, 0, 10, 0, 180)).toBe('M 10 0 A 10 10 0 0 0 -10 0')
  })

  it('places each angle subject on its reference', () => {
    expect(angleDirection('bench', 0)).toEqual({ element: 180, reference: 180 })
    expect(angleDirection('bench', 65).element).toBe(115)
    expect(angleDirection('bench', 120).element).toBe(90) // clamped to upright
    expect(angleDirection('torso', 0)).toEqual({ element: 90, reference: 90 })
    expect(angleDirection('torso', 15).element).toBe(75) // forward = toward screen right
    expect(angleDirection('torso', -10).element).toBe(100)
    expect(angleDirection('joint', 180).element).toBe(0) // straight
    expect(angleDirection('joint', 90).element).toBe(90)
    expect(angleDirection('cable', 20)).toEqual({ element: 20, reference: 0 })
  })

  it('formats degrees with an en dash and a true minus', () => {
    expect(formatDegrees(65, 65)).toBe('65°')
    expect(formatDegrees(30, 15)).toBe('15–30°')
    expect(formatDegrees(-20, -10)).toBe('10–20°')
    expect(formatDegrees(0, -10)).toBe('0–10°')
    expect(formatDegrees(-5, 0, true)).toBe('−5–0°')
    expect(formatDegrees(-3, -3)).toBe('3°')
    expect(crossesZero(12, -3)).toBe(true)
    expect(crossesZero(0, -10)).toBe(false)
  })

  it('anchors labels away from the vertex', () => {
    expect(labelAnchor(0).anchor).toBe('start')
    expect(labelAnchor(180).anchor).toBe('end')
    expect(labelAnchor(90).anchor).toBe('middle')
  })

  it('orders pulley heights low → high and keeps them on the tower', () => {
    const f = PULLEY_HEIGHTS.map((h) => PULLEY_FRACTION[h])
    expect([...f].sort((a, b) => a - b)).toEqual(f)
    expect(Math.max(...f)).toBeLessThan(TOWER_FRACTION)
    expect(PULLEY_FRACTION['above-shoulder']).toBeGreaterThan(PULLEY_FRACTION.shoulder)
    expect(PULLEY_FRACTION['above-shoulder']).toBeLessThan(PULLEY_FRACTION.forehead)
  })

  it('has a path for every shape, ending in an arrow', () => {
    for (const shape of ['vertical', 'j-curve', 'arc', 'diagonal'] as const) {
      const g = pathGeometry(shape)
      expect(g.d.startsWith('M')).toBe(true)
      expect(Math.hypot(g.endDir.dx, g.endDir.dy)).toBeGreaterThan(0)
    }
    expect(pathGeometry('vertical').twoWay).toBe(true)
    expect(pathGeometry('arc').pivot).toBeDefined()
    expect(arrowHead({ x: 0, y: 0 }, 0, -1, 10)).toBe('0,0 5.5,10 -5.5,10')
  })

  it('sizes tempo segments by seconds with a floor for short phases', () => {
    const phases = [{ sec: 1 }, { sec: 0.5 }, { sec: 2.5 }]
    expect(tempoTotal(phases)).toBe(4)
    const s = tempoShares(phases)
    expect(s.reduce((a, b) => a + b, 0)).toBeCloseTo(1, 2)
    expect(s[1]).toBeCloseTo(0.14, 2)
    expect(s[2]).toBeGreaterThan(s[0])
    expect(tempoShares([{ sec: 0 }, { sec: 0 }])).toEqual([0.5, 0.5])
  })

  it('draws both sides of a joint compare at one scale', () => {
    // cable-reverse-fly: arms almost straight (165–170°) vs bent to 100°.
    const good = angleLayout({ subject: 'joint', from: 165, to: 170 }, 'stand')
    const bad = angleLayout({ subject: 'joint', from: 100, to: 100 }, 'stand')
    for (const containerPx of [156, 182, 328]) {
      for (const compact of [true, false]) {
        const a = angleBox([good, bad], { containerPx, compact })
        const b = angleBox([bad, good], { containerPx, compact })
        expect(b).toEqual(a)
        // The joint labels stay inside the half-circle, so each side alone has that same box too.
        expect(angleBox([good], { containerPx, compact })).toEqual(a)
        expect(angleBox([bad], { containerPx, compact })).toEqual(a)
      }
    }
    // A range label sits inside the angle it names, not past the element's tip.
    const [label] = good.labels
    expect(Math.hypot(label.at.x, label.at.y)).toBeLessThan(good.frame.tip)
  })

  it('gives any compare pair one viewBox whichever side asks', () => {
    const pairs = [
      [{ subject: 'torso', from: 0, to: -10 }, { subject: 'torso', from: 0, to: -30 }],
      [{ subject: 'torso', from: 12, to: -3 }, { subject: 'torso', from: 25, to: -20 }],
      [{ subject: 'bench', from: 30, to: 30 }, { subject: 'bench', from: 45, to: 45 }],
      [{ subject: 'joint', from: 45, to: 60 }, { subject: 'joint', from: 90, to: 90 }],
    ] as const
    for (const [g, b] of pairs) {
      const lg = angleLayout(g, 'sit')
      const lb = angleLayout(b, 'sit')
      expect(angleBox([lg, lb], { containerPx: 160, compact: true })).toEqual(angleBox([lb, lg], { containerPx: 160, compact: true }))
    }
  })

  it('names the side of a signed angle', () => {
    const en = { forward: 'forward', back: 'back', above: 'above horizontal', below: 'below horizontal' }
    const he = { forward: 'קדימה', back: 'אחורה', above: 'מעל קו האופק', below: 'מתחת לקו האופק' }
    // standing-overhead-press "bad": leaning back.
    expect(angleValueText('torso', -20, -20, en)).toBe('20° back')
    expect(angleValueText('torso', -20, -20, he)).toBe('20° אחורה')
    // lat-pulldown, face-pull "good": a range on the back side (0 goes with it).
    expect(angleValueText('torso', -20, -10, en)).toBe('10–20° back')
    expect(angleValueText('torso', 0, -10, en)).toBe('0–10° back')
    expect(angleValueText('torso', 15, 15, en)).toBe('15° forward')
    expect(angleValueText('torso', 0, 0, en)).toBe('0°')
    expect(angleValueText('torso', 12, -3, en)).toBe('3° back – 12° forward')
    expect(angleValueText('cable', -15, -15, en)).toBe('15° below horizontal')
    expect(angleValueText('cable', -15, -15, he)).toBe('15° מתחת לקו האופק')
    expect(angleValueText('cable', 10, 25, en)).toBe('10–25° above horizontal')
    expect(angleValueText('cable', -10, 20, he)).toBe('10° מתחת לקו האופק – 20° מעל קו האופק')
    // No side for bench and joint angles.
    expect(angleValueText('bench', 30, 45, en)).toBe('30–45°')
    expect(angleValueText('joint', 90, 90, he)).toBe('90°')
  })

  it('keeps a joint label clear of the limbs when the joint is nearly closed', () => {
    const LIMB_HALF = 5.5 // half of AngleDiagram's limb stroke
    const hits = (a: Pt, b: Pt, box: { x0: number; y0: number; x1: number; y1: number }) => {
      for (let i = 0; i <= 200; i++) {
        const x = a.x + ((b.x - a.x) * i) / 200
        const y = a.y + ((b.y - a.y) * i) / 200
        if (x > box.x0 - LIMB_HALF && x < box.x1 + LIMB_HALF && y > box.y0 - LIMB_HALF && y < box.y1 + LIMB_HALF) return true
      }
      return false
    }
    const o = { x: 0, y: 0 }
    // push-up 30–45° (vs 90°), dumbbell bench press 45–60° (vs 90°), a hanging leg raise 70–90°,
    // and closed single angles.
    const cases = [
      [{ subject: 'joint', from: 30, to: 45 }, { subject: 'joint', from: 90, to: 90 }],
      [{ subject: 'joint', from: 45, to: 60 }, { subject: 'joint', from: 90, to: 90 }],
      [{ subject: 'joint', from: 90, to: 70 }, null],
      [{ subject: 'joint', from: 10, to: 25 }, null],
      [{ subject: 'joint', from: 35, to: 35 }, null],
      [{ subject: 'joint', from: 20, to: 20 }, null],
    ] as const
    for (const [spec, peer] of cases) {
      const l = angleLayout(spec, 'stand')
      const layouts = peer ? [l, angleLayout(peer, 'stand')] : [l]
      for (const containerPx of [156, 182, 328]) {
        for (const compact of [true, false]) {
          const { fontSize } = angleBox(layouts, { containerPx, compact })
          const box = labelBox(l.labels[0], fontSize)
          const where = `${spec.from}–${spec.to} at ${containerPx}px${compact ? ' compact' : ''}`
          // Segment A, the element at the middle, and the range's edge lines.
          expect(hits(o, { x: -96, y: 0 }, box), `segment A, ${where}`).toBe(false)
          expect(hits(o, polar(0, 0, 96, l.dir((l.lo + l.hi) / 2)), box), `element, ${where}`).toBe(false)
          if (!l.single) {
            expect(hits(o, polar(0, 0, 96, l.dir(l.lo)), box), `low edge, ${where}`).toBe(false)
            expect(hits(o, polar(0, 0, 96, l.dir(l.hi)), box), `high edge, ${where}`).toBe(false)
          }
        }
      }
    }
  })
})
