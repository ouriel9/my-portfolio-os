import { describe, expect, it } from 'vitest'
import { PULLEY_HEIGHTS } from '@/core/types'
import { angleDirection, arcPath, arrowHead, crossesZero, formatDegrees, labelAnchor, PULLEY_FRACTION, pathGeometry, polar, tempoShares, tempoTotal, TOWER_FRACTION } from './geometry'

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
})
