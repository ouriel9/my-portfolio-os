/**
 * The Compendium rows against the official 2024 tables (V3-SPEC §6.2, §12.1, decision 4).
 *
 * OFFICIAL is a transcription, made on 9 December 2026, of the rows as printed in
 *   https://pacompendium.com/wp-content/uploads/2025/02/1_2024-adult-compendium_1_2024.pdf
 * (code, MET, description; the same values appear on https://pacompendium.com/running/,
 * /sports/ and /conditioning-exercise/), and of the older-adult rows in
 *   https://pacompendium.com/wp-content/uploads/2024/02/2_2024-older-adult-compendium_1_2024.pdf
 * A row of compendium.ts may be `checked: true` only if it matches a row here.
 */
import { describe, expect, it } from 'vitest'
import {
  COMPENDIUM,
  COMPENDIUM_SOURCES,
  OLDER_ADULT,
  RUNNING_ANCHORS,
  RUN_SPEED_MAX_KMH,
  RUN_SPEED_MIN_KMH,
  compendiumRow,
  met60ToMet,
} from './compendium'

const OFFICIAL: Record<string, [met: number, description: string]> = {
  // 12 Running
  '12020': [7.5, 'Jogging, general, self-selected pace'],
  '12029': [7.8, 'Running 4.3 to 4.8 mph'],
  '12030': [8.5, 'Running, 5.0 to 5.2 mph (12 min/mile)'],
  '12045': [9.0, 'Running, 5.5 -5.8 mph'],
  '12050': [9.3, 'Running, 6-6.3 mph (10 min/mile)'],
  '12060': [10.5, 'Running, 6.7 mph (9 min/mile)'],
  '12070': [11.0, 'Running, 7 mph (8.5 min/mile)'],
  '12080': [11.8, 'Running, 7.5 mph (8 min/mile)'],
  '12090': [12.0, 'Running, 8 mph (7.5 min/mile)'],
  '12100': [12.5, 'Running, 8.6 mph (7 min/mile)'],
  '12110': [13.0, 'Running, 9 mph (6.5 min/mile)'],
  '12130': [16.8, 'Running, 11 mph (5.5 min/mile)'],
  // 15 Sports
  '15550': [12.3, 'Rope jumping, fast pace, 120-160 skips/min'],
  '15551': [11.8, 'Rope jumping, moderate pace, general, 100 to 120 skips/min, 2 foot skip, plain bounce'],
  '15552': [8.3, 'Rope jumping, slow pace, < 100 skips/min, 2 foot skip, rhythm bounce'],
  '15554': [10.0, 'Rope jumping, double under or more'],
  '15675': [6.8, 'Tennis, general, moderate effort'],
  '15680': [6.0, 'Tennis, doubles (Taylor Code 430)'],
  '15685': [4.5, 'Tennis, doubles'],
  '15690': [8.0, 'Tennis, singles (Taylor Code 420)'],
  // 02 Conditioning exercise
  '02050': [
    6.0,
    'Resistance (weight lifting – free weight, nautilus or universal-type), power lifting or body building, vigorous effort (Taylor Code 210)',
  ],
  '02054': [3.5, 'Resistance (weight) training, multiple exercises, 8-15 reps at varied resistance'],
  '02101': [2.3, 'Stretching, mild'],
  // Older Adult Compendium (MET60)
  '1202860': [8.5, 'Running, 3.6 mph (17 min/mile)'],
  '1207060': [15.8, 'Running, 7 mph (8.5 min/mile)'],
  '0205460': [4.3, 'Resistance (weight) training, multiple exercises, 8-15 repetitions at varied resistance'],
}

const rows = [...Object.values(COMPENDIUM), ...Object.values(OLDER_ADULT)]

describe('Compendium rows vs the official 2024 tables', () => {
  it('every checked row matches the official code, MET and description', () => {
    for (const r of rows.filter((x) => x.checked)) {
      expect(r.code, r.description).not.toBeNull()
      const official = OFFICIAL[r.code!]
      expect(official, `code ${r.code} not in the official transcription`).toBeDefined()
      expect(r.met, r.code!).toBe(official[0])
      expect(r.description, r.code!).toBe(official[1])
    }
  })

  it('only design rows (no code) are unchecked, and they are the "other" intensities', () => {
    const unchecked = rows.filter((x) => !x.checked)
    expect(unchecked.map((r) => r.met)).toEqual([2.5, 4.5, 7.0])
    expect(unchecked.every((r) => r.code == null && r.edition === 'design')).toBe(true)
  })

  it('the §6.2 values', () => {
    expect(COMPENDIUM.jogGeneral.met).toBe(7.5)
    expect(COMPENDIUM.tennisSingles.met).toBe(8.0)
    expect(COMPENDIUM.tennisGeneralModerate.met).toBe(6.8)
    expect(COMPENDIUM.tennisDoubles.met).toBe(6.0)
    expect(COMPENDIUM.tennisDoublesLight.met).toBe(4.5)
    expect([COMPENDIUM.ropeDoubleUnder.met, COMPENDIUM.ropeFast.met, COMPENDIUM.ropeModerate.met, COMPENDIUM.ropeSlow.met]).toEqual([10.0, 12.3, 11.8, 8.3])
    expect(COMPENDIUM.stretchingMild.met).toBe(2.3)
  })

  it('the running anchors are §6.2: mph × 1.609344 to 2 decimals, in order', () => {
    expect(RUNNING_ANCHORS.map((a) => [a.kmh, a.met, a.code])).toEqual([
      [7.32, 7.8, '12029'],
      [8.21, 8.5, '12030'],
      [9.9, 9.3, '12050'],
      [11.27, 11.0, '12070'],
      [12.07, 11.8, '12080'],
      [12.87, 12.0, '12090'],
      [13.84, 12.5, '12100'],
      [14.48, 13.0, '12110'],
      [17.7, 16.8, '12130'],
    ])
    expect([RUN_SPEED_MIN_KMH, RUN_SPEED_MAX_KMH]).toEqual([7.32, 17.7])
    for (let i = 1; i < RUNNING_ANCHORS.length; i++) {
      expect(RUNNING_ANCHORS[i].kmh).toBeGreaterThan(RUNNING_ANCHORS[i - 1].kmh)
      expect(RUNNING_ANCHORS[i].met).toBeGreaterThan(RUNNING_ANCHORS[i - 1].met)
    }
  })

  it('looks rows up by code and converts MET60', () => {
    expect(compendiumRow('15690')?.met).toBe(8)
    expect(compendiumRow('99999')).toBeUndefined()
    expect(met60ToMet(OLDER_ADULT.run7_0mph.met)).toBeCloseTo(12.19, 2)
    expect(COMPENDIUM_SOURCES.adultPdf).toMatch(/^https:\/\/pacompendium\.com\//)
  })
})
