/**
 * MET values Spotter uses (V3-SPEC §6.2), each with its official Compendium code and a `checked`
 * flag. Estimates are computed on read from this table (never stored), so a corrected row fixes
 * every old entry too.
 *
 * Verified on 9 December 2026 against the official 2024 Adult Compendium of Physical Activities
 * (Herrmann SD et al., J Sport Health Sci 2024; covers ages 19–59), at two official sources that
 * agree row for row:
 *  - the PDF: https://pacompendium.com/wp-content/uploads/2025/02/1_2024-adult-compendium_1_2024.pdf
 *    (linked from https://pacompendium.com/adult-compendium/);
 *  - the activity pages: https://pacompendium.com/running/ (codes 12xxx),
 *    https://pacompendium.com/sports/ (15xxx), https://pacompendium.com/conditioning-exercise/ (02xxx).
 * The older-adult rows (ages 60+) come from the 2024 Older Adult Compendium PDF:
 *   https://pacompendium.com/wp-content/uploads/2024/02/2_2024-older-adult-compendium_1_2024.pdf
 * Every row marked `checked: true` was matched there (code, MET and description). The fixture
 * `compendium.test.ts` repeats the official values as transcribed, with the URL.
 *
 * Result of the check: every value the spec uses matched. 12029, 12030 and 12070 (third-party only
 * in the research) are official. 12060, "conflicting" in the research, reads 10.5 in both official
 * sources (the 2011 edition had 10.0); it stays out of the speed anchors because §6.2 leaves it out
 * (see RUNNING_ANCHOR_CODES).
 *
 * `checked: false` rows (the "other" intensities, which are design values with no code) are
 * labelled "approximate" in the calorie sheet (§6.2, decision 4).
 */

/** Which official table a row belongs to. */
export type CompendiumEdition = 'adult-2024' | 'older-adult-2024' | 'design'

export interface CompendiumRow {
  /** Official activity code: 5 digits (adult), 7 digits (older adult). null for a design value. */
  code: string | null
  /**
   * MET as printed. Adult rows: 1 MET = 3.5 ml/kg/min. Older-adult rows are MET60
   * (1 MET60 = 2.7 ml/kg/min): convert with `met60ToMet` before using them in `(MET − 1) × kg × h`.
   */
  met: number
  /** The official description, as printed (English). */
  description: string
  edition: CompendiumEdition
  /** Matched at the official source (PDF and activity page), 9 December 2026. */
  checked: boolean
  /** Running rows: the speed in mph (the midpoint of a printed range). */
  mph?: number
}

/** The URL of the official source each checked row was matched against. */
export const COMPENDIUM_SOURCES = {
  adultPdf: 'https://pacompendium.com/wp-content/uploads/2025/02/1_2024-adult-compendium_1_2024.pdf',
  running: 'https://pacompendium.com/running/',
  sports: 'https://pacompendium.com/sports/',
  conditioning: 'https://pacompendium.com/conditioning-exercise/',
  olderAdultPdf: 'https://pacompendium.com/wp-content/uploads/2024/02/2_2024-older-adult-compendium_1_2024.pdf',
} as const

const adult = (code: string, met: number, description: string, mph?: number): CompendiumRow => ({
  code,
  met,
  description,
  edition: 'adult-2024',
  checked: true,
  ...(mph != null ? { mph } : {}),
})

/**
 * The rows, keyed by a Spotter name. Codes and values: 2024 Adult Compendium (sources above).
 */
export const COMPENDIUM = {
  /* ── 12 Running (https://pacompendium.com/running/) ── */
  /** A run (or treadmill run) without distance or speed; also the floor below 7.32 km/h. */
  jogGeneral: adult('12020', 7.5, 'Jogging, general, self-selected pace'),
  run4_3to4_8mph: adult('12029', 7.8, 'Running 4.3 to 4.8 mph', 4.55),
  run5_0to5_2mph: adult('12030', 8.5, 'Running, 5.0 to 5.2 mph (12 min/mile)', 5.1),
  /** Verified, not an anchor in §6.2 (see RUNNING_ANCHOR_CODES). */
  run5_5to5_8mph: adult('12045', 9.0, 'Running, 5.5 -5.8 mph', 5.65),
  run6_0to6_3mph: adult('12050', 9.3, 'Running, 6-6.3 mph (10 min/mile)', 6.15),
  /** Verified (10.5 in the PDF and on the page); not an anchor in §6.2 (see RUNNING_ANCHOR_CODES). */
  run6_7mph: adult('12060', 10.5, 'Running, 6.7 mph (9 min/mile)', 6.7),
  run7_0mph: adult('12070', 11.0, 'Running, 7 mph (8.5 min/mile)', 7),
  run7_5mph: adult('12080', 11.8, 'Running, 7.5 mph (8 min/mile)', 7.5),
  run8_0mph: adult('12090', 12.0, 'Running, 8 mph (7.5 min/mile)', 8),
  run8_6mph: adult('12100', 12.5, 'Running, 8.6 mph (7 min/mile)', 8.6),
  run9_0mph: adult('12110', 13.0, 'Running, 9 mph (6.5 min/mile)', 9),
  run11_0mph: adult('12130', 16.8, 'Running, 11 mph (5.5 min/mile)', 11),

  /* ── 15 Sports (https://pacompendium.com/sports/) ── */
  tennisSingles: adult('15690', 8.0, 'Tennis, singles (Taylor Code 420)'),
  tennisGeneralModerate: adult('15675', 6.8, 'Tennis, general, moderate effort'),
  tennisDoubles: adult('15680', 6.0, 'Tennis, doubles (Taylor Code 430)'),
  tennisDoublesLight: adult('15685', 4.5, 'Tennis, doubles'),
  ropeFast: adult('15550', 12.3, 'Rope jumping, fast pace, 120-160 skips/min'),
  ropeModerate: adult('15551', 11.8, 'Rope jumping, moderate pace, general, 100 to 120 skips/min, 2 foot skip, plain bounce'),
  ropeSlow: adult('15552', 8.3, 'Rope jumping, slow pace, < 100 skips/min, 2 foot skip, rhythm bounce'),
  ropeDoubleUnder: adult('15554', 10.0, 'Rope jumping, double under or more'),

  /* ── 02 Conditioning exercise (https://pacompendium.com/conditioning-exercise/) ── */
  /** Stretch sessions (phase 4, §9.3). */
  stretchingMild: adult('02101', 2.3, 'Stretching, mild'),
  /** The lifting estimate's light end (core/energy MET_LIGHT). */
  resistanceMultiple: adult('02054', 3.5, 'Resistance (weight) training, multiple exercises, 8-15 reps at varied resistance'),
  /** The lifting estimate's vigorous end (core/energy MET_VIGOROUS). */
  resistanceVigorous: adult(
    '02050',
    6.0,
    'Resistance (weight lifting – free weight, nautilus or universal-type), power lifting or body building, vigorous effort (Taylor Code 210)',
  ),

  /* ── "Other" by intensity: design values (§6.2 [design]), no code, labelled approximate ── */
  otherLight: { code: null, met: 2.5, description: 'Other activity, light effort (Spotter design value)', edition: 'design', checked: false },
  otherModerate: { code: null, met: 4.5, description: 'Other activity, moderate effort (Spotter design value)', edition: 'design', checked: false },
  otherVigorous: { code: null, met: 7.0, description: 'Other activity, vigorous effort (Spotter design value)', edition: 'design', checked: false },
} as const satisfies Record<string, CompendiumRow>

export type CompendiumKey = keyof typeof COMPENDIUM

/**
 * The 2024 Older Adult Compendium (ages 60+) rows that touch Spotter's types. Values are MET60
 * (resting = 2.7 ml/kg/min). It has no tennis or jump-rope rows and only two running speeds, so
 * Spotter keeps the adult table for every estimate and flags an estimate for a lifter aged 60+
 * (`ActivityEnergy.ageNote`) instead of switching tables (§17 decision 7 asks for the age).
 */
export const OLDER_ADULT = {
  run3_6mph: { code: '1202860', met: 8.5, description: 'Running, 3.6 mph (17 min/mile)', edition: 'older-adult-2024', checked: true, mph: 3.6 },
  run7_0mph: { code: '1207060', met: 15.8, description: 'Running, 7 mph (8.5 min/mile)', edition: 'older-adult-2024', checked: true, mph: 7 },
  resistanceMultiple: {
    code: '0205460',
    met: 4.3,
    description: 'Resistance (weight) training, multiple exercises, 8-15 repetitions at varied resistance',
    edition: 'older-adult-2024',
    checked: true,
  },
} as const satisfies Record<string, CompendiumRow>

/** Age from which the adult table (19–59) no longer applies (§17 decision 7). */
export const OLDER_ADULT_AGE = 60

/** MET60 (2.7 ml/kg/min) → adult MET (3.5 ml/kg/min), the unit of `(MET − 1) × kg × h`. */
export const met60ToMet = (met60: number): number => (met60 * 2.7) / 3.5

/* ───────────────────────── Running speed anchors ───────────────────────── */

export const MPH_TO_KMH = 1.609344

/**
 * The §6.2 anchors, in order. 12045 and 12060 are official too (checked above) but §6.2 leaves
 * them out, and the §6.2 fixtures (8 km in 45:00 → MET 10.26) are defined on this list. Adding them
 * would move that run to 10.35 MET (+0.9 %), well inside the ±15 % band: a spec decision, noted
 * for the lead.
 */
export const RUNNING_ANCHOR_CODES = ['12029', '12030', '12050', '12070', '12080', '12090', '12100', '12110', '12130'] as const

export interface SpeedAnchor {
  /** km/h: the code's mph × 1.609344, kept to 2 decimals (§6.2). */
  kmh: number
  met: number
  code: string
}

const byCode = new Map<string, CompendiumRow>(Object.values(COMPENDIUM).flatMap((r) => (r.code ? [[r.code, r] as const] : [])))

/** A row by its official code (adult or design rows with a code), or undefined. */
export const compendiumRow = (code: string): CompendiumRow | undefined => byCode.get(code)

export const RUNNING_ANCHORS: readonly SpeedAnchor[] = RUNNING_ANCHOR_CODES.map((code) => {
  const row = byCode.get(code)!
  return { kmh: Math.round(row.mph! * MPH_TO_KMH * 100) / 100, met: row.met, code }
})

/** The clamp of the speed interpolation, km/h (§6.2: 7.32–17.70). */
export const RUN_SPEED_MIN_KMH = RUNNING_ANCHORS[0].kmh
export const RUN_SPEED_MAX_KMH = RUNNING_ANCHORS[RUNNING_ANCHORS.length - 1].kmh
