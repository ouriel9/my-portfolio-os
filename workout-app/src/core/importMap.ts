/**
 * v3 (b, phase 2a): what an imported Garmin record becomes (V3-SPEC §7.5 "Mapping", §7.6, X2, X14).
 * One candidate shape for both routes, Health Connect (`hc:<metadata.id>`) and FIT files
 * (`fit:<hash>:<start>`), so the dedupe (`@/core/importDedupe`) and the writes treat them alike.
 * Pure: no Dexie, no plugin.
 */
import type { FitTennis } from './tennisScore'
import type { ActivityTypeId, LocalizedText, SessionMetrics } from './types'

/* ───────────────────────── The candidate ───────────────────────── */

/**
 * What a record is for Spotter:
 *  - activity: an `Activity` of `type` (null = Garmin's generic workout: the lifter picks the type);
 *  - strength: Garmin's own Strength activity. It only backfills heart rate and calories into an
 *    overlapping Spotter session (X14, decision 16 (ד)); with no such session it is offered as
 *    "other" ("כוח (Garmin)");
 *  - stretch: stretching / yoga / mobility. Backfills an overlapping Spotter stretch session, else is
 *    offered as "other" with its label (X2);
 *  - walk: imported only when the lifter opted in (`healthConnectImport.walks`), as "other".
 */
export type ImportKind = 'activity' | 'strength' | 'stretch' | 'walk'

export type ImportSource = 'health-connect' | 'fit'

/** A heart-rate series resampled to 1 s (`bpm[i]` at `t0 + i s`; 0 = no reading). */
export interface ImportedHeartRate {
  t0: number
  bpm: number[]
}

export interface ImportCandidate {
  /** The dedupe key: 'hc:<metadata.id>' or 'fit:<hash>:<start>'. */
  key: string
  source: ImportSource
  kind: ImportKind
  /** For kind 'activity': the catalog type, or null when the lifter picks it (generic workouts). */
  type: ActivityTypeId | null
  /** The label an "other" entry gets (stretching, cycling…), in both languages. */
  label?: LocalizedText
  /** A catalog variant, when the source states one (none do today; tennis asks, §7.5). */
  variant?: string
  startedAt: number
  /** Wall-clock end (start + elapsed, pauses included). */
  endedAt: number
  /** Moving time (pauses excluded): the activity's duration. */
  durationSec: number
  distanceM?: number
  elevationGainM?: number
  /** Jump rope: Garmin's jump count. */
  jumps?: number
  /** The device summary, stored raw (X4: total kcal as reported, active only when stated). */
  metrics: SessionMetrics
  hr?: ImportedHeartRate
  /** Spotter's own watch recording coming back (FIT developer data of the Spotter app, §7.2). */
  own?: boolean
  /** A tennis match kept on Spotter's watch app: the FIT file's match fields (tennis-on-the-watch design §5.6). */
  tennis?: FitTennis
  /** The source's own type number, for diagnostics ('hc 76', 'fit 8/0'). */
  origin: string
  /** Garmin's title for the record, when it has one. */
  title?: string
}

const t = (he: string, en: string, fr: string): LocalizedText => ({ he, en, fr })

/* ───────────────────────── Health Connect ───────────────────────── */

/** `ExerciseSessionRecord.EXERCISE_TYPE_*` used here (connect-client 1.1.0 [verified in its classes]). */
export const HC_TYPE = {
  OTHER_WORKOUT: 0,
  BADMINTON: 2,
  BASKETBALL: 5,
  BIKING: 8,
  BIKING_STATIONARY: 9,
  BOOT_CAMP: 10,
  BOXING: 11,
  CALISTHENICS: 13,
  DANCING: 16,
  ELLIPTICAL: 25,
  EXERCISE_CLASS: 26,
  GOLF: 32,
  HIGH_INTENSITY_INTERVAL_TRAINING: 36,
  HIKING: 37,
  MARTIAL_ARTS: 44,
  PILATES: 48,
  RACQUETBALL: 50,
  ROWING: 53,
  ROWING_MACHINE: 54,
  RUNNING: 56,
  RUNNING_TREADMILL: 57,
  SOCCER: 64,
  SQUASH: 66,
  STAIR_CLIMBING: 68,
  STAIR_CLIMBING_MACHINE: 69,
  STRENGTH_TRAINING: 70,
  STRETCHING: 71,
  SWIMMING_OPEN_WATER: 73,
  SWIMMING_POOL: 74,
  TABLE_TENNIS: 75,
  TENNIS: 76,
  VOLLEYBALL: 78,
  WALKING: 79,
  WEIGHTLIFTING: 81,
  YOGA: 83,
} as const

/** `ExerciseSegment.EXERCISE_SEGMENT_TYPE_PAUSE`: excluded from the moving time. */
export const HC_SEGMENT_PAUSE = 39

/** The label of a Garmin Strength record that became an activity ("כוח (Garmin)" / "Strength (Garmin)"). */
export const isGarminStrengthLabel = (label: string | null | undefined): boolean => !!label && (label === LABELS.strength.he || label === LABELS.strength.en || label === LABELS.strength.fr)

const LABELS = {
  workout: t('אימון', 'Workout', 'Entraînement'),
  hiit: t('אימון HIIT', 'HIIT', 'HIIT'),
  cardio: t('אימון קרדיו', 'Cardio', 'Cardio'),
  strength: t('כוח (Garmin)', 'Strength (Garmin)', 'Musculation (Garmin)'),
  stretching: t('מתיחות', 'Stretching', 'Étirements'),
  yoga: t('יוגה', 'Yoga', 'Yoga'),
  mobility: t('מוביליטי', 'Mobility', 'Mobilité'),
  pilates: t('פילאטיס', 'Pilates', 'Pilates'),
  walk: t('הליכה', 'Walk', 'Marche'),
  cycling: t('רכיבה על אופניים', 'Cycling', 'Vélo'),
  indoorCycling: t('אופני כושר', 'Indoor cycling', 'Vélo d’intérieur'),
  elliptical: t('אליפטיקל', 'Elliptical', 'Elliptique'),
  hiking: t('טיול רגלי', 'Hiking', 'Randonnée'),
  rowing: t('חתירה', 'Rowing', 'Aviron'),
  rowingMachine: t('מכונת חתירה', 'Rowing machine', 'Rameur'),
  pool: t('שחייה בבריכה', 'Pool swim', 'Natation en piscine'),
  openWater: t('שחייה במים פתוחים', 'Open-water swim', 'Natation en eau libre'),
  stairs: t('מדרגות', 'Stairs', 'Escaliers'),
  padel: t('פאדל', 'Padel', 'Padel'),
  pickleball: t('פיקלבול', 'Pickleball', 'Pickleball'),
  squash: t('סקווש', 'Squash', 'Squash'),
  badminton: t('בדמינטון', 'Badminton', 'Badminton'),
  tableTennis: t('טניס שולחן', 'Table tennis', 'Tennis de table'),
  racquetball: t('רקטבול', 'Racquetball', 'Racquetball'),
  soccer: t('כדורגל', 'Soccer', 'Football'),
  basketball: t('כדורסל', 'Basketball', 'Basket-ball'),
  volleyball: t('כדורעף', 'Volleyball', 'Volley-ball'),
  boxing: t('אגרוף', 'Boxing', 'Boxe'),
  martialArts: t('אומנויות לחימה', 'Martial arts', 'Arts martiaux'),
  dance: t('ריקוד', 'Dance', 'Danse'),
  calisthenics: t('קליסתניקס', 'Calisthenics', 'Callisthénie'),
  bootCamp: t('בוטקמפ', 'Boot camp', 'Bootcamp'),
  exerciseClass: t('שיעור כושר', 'Exercise class', 'Cours collectif'),
  golf: t('גולף', 'Golf', 'Golf'),
} as const

/** Labels the review card and an "other" import use. */
export const IMPORT_LABELS: Readonly<Record<keyof typeof LABELS, LocalizedText>> = LABELS

export interface MappedType {
  kind: ImportKind
  type: ActivityTypeId | null
  label?: LocalizedText
  variant?: string
}

const OTHER = (label: LocalizedText): MappedType => ({ kind: 'activity', type: 'other', label })

/** Health Connect exercise types that have their own "other" label. */
const HC_OTHER: Readonly<Record<number, LocalizedText>> = {
  [HC_TYPE.BADMINTON]: LABELS.badminton,
  [HC_TYPE.BASKETBALL]: LABELS.basketball,
  [HC_TYPE.BIKING]: LABELS.cycling,
  [HC_TYPE.BIKING_STATIONARY]: LABELS.indoorCycling,
  [HC_TYPE.BOOT_CAMP]: LABELS.bootCamp,
  [HC_TYPE.BOXING]: LABELS.boxing,
  [HC_TYPE.CALISTHENICS]: LABELS.calisthenics,
  [HC_TYPE.DANCING]: LABELS.dance,
  [HC_TYPE.ELLIPTICAL]: LABELS.elliptical,
  [HC_TYPE.EXERCISE_CLASS]: LABELS.exerciseClass,
  [HC_TYPE.GOLF]: LABELS.golf,
  [HC_TYPE.HIKING]: LABELS.hiking,
  [HC_TYPE.MARTIAL_ARTS]: LABELS.martialArts,
  [HC_TYPE.PILATES]: LABELS.pilates,
  [HC_TYPE.RACQUETBALL]: LABELS.racquetball,
  [HC_TYPE.ROWING]: LABELS.rowing,
  [HC_TYPE.ROWING_MACHINE]: LABELS.rowingMachine,
  [HC_TYPE.SOCCER]: LABELS.soccer,
  [HC_TYPE.SQUASH]: LABELS.squash,
  [HC_TYPE.STAIR_CLIMBING]: LABELS.stairs,
  [HC_TYPE.STAIR_CLIMBING_MACHINE]: LABELS.stairs,
  [HC_TYPE.SWIMMING_OPEN_WATER]: LABELS.openWater,
  [HC_TYPE.SWIMMING_POOL]: LABELS.pool,
  [HC_TYPE.TABLE_TENNIS]: LABELS.tableTennis,
  [HC_TYPE.VOLLEYBALL]: LABELS.volleyball,
}

/** The §7.5 mapping table for a Health Connect exercise type. */
export function mapHealthConnectType(exerciseType: number): MappedType {
  switch (exerciseType) {
    case HC_TYPE.RUNNING:
      return { kind: 'activity', type: 'run' }
    case HC_TYPE.RUNNING_TREADMILL:
      return { kind: 'activity', type: 'treadmill' }
    case HC_TYPE.TENNIS:
      return { kind: 'activity', type: 'tennis' }
    case HC_TYPE.STRENGTH_TRAINING:
    case HC_TYPE.WEIGHTLIFTING:
      return { kind: 'strength', type: 'other', label: LABELS.strength }
    case HC_TYPE.STRETCHING:
      return { kind: 'stretch', type: 'other', label: LABELS.stretching }
    case HC_TYPE.YOGA:
      return { kind: 'stretch', type: 'other', label: LABELS.yoga }
    case HC_TYPE.WALKING:
      return { kind: 'walk', type: 'other', label: LABELS.walk }
    case HC_TYPE.HIGH_INTENSITY_INTERVAL_TRAINING:
      // Jump rope arrives here or as OTHER_WORKOUT: Health Connect has no jump-rope type.
      return { kind: 'activity', type: null, label: LABELS.hiit }
    case HC_TYPE.OTHER_WORKOUT:
      return { kind: 'activity', type: null, label: LABELS.workout }
  }
  const label = HC_OTHER[exerciseType]
  return label ? OTHER(label) : { kind: 'activity', type: null, label: LABELS.workout }
}

/** A Health Connect exercise session as the plugin returns it (src/native/healthConnect.ts `HcSession`). */
export interface HcSessionLike {
  id: string
  start: number
  end: number
  type: number
  title?: string
  /** `metadata.lastModifiedTime`. */
  modified?: number
  segments?: ReadonlyArray<{ start: number; end: number; type: number }>
}

/** The plugin's per-session reads (`HcDetails`): heart rate and the aggregates over the session. */
export interface HcDetailsLike {
  hr?: { t: readonly number[]; bpm: readonly number[] }
  kcalTotal?: number
  kcalActive?: number
  distanceM?: number
  speedMps?: number
  restingBpm?: number
}

const posRound = (v: number | undefined, digits = 0): number | undefined => {
  if (v == null || !Number.isFinite(v) || v <= 0) return undefined
  const f = 10 ** digits
  return Math.round(v * f) / f
}

/**
 * A Health Connect session and its reads as an import candidate (§7.5): the mapped type, the moving
 * time (pause segments out), the 1 Hz heart rate, Garmin's resting heart rate of the day, and the
 * device summary stored raw (X4: total kcal as Garmin reports it, active kcal only when Health Connect
 * states it).
 */
export function candidateFromHealthConnect(s: HcSessionLike, d: HcDetailsLike = {}): ImportCandidate {
  const mapped = mapHealthConnectType(s.type)
  const samples = d.hr ? d.hr.t.map((t, i) => ({ t, bpm: d.hr!.bpm[i] })) : []
  const hr = resampleHeartRate(samples, s.start, s.end)
  const sum = hr ? heartRateSummary(hr.bpm) : null
  const distanceM = posRound(d.distanceM)
  const metrics: SessionMetrics = { source: 'health-connect' }
  const kcalTotal = posRound(d.kcalTotal)
  const kcalActive = posRound(d.kcalActive)
  if (kcalTotal != null) metrics.kcalTotal = kcalTotal
  if (kcalActive != null) metrics.kcalActive = kcalActive
  if (sum) {
    metrics.hrAvg = sum.avg
    metrics.hrMax = sum.max
  }
  const rest = d.restingBpm
  if (rest != null && Number.isFinite(rest) && rest >= HR_MIN && rest <= HR_REST_MAX) metrics.hrRest = Math.round(rest)
  if (distanceM != null) metrics.distanceM = distanceM
  if (s.modified != null && s.modified > 0) metrics.modifiedAt = s.modified
  const title = s.title?.trim()
  return {
    key: `hc:${s.id}`,
    source: 'health-connect',
    kind: mapped.kind,
    type: mapped.type,
    ...(mapped.label ? { label: mapped.label } : {}),
    ...(mapped.variant ? { variant: mapped.variant } : {}),
    startedAt: s.start,
    endedAt: s.end,
    durationSec: hcMovingSec(s.start, s.end, s.segments),
    ...(distanceM != null ? { distanceM } : {}),
    metrics,
    ...(hr ? { hr } : {}),
    origin: `hc ${s.type}`,
    ...(title ? { title } : {}),
  }
}

/* ───────────────────────── FIT ───────────────────────── */

/** FIT `sport` / `sub_sport` values used here (profile 21.223.0). */
export const FIT_SPORT = {
  generic: 0,
  running: 1,
  cycling: 2,
  fitnessEquipment: 4,
  swimming: 5,
  basketball: 6,
  soccer: 7,
  tennis: 8,
  training: 10,
  walking: 11,
  rowing: 15,
  hiking: 17,
  golf: 25,
  boxing: 47,
  hiit: 62,
  racket: 64,
  volleyball: 75,
  mixedMartialArts: 80,
  dance: 83,
  jumpRope: 84,
  mobility: 86,
} as const
export const FIT_SUB = {
  generic: 0,
  treadmill: 1,
  spin: 5,
  indoorCycling: 6,
  indoorRowing: 14,
  elliptical: 15,
  stairClimbing: 16,
  lapSwimming: 17,
  openWater: 18,
  flexibilityTraining: 19,
  strengthTraining: 20,
  cardioTraining: 26,
  indoorWalking: 27,
  casualWalking: 30,
  speedWalking: 31,
  yoga: 43,
  pilates: 44,
  indoorRunning: 45,
  hiit: 70,
  pickleball: 84,
  padel: 85,
  squash: 94,
  badminton: 95,
  racquetball: 96,
  tableTennis: 97,
} as const

/** The §7.1 sport table read backwards, for FIT files. */
export function mapFitSport(sport: number, subSport: number): MappedType {
  switch (sport) {
    case FIT_SPORT.running:
      return subSport === FIT_SUB.treadmill || subSport === FIT_SUB.indoorRunning
        ? { kind: 'activity', type: 'treadmill' }
        : { kind: 'activity', type: 'run' }
    case FIT_SPORT.tennis:
      return { kind: 'activity', type: 'tennis' }
    case FIT_SPORT.racket: {
      const label = (
        {
          [FIT_SUB.padel]: LABELS.padel,
          [FIT_SUB.pickleball]: LABELS.pickleball,
          [FIT_SUB.squash]: LABELS.squash,
          [FIT_SUB.badminton]: LABELS.badminton,
          [FIT_SUB.tableTennis]: LABELS.tableTennis,
          [FIT_SUB.racquetball]: LABELS.racquetball,
        } as Record<number, LocalizedText>
      )[subSport]
      // Garmin's racket-sports app with no sub-sport: tennis for this lifter.
      return label ? OTHER(label) : { kind: 'activity', type: 'tennis' }
    }
    case FIT_SPORT.jumpRope:
      return { kind: 'activity', type: 'jump-rope' }
    case FIT_SPORT.training:
      if (subSport === FIT_SUB.strengthTraining) return { kind: 'strength', type: 'other', label: LABELS.strength }
      if (subSport === FIT_SUB.flexibilityTraining) return { kind: 'stretch', type: 'other', label: LABELS.stretching }
      if (subSport === FIT_SUB.yoga) return { kind: 'stretch', type: 'other', label: LABELS.yoga }
      if (subSport === FIT_SUB.pilates) return OTHER(LABELS.pilates)
      if (subSport === FIT_SUB.hiit) return { kind: 'activity', type: null, label: LABELS.hiit }
      if (subSport === FIT_SUB.cardioTraining) return { kind: 'activity', type: null, label: LABELS.cardio }
      return { kind: 'activity', type: null, label: LABELS.workout }
    case FIT_SPORT.mobility:
      return { kind: 'stretch', type: 'other', label: LABELS.mobility }
    case FIT_SPORT.hiit:
      return { kind: 'activity', type: null, label: LABELS.hiit }
    case FIT_SPORT.walking:
      return { kind: 'walk', type: 'other', label: LABELS.walk }
    case FIT_SPORT.cycling:
      return OTHER(subSport === FIT_SUB.indoorCycling || subSport === FIT_SUB.spin ? LABELS.indoorCycling : LABELS.cycling)
    case FIT_SPORT.fitnessEquipment:
      if (subSport === FIT_SUB.elliptical) return OTHER(LABELS.elliptical)
      if (subSport === FIT_SUB.indoorRowing) return OTHER(LABELS.rowingMachine)
      if (subSport === FIT_SUB.stairClimbing) return OTHER(LABELS.stairs)
      if (subSport === FIT_SUB.indoorCycling) return OTHER(LABELS.indoorCycling)
      return { kind: 'activity', type: null, label: LABELS.workout }
    case FIT_SPORT.swimming:
      return OTHER(subSport === FIT_SUB.openWater ? LABELS.openWater : LABELS.pool)
    case FIT_SPORT.rowing:
      return OTHER(LABELS.rowing)
    case FIT_SPORT.hiking:
      return OTHER(LABELS.hiking)
    case FIT_SPORT.soccer:
      return OTHER(LABELS.soccer)
    case FIT_SPORT.basketball:
      return OTHER(LABELS.basketball)
    case FIT_SPORT.volleyball:
      return OTHER(LABELS.volleyball)
    case FIT_SPORT.boxing:
      return OTHER(LABELS.boxing)
    case FIT_SPORT.mixedMartialArts:
      return OTHER(LABELS.martialArts)
    case FIT_SPORT.dance:
      return OTHER(LABELS.dance)
    case FIT_SPORT.golf:
      return OTHER(LABELS.golf)
  }
  return { kind: 'activity', type: null, label: LABELS.workout }
}

/* ───────────────────────── Times ───────────────────────── */

/**
 * Moving seconds of a Health Connect session: its span minus the pause segments (clipped to the span,
 * overlaps counted once). Rest segments are part of the session (a tennis changeover, a rope rest).
 */
export function hcMovingSec(start: number, end: number, segments: ReadonlyArray<{ start: number; end: number; type: number }> = []): number {
  const span = Math.max(0, end - start)
  const pauses = segments
    .filter((s) => s.type === HC_SEGMENT_PAUSE)
    .map((s) => [Math.max(start, s.start), Math.min(end, s.end)] as const)
    .filter(([a, b]) => b > a)
    .sort((a, b) => a[0] - b[0])
  let paused = 0
  let reach = start
  for (const [a, b] of pauses) {
    const from = Math.max(a, reach)
    if (b > from) paused += b - from
    reach = Math.max(reach, b)
  }
  return Math.round((span - paused) / 1000)
}

/** Overlap in ms of [a0, a1) and [b0, b1). */
export const overlapMs = (a0: number, a1: number, b0: number, b1: number) => Math.max(0, Math.min(a1, b1) - Math.max(a0, b0))

/* ───────────────────────── Heart rate ───────────────────────── */

/** Readings outside this range are dropped (a lost wrist contact, a sensor glitch). */
export const HR_MIN = 25
export const HR_MAX = 250
/** A resting heart rate above this is not one (the profile's own bound, settings/profile.ts). */
export const HR_REST_MAX = 120
/** The shortest fill: a gap up to this long between two readings is always filled (a 1 s FIT series). */
export const HR_FILL_GAP_SEC = 10
/** The longest fill, whatever the spacing: heart rate moves little within a minute (research §4). */
export const HR_FILL_MAX_SEC = 60
/** The fill reaches this many typical spacings: one reading missed (twice the spacing) still fills. */
export const HR_FILL_SPACINGS = 2.5

/**
 * How long a gap between two readings is filled, from the series' own spacing: a FIT series holds a
 * reading a second, a Health Connect one from Garmin may hold one every 15–60 s (not documented). The
 * typical spacing is the lower median of the steps between readings; the fill is `HR_FILL_SPACINGS` of
 * it, at least `HR_FILL_GAP_SEC` and at most `HR_FILL_MAX_SEC` seconds.
 */
export function hrFillGapSec(times: readonly number[]): number {
  const steps: number[] = []
  for (let k = 1; k < times.length; k++) {
    const d = (times[k] - times[k - 1]) / 1000
    if (d > 0) steps.push(d)
  }
  if (!steps.length) return HR_FILL_GAP_SEC
  steps.sort((a, b) => a - b)
  const typical = steps[(steps.length - 1) >> 1]
  return Math.min(HR_FILL_MAX_SEC, Math.max(HR_FILL_GAP_SEC, Math.ceil(typical * HR_FILL_SPACINGS)))
}

/**
 * Resamples irregular heart-rate readings to 1 s over [start, end) (X17: imports are stored at 1 Hz).
 * Each second takes the reading at that second, else a linear fill between the readings around it when
 * they are at most `hrFillGapSec` apart (the series' own spacing), else 0 (no reading). Returns null
 * when no reading is valid.
 */
export function resampleHeartRate(
  samples: ReadonlyArray<{ t: number; bpm: number }>,
  start: number,
  end: number,
): ImportedHeartRate | null {
  const valid = samples
    .filter((s) => Number.isFinite(s.t) && Number.isFinite(s.bpm) && s.bpm >= HR_MIN && s.bpm <= HR_MAX && s.t >= start - 1000 && s.t < end + 1000)
    .slice()
    .sort((a, b) => a.t - b.t)
  if (!valid.length || !(end > start)) return null
  const n = Math.max(1, Math.ceil((end - start) / 1000))
  const bpm = new Array<number>(n).fill(0)
  // Exact seconds first (a later reading in the same second wins).
  for (const s of valid) {
    const i = Math.round((s.t - start) / 1000)
    if (i >= 0 && i < n) bpm[i] = Math.round(s.bpm)
  }
  // Short gaps between consecutive readings: linear fill.
  const fillSec = hrFillGapSec(valid.map((s) => s.t))
  for (let k = 1; k < valid.length; k++) {
    const a = valid[k - 1]
    const b = valid[k]
    const gap = (b.t - a.t) / 1000
    if (gap <= 1 || gap > fillSec) continue
    const ia = Math.round((a.t - start) / 1000)
    const ib = Math.round((b.t - start) / 1000)
    for (let i = Math.max(0, ia + 1); i < Math.min(n, ib); i++) {
      if (bpm[i] !== 0) continue
      const f = (start + i * 1000 - a.t) / (b.t - a.t)
      bpm[i] = Math.round(a.bpm + (b.bpm - a.bpm) * f)
    }
  }
  if (!bpm.some((x) => x > 0)) return null
  return { t0: start, bpm }
}

/** Average and maximum of the non-zero readings (null when there are none). */
export function heartRateSummary(bpm: readonly number[]): { avg: number; max: number } | null {
  let sum = 0
  let count = 0
  let max = 0
  for (const x of bpm) {
    if (!(x > 0)) continue
    sum += x
    count++
    if (x > max) max = x
  }
  return count ? { avg: Math.round(sum / count), max } : null
}

/**
 * One 1 Hz view of an owner's series (X17): the watch segments (1, 2…) first, and segment 0 (imported
 * or backfilled) only for the seconds the watch segments lack. Returns null when there is no reading.
 */
export function combinedHeartRate(series: ReadonlyArray<{ segment: number; t0: number; stepSec: number; bpm: readonly number[] }>): ImportedHeartRate | null {
  const usable = series.filter((s) => s.bpm.length > 0 && s.stepSec > 0)
  if (!usable.length) return null
  let start = Infinity
  let end = -Infinity
  for (const s of usable) {
    start = Math.min(start, s.t0)
    end = Math.max(end, s.t0 + s.bpm.length * s.stepSec * 1000)
  }
  const n = Math.max(1, Math.ceil((end - start) / 1000))
  const out = new Array<number>(n).fill(0)
  const paint = (s: (typeof usable)[number], onlyGaps: boolean) => {
    for (let i = 0; i < s.bpm.length; i++) {
      const v = s.bpm[i]
      if (!(v > 0)) continue
      for (let k = 0; k < s.stepSec; k++) {
        const j = Math.round((s.t0 - start) / 1000) + i * s.stepSec + k
        if (j < 0 || j >= n) continue
        if (onlyGaps && out[j] > 0) continue
        out[j] = v
      }
    }
  }
  // Watch segments in order (a later segment wins a shared second), then segment 0 into the gaps.
  for (const s of usable.filter((x) => x.segment > 0).sort((a, b) => a.segment - b.segment)) paint(s, false)
  for (const s of usable.filter((x) => x.segment === 0)) paint(s, true)
  return out.some((x) => x > 0) ? { t0: start, bpm: out } : null
}

/* ───────────────────────── Zones ───────────────────────── */

/**
 * The maximum heart rate for zones (V3-SPEC §7.4): the profile's, else Tanaka (208 − 0.7 × age) when
 * the birth year is known, else null (no zones).
 */
export function zoneMaxHr(profile: { maxHr?: number; birthYear?: number }, now = Date.now()): number | null {
  if (profile.maxHr && profile.maxHr >= 100 && profile.maxHr <= 240) return Math.round(profile.maxHr)
  if (profile.birthYear && profile.birthYear > 1900) {
    const age = new Date(now).getFullYear() - profile.birthYear
    if (age >= 10 && age <= 100) return Math.round(208 - 0.7 * age)
  }
  return null
}

/** Zone lower bounds as fractions of the maximum (zones 1–5: 50, 60, 70, 80, 90 %). */
export const ZONE_FRACTIONS = [0.5, 0.6, 0.7, 0.8, 0.9] as const

/**
 * What zones are computed from (W3-A17): the profile's maximum, and a resting heart rate only when
 * the maximum is the lifter's own (a Tanaka estimate of the maximum has no matching resting value).
 * The resting value is the profile's, else `measuredRest`: Garmin's of the day, stored with an
 * imported activity (`SessionMetrics.hrRest`). With both, the bounds are percentages of the heart-rate
 * reserve (Karvonen); with one, of the maximum.
 */
export function zoneProfile(
  profile: { maxHr?: number; birthYear?: number; restingHr?: number },
  now = Date.now(),
  measuredRest?: number | null,
): { maxHr: number | null; restingHr: number | null } {
  const maxHr = zoneMaxHr(profile, now)
  const own = !!profile.maxHr && maxHr === Math.round(profile.maxHr)
  const rest = profile.restingHr ?? measuredRest ?? undefined
  return { maxHr, restingHr: own && maxHr != null && rest != null && rest >= 25 && rest < maxHr - 20 ? Math.round(rest) : null }
}

/** The five zone lower bounds (bpm): % of the maximum, or of the heart-rate reserve when `restingHr` is given. */
export function zoneLowerBounds(maxHr: number, restingHr?: number | null): number[] {
  return ZONE_FRACTIONS.map((f) => (restingHr != null && restingHr > 0 && restingHr < maxHr ? Math.round(restingHr + f * (maxHr - restingHr)) : Math.round(f * maxHr)))
}

/** Seconds in zones 1–5 of a 1 Hz series; readings under zone 1 count nowhere. */
export function zoneSeconds(bpm: readonly number[], maxHr: number, restingHr?: number | null): number[] {
  const out = [0, 0, 0, 0, 0]
  const hrr = restingHr != null && restingHr > 0 && restingHr < maxHr ? zoneLowerBounds(maxHr, restingHr) : null
  for (const x of bpm) {
    if (!(x > 0)) continue
    for (let z = 4; z >= 0; z--) {
      if (hrr ? x >= hrr[z] : x / maxHr >= ZONE_FRACTIONS[z]) {
        out[z]++
        break
      }
    }
  }
  return out
}
