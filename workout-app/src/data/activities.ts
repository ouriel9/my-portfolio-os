/**
 * The activity catalog (V3-SPEC §4.2, §6.1; [act §3]): the 5 non-lifting types, with their form
 * fields, soft bounds, calorie rule, kcal band, watch / FIT / Health Connect mapping ids (data only;
 * phases 2a / 2b read them) and icon ids. Bundled code, not Dexie: a new type is a new entry with no
 * migration. `Activity.type` stays a plain string; read it through `activityDefOf` (an unknown id
 * from a newer backup shows as "other" and is kept as it is).
 *
 * Owner answers (V3-SPEC, 9 Dec 2026) built in here:
 *  - treadmill: running only, no incline-walk variant (decision 15). A stored `variant: 'walk'`
 *    (not offered by this build) is still estimated with the walking equation (core/activityEnergy);
 *  - tennis: singles / doubles and match / practice, asked each time, the last choice preselected
 *    (decision 13; `lastTennisChoice` in features/activities/lib/recent);
 *  - jump rope: count, rounds, work time and double-unders, all offered (decision 14).
 */
import { ACTIVITY_TYPES, type Activity, type ActivityIntensity, type ActivityTypeId, type LocalizedText } from '@/core/types'
import { activityTypeOf } from '@/core/kinds'

/** How Progress and the weekly minutes group activities (§6.4, §10.1 row 14). */
export type ActivityFamily = 'running' | 'racket' | 'conditioning' | 'other'

/** Type-specific form fields, in display order (§6.1). Every type also has the common fields below. */
export type ActivityField =
  | 'distance'
  | 'pace'
  | 'speed'
  | 'incline'
  | 'segments'
  | 'elevation'
  | 'variant'
  | 'mode'
  | 'result'
  | 'score'
  | 'rounds'
  | 'skips'
  | 'workTime'
  | 'doubleUnders'
  | 'label'
  | 'intensity'

/** Fields every type has (§6.1), in display order after the type block. */
export const COMMON_FIELDS = ['when', 'duration', 'heartRate', 'kcal', 'effort', 'notes', 'linkSession'] as const
export type CommonField = (typeof COMMON_FIELDS)[number]

/**
 * Icon ids from the app's Phosphor set (`@/ui/icons`; the component name is `${icon}Icon`).
 * `features/activities/icons.ts` maps them to components.
 */
export type ActivityIconId = 'PersonSimpleRun' | 'SneakerMove' | 'TennisBall' | 'PersonArmsSpread' | 'PersonSimple'

/** How the type's own (non-device, non-heart-rate) estimate is made (core/activityEnergy). */
export type ActivityCalorieRule = 'run-speed' | 'treadmill' | 'tennis' | 'jump-rope' | 'other-intensity'

export interface ActivityChoice<T extends string = string> {
  id: T
  name: LocalizedText
}

export interface ActivityTypeDef {
  id: ActivityTypeId
  family: ActivityFamily
  name: LocalizedText
  icon: ActivityIconId
  /** Tennis: singles / doubles. Empty when the type has none (the treadmill is running only). */
  variants: readonly ActivityChoice[]
  /** The form cannot be saved without a variant (tennis). */
  variantRequired: boolean
  /** Tennis: match / practice. */
  modes: readonly ActivityChoice[]
  /** "other": a label is required ("Padel"). */
  labelRequired: boolean
  /** Type-specific form fields, in display order (§6.1). */
  fields: readonly ActivityField[]
  /** Heart rate may lead the estimate (Keytel); intermittent types average it with the MET value instead (§6.2). */
  continuous: boolean
  calorieRule: ActivityCalorieRule
  /** ± fraction of the type's own estimate in the common case (the exact band is per method, core/activityEnergy). */
  kcalBand: number
  /**
   * Soft validation, never blocking ([act §11] 7): speed and incline outside these warn. `maxMin`:
   * a live phone timer past it asks "Still going?" (§6.5).
   */
  bounds: { speedKmh?: readonly [number, number]; inclinePct?: readonly [number, number]; maxMin: number }
  /** Watch protocol `ak` (X9) and the FIT sport / sub-sport a Garmin recording uses (gar §2.4, FIT profile 21.223.0). */
  watch: { ak: string; fitSport: number; fitSubSport: number; fitFallback?: readonly [sport: number, subSport: number] }
  /**
   * Health Connect `ExerciseSessionRecord` exercise types that import as this type (phase 2a, §7.5).
   * Jump rope has none: Garmin's jump rope arrives as OTHER_WORKOUT (0) or HIIT (36), offered with a picker.
   */
  healthConnect: readonly number[]
}

const t = (he: string, en: string, fr: string): LocalizedText => ({ he, en, fr })

export const TENNIS_VARIANTS = ['singles', 'doubles'] as const
export type TennisVariant = (typeof TENNIS_VARIANTS)[number]
export const TENNIS_MODES = ['match', 'practice'] as const
export type TennisMode = (typeof TENNIS_MODES)[number]
export const TENNIS_RESULTS = ['won', 'lost', 'unfinished'] as const
export type TennisResult = (typeof TENNIS_RESULTS)[number]
export const INTENSITIES: readonly ActivityIntensity[] = ['light', 'moderate', 'vigorous']
/** Treadmill variants a stored row may carry (this build offers none: running only, decision 15). */
export const TREADMILL_VARIANTS = ['run', 'walk'] as const

export const TENNIS_RESULT_NAMES: Record<TennisResult, LocalizedText> = {
  won: t('ניצחון', 'Won', 'Gagné'),
  lost: t('הפסד', 'Lost', 'Perdu'),
  unfinished: t('לא הסתיים', 'Unfinished', 'Non terminé'),
}

export const INTENSITY_NAMES: Record<ActivityIntensity, LocalizedText> = {
  light: t('קלה', 'Light', 'Légère'),
  moderate: t('בינונית', 'Moderate', 'Modérée'),
  vigorous: t('גבוהה', 'Vigorous', 'Élevée'),
}

export const FAMILY_NAMES: Record<ActivityFamily, LocalizedText> = {
  running: t('ריצה', 'Running', 'Course à pied'),
  racket: t('טניס', 'Tennis', 'Tennis'),
  conditioning: t('קפיצה בחבל', 'Jump rope', 'Corde à sauter'),
  other: t('אחר', 'Other', 'Autre'),
}

/* FIT sport / sub-sport numbers (Garmin FIT profile 21.223.0, via docs/v3-research/garmin-recording.md §2.4). */
const FIT = { running: 1, tennis: 8, training: 10, jumpRope: 84, generic: 0, treadmill: 1, cardioTraining: 26 } as const
/* Health Connect ExerciseSessionRecord.EXERCISE_TYPE_* (same source). */
export const HC_EXERCISE = {
  OTHER_WORKOUT: 0,
  HIGH_INTENSITY_INTERVAL_TRAINING: 36,
  RUNNING: 56,
  RUNNING_TREADMILL: 57,
  STRENGTH_TRAINING: 70,
  STRETCHING: 71,
  TENNIS: 76,
  WEIGHTLIFTING: 81,
  YOGA: 83,
} as const

export const ACTIVITY_CATALOG: Readonly<Record<ActivityTypeId, ActivityTypeDef>> = {
  run: {
    id: 'run',
    family: 'running',
    name: t('ריצה', 'Run', 'Course à pied'),
    icon: 'PersonSimpleRun',
    variants: [],
    variantRequired: false,
    modes: [],
    labelRequired: false,
    fields: ['distance', 'pace', 'elevation'],
    continuous: true,
    calorieRule: 'run-speed',
    kcalBand: 0.15,
    bounds: { speedKmh: [4, 25], maxMin: 360 },
    watch: { ak: 'run', fitSport: FIT.running, fitSubSport: FIT.generic },
    healthConnect: [HC_EXERCISE.RUNNING],
  },
  treadmill: {
    id: 'treadmill',
    family: 'running',
    name: t('הליכון', 'Treadmill', 'Tapis de course'),
    icon: 'SneakerMove',
    variants: [],
    variantRequired: false,
    modes: [],
    labelRequired: false,
    fields: ['speed', 'incline', 'segments', 'distance'],
    continuous: true,
    calorieRule: 'treadmill',
    kcalBand: 0.15,
    bounds: { speedKmh: [1, 25], inclinePct: [-5, 40], maxMin: 180 },
    watch: { ak: 'treadmill', fitSport: FIT.running, fitSubSport: FIT.treadmill, fitFallback: [FIT.running, 45] },
    healthConnect: [HC_EXERCISE.RUNNING_TREADMILL],
  },
  tennis: {
    id: 'tennis',
    family: 'racket',
    name: t('טניס', 'Tennis', 'Tennis'),
    icon: 'TennisBall',
    variants: [
      { id: 'singles', name: t('יחידים', 'Singles', 'Simple') },
      { id: 'doubles', name: t('זוגות', 'Doubles', 'Double') },
    ],
    variantRequired: true,
    modes: [
      { id: 'match', name: t('משחק', 'Match', 'Match') },
      { id: 'practice', name: t('אימון', 'Practice', 'Entraînement') },
    ],
    labelRequired: false,
    fields: ['variant', 'mode', 'result', 'score'],
    continuous: false,
    calorieRule: 'tennis',
    kcalBand: 0.3,
    bounds: { maxMin: 300 },
    watch: { ak: 'tennis', fitSport: FIT.tennis, fitSubSport: FIT.generic },
    healthConnect: [HC_EXERCISE.TENNIS],
  },
  'jump-rope': {
    id: 'jump-rope',
    family: 'conditioning',
    name: t('קפיצה בחבל', 'Jump rope', 'Corde à sauter'),
    icon: 'PersonArmsSpread',
    variants: [],
    variantRequired: false,
    modes: [],
    labelRequired: false,
    fields: ['rounds', 'skips', 'workTime', 'doubleUnders'],
    continuous: false,
    calorieRule: 'jump-rope',
    kcalBand: 0.3,
    bounds: { maxMin: 90 },
    watch: { ak: 'jumprope', fitSport: FIT.jumpRope, fitSubSport: FIT.generic, fitFallback: [FIT.training, FIT.cardioTraining] },
    healthConnect: [],
  },
  other: {
    id: 'other',
    family: 'other',
    name: t('אחר', 'Other', 'Autre'),
    icon: 'PersonSimple',
    variants: [],
    variantRequired: false,
    modes: [],
    labelRequired: true,
    fields: ['label', 'intensity', 'distance'],
    continuous: true,
    calorieRule: 'other-intensity',
    kcalBand: 0.35,
    bounds: { maxMin: 360 },
    watch: { ak: 'cardio', fitSport: FIT.training, fitSubSport: FIT.cardioTraining },
    healthConnect: [HC_EXERCISE.OTHER_WORKOUT, HC_EXERCISE.HIGH_INTENSITY_INTERVAL_TRAINING],
  },
}

/** Picker order (§10.1 row 2): Run · Treadmill · Tennis · Jump rope · Other. */
export const ACTIVITY_ORDER: readonly ActivityTypeId[] = ACTIVITY_TYPES

/** The catalog entry an activity is shown and estimated as (unknown types → "other"). */
export const activityDefOf = (a: Pick<Activity, 'type'> | ActivityTypeId): ActivityTypeDef =>
  ACTIVITY_CATALOG[typeof a === 'string' ? a : activityTypeOf(a)]

/** Health Connect types that are skipped (lifting is Spotter's own; X14 backfills them in phase 2a). */
export const HC_SKIPPED: readonly number[] = [HC_EXERCISE.STRENGTH_TRAINING, HC_EXERCISE.WEIGHTLIFTING]

/** Health Connect types offered as "other" with a label (X2: imported stretching / yoga). */
export const HC_OFFERED_AS_OTHER: Readonly<Record<number, LocalizedText>> = {
  [HC_EXERCISE.STRETCHING]: t('מתיחות', 'Stretching', 'Étirements'),
  [HC_EXERCISE.YOGA]: t('יוגה', 'Yoga', 'Yoga'),
}

/** The catalog id of a watch `ak` (X9). Absent or 'strength' / 'stretch' → null (a session, not an activity). */
export function activityTypeForAk(ak: string | null | undefined): ActivityTypeId | null {
  if (!ak) return null
  return ACTIVITY_ORDER.find((id) => ACTIVITY_CATALOG[id].watch.ak === ak) ?? null
}

/**
 * The catalog id a Health Connect exercise type imports as, or null when it is skipped or not
 * mapped. HIIT / OTHER_WORKOUT map to "other" (offered with a type picker in phase 2a).
 */
export function activityTypeForHealthConnect(exerciseType: number): ActivityTypeId | null {
  if (HC_SKIPPED.includes(exerciseType)) return null
  if (exerciseType in HC_OFFERED_AS_OTHER) return 'other'
  return ACTIVITY_ORDER.find((id) => ACTIVITY_CATALOG[id].healthConnect.includes(exerciseType)) ?? null
}

/* ───────────────────────── Session effort words (CR-10) ───────────────────────── */

/**
 * The modified CR-10 anchors shown with the 0–10 session effort (§10.1 row 10). Session effort is
 * never the 6–10 set RPE (X11).
 */
export const EFFORT_ANCHORS: ReadonlyArray<{ value: number; name: LocalizedText }> = [
  { value: 0, name: t('מנוחה', 'rest', 'repos') },
  { value: 2, name: t('קל', 'easy', 'facile') },
  { value: 3, name: t('בינוני', 'moderate', 'modéré') },
  { value: 5, name: t('קשה', 'hard', 'difficile') },
  { value: 7, name: t('קשה מאוד', 'very hard', 'très difficile') },
  { value: 10, name: t('מרבי', 'maximal', 'maximal') },
]
