/**
 * Forma — core domain types.
 *
 * Canonical storage rules:
 *  - All weights are stored in KILOGRAMS (float). Display converts to the user's unit.
 *  - All timestamps are epoch milliseconds (number).
 *  - Calendar days are local 'YYYY-MM-DD' strings.
 *  - IDs are short random strings (see `uid()` in ./id.ts).
 */

export type ID = string
export type Locale = 'he' | 'en'
export type Units = 'kg' | 'lb'
export type ThemePref = 'system' | 'dark' | 'light'

/** Text that exists in both supported languages. */
export interface LocalizedText {
  he: string
  en: string
}
export interface LocalizedList {
  he: string[]
  en: string[]
}

/* ───────────────────────── Muscles & equipment ───────────────────────── */

export const MUSCLES = [
  'chest',
  'upper-chest',
  'front-delts',
  'side-delts',
  'rear-delts',
  'triceps',
  'biceps',
  'brachialis',
  'forearms',
  'lats',
  'upper-back',
  'traps',
  'lower-back',
  'abs',
  'obliques',
  'glutes',
  'abductors',
  'adductors',
  'quads',
  'hamstrings',
  'calves',
  'hip-flexors',
] as const
export type MuscleId = (typeof MUSCLES)[number]

/** Coarse groups used for filters, weekly volume and colour coding. */
export type MuscleGroup = 'chest' | 'back' | 'shoulders' | 'arms' | 'legs' | 'core'

/**
 * The muscle a group stands for: the preselected primary muscle of a new custom exercise, and
 * the muscle its sets count toward if it was saved without one (older custom exercises).
 */
export const GROUP_MAIN_MUSCLE: Record<MuscleGroup, MuscleId> = {
  chest: 'chest',
  back: 'lats',
  shoulders: 'side-delts',
  arms: 'biceps',
  legs: 'quads',
  core: 'abs',
}

export type Equipment =
  | 'barbell'
  | 'dumbbell'
  | 'cable'
  | 'machine'
  | 'bodyweight'
  | 'ez-bar'
  | 'smith'
  | 'other'

/**
 * How a set of this exercise is logged.
 *  - weight_reps:      weight × reps (most exercises)
 *  - bodyweight_reps:  reps, plus optional ADDED weight (positive) or ASSISTANCE (negative)
 *  - duration:         seconds held (plank), optional added weight
 */
export type LogType = 'weight_reps' | 'bodyweight_reps' | 'duration'

/* ───────────────────────── Exercise library ───────────────────────── */

export interface ExerciseContent {
  setup: LocalizedList
  execution: LocalizedList
  cues: LocalizedList
  mistakes: LocalizedList
  breathing?: LocalizedText
  notes?: LocalizedText
  /** e.g. "3-1-1-0: …" — code first, then the explanation in each language. */
  tempo?: LocalizedText
  sources?: string[]
}

export interface ExerciseDef {
  id: ID
  name: LocalizedText
  aliases?: LocalizedList
  equipment: Equipment
  category: 'compound' | 'isolation'
  group: MuscleGroup
  primary: MuscleId[]
  secondary: MuscleId[]
  logType: LogType
  /** Default rep range for new program slots. */
  repRange: [number, number]
  /** Default rest between sets, seconds. */
  restSec: number
  /** Smallest sensible load jump in kg (used by progression suggestions). */
  incrementKg: number
  /** Id of the 3D animation clip; null when no demo exists (custom exercises). */
  animation: string | null
  content?: ExerciseContent
  /** True for user-created exercises (stored in the DB, not the bundled library). */
  custom?: boolean
  /**
   * Custom exercises only: hidden from pickers and the library but kept so
   * logged history still resolves its name. Set via repo.archiveCustomExercise.
   */
  archived?: boolean
  /**
   * Placeholder for an id that has no definition (a set from a backup whose custom exercise is
   * gone; data/library unknownExercise). Its sets count toward no muscle.
   */
  missing?: boolean
  /** Alternatives the user can swap to in one tap. */
  alternatives?: ID[]
  /**
   * Dumbbell exercises are logged PER HAND (the weight of one dumbbell).
   * When true, volume counts the load twice (both hands work).
   */
  perHand?: boolean
}

/**
 * Per-exercise user preferences that persist across sessions and programs:
 * a sticky note and machine/cable setup memory ("seat 4, pin 7, pulley notch 12").
 */
export interface ExercisePrefs {
  exerciseId: ID
  /** Free-text sticky note shown on the exercise card every session. */
  note?: string
  /** Structured setup memory. Keys are free-form labels chosen from presets. */
  setup?: Array<{ label: string; value: string }>
  /** Overrides the library default rest. */
  restSec?: number | null
  /** Overrides the library increment (e.g. a 5 kg stack step). */
  incrementKg?: number | null
  updatedAt: number
}

/* ───────────────────────── Programs ───────────────────────── */

export interface ProgramExercise {
  /** Slot id — unique inside the program. */
  id: ID
  exerciseId: ID
  sets: number
  repMin: number
  repMax: number
  restSec: number
  /** Optional working-weight target (kg). Normally derived from history. */
  targetKg?: number | null
  notes?: string
  /** Slots sharing the same non-empty group are performed as a superset. */
  supersetGroup?: string | null
}

export interface ProgramWorkout {
  id: ID
  /** Short label shown in big type: "A", "B", "Push"… */
  name: string
  /** Optional focus line, e.g. "Chest · Triceps · Shoulders". */
  focus?: string
  exercises: ProgramExercise[]
}

export interface Program {
  id: ID
  name: string
  workouts: ProgramWorkout[]
  createdAt: number
  updatedAt: number
  archived?: boolean
  /**
   * The template this program was installed from (`ProgramTemplate.id`), if any. Lets a language
   * switch translate the template's untouched text (settings/relocalize) even after the user
   * edited some of it. Not set on blank programs; older installs may lack it.
   */
  templateId?: string
}

/* ───────────────────────── Sessions & sets ───────────────────────── */

export type SetKind = 'warmup' | 'normal' | 'drop' | 'failure'

export interface SessionExercise {
  /** Instance id inside the session. */
  id: ID
  exerciseId: ID
  /** Program slot this came from (for "previous" lookup + progression). */
  slotId?: ID | null
  repMin: number
  repMax: number
  restSec: number
  notes?: string
  supersetGroup?: string | null
}

export interface Session {
  id: ID
  programId?: ID | null
  workoutId?: ID | null
  /** Snapshot of the workout label at the time ("A"). */
  title: string
  focus?: string
  startedAt: number
  /** null while the workout is in progress. */
  endedAt: number | null
  notes?: string
  bodyweightKg?: number | null
  exercises: SessionExercise[]
}

export interface WorkoutSet {
  id: ID
  sessionId: ID
  sessionExerciseId: ID
  exerciseId: ID
  /** Order inside its session exercise (0-based). */
  index: number
  kind: SetKind
  /** kg. For bodyweight_reps this is ADDED load (negative = assistance). */
  weightKg: number | null
  reps: number | null
  durationSec?: number | null
  rpe?: number | null
  done: boolean
  /** When the set was ticked; used for history ordering. 0 when not done. */
  completedAt: number
  createdAt: number
}

/* ───────────────────────── Body & settings ───────────────────────── */

export interface BodyweightEntry {
  id: ID
  /** 'YYYY-MM-DD' local day. */
  day: string
  kg: number
  createdAt: number
}

export interface Settings {
  id: 'app'
  locale: Locale
  units: Units
  theme: ThemePref
  activeProgramId: ID | null
  /** Default rest when an exercise has none. */
  defaultRestSec: number
  autoStartRest: boolean
  restSound: boolean
  restVibration: boolean
  keepScreenOn: boolean
  /** Bar weight in kg used by the plate calculator. */
  barKg: number
  /** Plates available (kg each, per side). */
  platesKg: number[]
  /** 0 = Sunday (Israel), 1 = Monday. */
  weekStartsOn: 0 | 1
  onboarded: boolean
  /** Show RPE input column while logging. */
  showRpe: boolean
}
