/**
 * Spotter — core domain types.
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
  /**
   * Flat cue list (v1). Since v2 it is only the FALLBACK for an exercise without `richCues`
   * (no docs/research/cues/<id>.json yet).
   */
  cues: LocalizedList
  mistakes: LocalizedList
  breathing?: LocalizedText
  notes?: LocalizedText
  /** e.g. "3-1-1-0: …" — code first, then the explanation in each language. */
  tempo?: LocalizedText
  sources?: string[]
  /** v2: 6–10 technique cues, each with a "?" explanation and an optional diagram (docs/V2-CONTRACTS.md §3). */
  richCues?: RichCue[]
  /** v2: pulley height, stance, position and machine settings (docs/V2-CONTRACTS.md §3). */
  setupCard?: SetupCard
}

/* ───────────────────────── v2: setup card, rich cues, diagrams ───────────────────────── */

/**
 * Pulley height RELATIVE TO THE LIFTER'S BODY (every gym numbers its towers differently;
 * the lifter's own hole number lives in ExerciseMemo). Ordered low → high.
 *  floor = the lowest setting; shin ≈ mid-shin; knee; hip = hip crease; navel; chest = nipple line;
 *  shoulder = acromion; above-shoulder ≈ 5–12 cm above the acromion; forehead; above-head = just
 *  above the top of the head; top = the highest setting.
 */
export const PULLEY_HEIGHTS = [
  'floor',
  'shin',
  'knee',
  'hip',
  'navel',
  'chest',
  'shoulder',
  'above-shoulder',
  'forehead',
  'above-head',
  'top',
] as const
export type PulleyHeight = (typeof PULLEY_HEIGHTS)[number]

/** Structured setup for one exercise. Every field is optional: show what applies. */
export interface SetupCard {
  pulley?: {
    height: PulleyHeight
    /** 1 = single tower / one pulley, 2 = both towers of a crossover station. */
    towers: 1 | 2
    /** "Single D-handles", "Rope", "No handle — hold the cable ball"… */
    attachment: LocalizedText
    note?: LocalizedText
  }
  /** Feet, stagger, knees, hip hinge / lean angle. */
  stance?: LocalizedText
  /** Where to stand / sit relative to the tower or machine (distance in steps or cm). */
  position?: LocalizedText
  /** Seat height, pads, handles, backrest angle… (label → value). */
  machine?: Array<{ label: LocalizedText; value: LocalizedText }>
}

/** Camera views a pose diagram can use (same names as the 3D viewer presets). */
export const POSE_VIEWS = ['front', 'side', 'back', 'top', 'three-quarter'] as const
export type PoseView = (typeof POSE_VIEWS)[number]

export const ARROW_DIRS = ['up', 'down', 'forward', 'back', 'in', 'out'] as const
export type ArrowDir = (typeof ARROW_DIRS)[number]

export const LEVEL_AT = ['pulley', 'shoulder', 'hip'] as const
export type LevelAt = (typeof LEVEL_AT)[number]

/**
 * Something drawn on top of a pose still. Joint names: `POSE_JOINTS` / `POSE_TARGETS` in
 * src/demo3d/rig/landmarks.ts (listed in docs/V2-CONTRACTS.md).
 *  - angle: the interior angle at a hinge joint (`ANGLE_JOINTS`), drawn as an arc + "165°".
 *  - level: a horizontal reference line at the pulley (the clip's mean pulley height; cable
 *    clips only) / shoulder (the shoulder-joint centres, ~3–5 cm below the acromion: the height
 *    hands "at shoulder height" meet) / hip height.
 *  - arrow: a motion arrow at a joint or landmark. up / down = WORLD vertical, for every pose,
 *    lying ones included; forward = where the chest faces (a lying lifter: the chest's normal,
 *    toward the ceiling when supine); in / out = toward / away from the midline along the body's
 *    left–right axis.
 * `highlight` names that are both a landmark and a muscle id (`chest`) mean the muscle (a tint,
 * no ring); for a ring at the chest use the `sternum` landmark.
 */
export type PoseOverlay =
  | { type: 'angle'; joint: string }
  | { type: 'level'; at: LevelAt }
  | { type: 'arrow'; joint: string; dir: ArrowDir }

export const ANGLE_SUBJECTS = ['bench', 'joint', 'torso', 'cable'] as const
export type AngleSubject = (typeof ANGLE_SUBJECTS)[number]

export const PATH_SHAPES = ['vertical', 'j-curve', 'arc', 'diagonal'] as const
export type PathShape = (typeof PATH_SHAPES)[number]

export const DIAGRAM_KINDS = ['pose', 'angle', 'path', 'pulley', 'tempo', 'compare'] as const
export type DiagramKind = (typeof DIAGRAM_KINDS)[number]

/**
 * A diagram for a cue's "?" sheet. Semantics (docs/V2-CONTRACTS.md §3):
 *  - pose: a still of THIS exercise's 3D clip at `phase` (normalised clip time 0–1, the `t` of
 *    `clip.frame(t)`), seen from `view`, with `highlight` (joint / landmark names or muscle ids)
 *    and `overlays`.
 *  - angle: an angle or range in degrees. bench: 0 = flat, 90 = upright. torso: lean from
 *    vertical, 0 = upright, + = forward, − = back. joint: interior angle, 180 = straight.
 *    cable: the cable line at the hands vs horizontal, + = rising toward the pulley.
 *    `from === to` draws a single angle.
 *  - path: the hand / bar path shape, with a caption.
 *  - pulley: pulley height relative to a standing figure, 1 or 2 towers.
 *  - tempo: the rep's phases with seconds (e.g. lower 3 s, pause 1 s, lift 1 s).
 *  - compare: a good / bad pair (neither side may itself be a compare).
 */
export type DiagramSpec =
  | { kind: 'pose'; phase: number; view: PoseView; highlight?: string[]; overlays?: PoseOverlay[] }
  | { kind: 'angle'; from: number; to: number; label: LocalizedText; subject: AngleSubject }
  | { kind: 'path'; shape: PathShape; label: LocalizedText }
  | { kind: 'pulley'; height: PulleyHeight; towers: 1 | 2 }
  | { kind: 'tempo'; phases: Array<{ label: LocalizedText; sec: number }> }
  | { kind: 'compare'; good: DiagramSpec; bad: DiagramSpec; goodLabel: LocalizedText; badLabel: LocalizedText }

/** One technique cue with its "?" explanation. */
export interface RichCue {
  /** Stable kebab-case id, unique within the exercise. */
  id: string
  /** The short cue (≤ 90 chars), imperative / infinitive in Hebrew. */
  text: LocalizedText
  /**
   * The "?" explanation for a beginner (3–6 plain sentences): what to do, why it matters,
   * how it should feel, a self-check or analogy, the common way people get it wrong.
   */
  detail: LocalizedText
  /** Only where a picture genuinely helps. */
  diagram?: DiagramSpec
}

/**
 * The lifter's own notes for an exercise, e.g. { key: 'גובה פולי', value: '14' },
 * { key: 'מושב', value: '3' }. Table `exerciseMemos` (pk exerciseId). Kept in sync with the
 * legacy `ExercisePrefs.setup` (label ↔ key) by core/repo.
 */
export interface ExerciseMemoItem {
  key: string
  value: string
}
export interface ExerciseMemo {
  exerciseId: ID
  items: ExerciseMemoItem[]
  updatedAt: number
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
  /** v2: fixed training days. Missing = `{ mode: 'rotation' }` (the v1 behaviour). */
  schedule?: ProgramSchedule
}

/** Seven entries, index 0 = Sunday … 6 = Saturday (display order follows the locale). */
export type WeekdayPlan = [ID | null, ID | null, ID | null, ID | null, ID | null, ID | null, ID | null]

/**
 * How the program's workouts map onto days.
 *  - rotation: next workout in the A → B → A rotation, any day (default).
 *  - weekdays: `days[d]` is the workout id trained on weekday d (0 = Sunday), null = rest day.
 *    `reminder.time` is local 'HH:MM' (24 h).
 */
export type ProgramSchedule =
  | { mode: 'rotation' }
  | { mode: 'weekdays'; days: WeekdayPlan; reminder?: { enabled: boolean; time: string } }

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
  /** Where every week view starts its week: `WeekStartPref` (by language, or the lifter's choice). */
  weekStartsOn: WeekStartPref
  onboarded: boolean
  /** Show RPE input column while logging. */
  showRpe: boolean
  /** v2: what "Start workout" / "Resume" opens: focus mode (default) or the classic list. */
  defaultStartMode: StartMode
  /** v2: let the phone's / watch's music buttons control sets and rest (MediaSession). Off by default. */
  watchMediaControl: boolean
  /** v2: talk to the Spotter Connect IQ watch app when Garmin Connect is installed. On by default. */
  garminEnabled: boolean
  /** v2: language of exercise names sent to the watch (watch fonts may lack Hebrew). */
  watchLanguage: Locale
}

export type StartMode = 'focus' | 'classic'

/**
 * The week-start setting (display only: weekday indexes are always stored Sunday = 0). Resolve it
 * with `weekStartFor` (features/progress/lib/weeks.ts); it is never a week start by itself.
 *  - 0 (`byLanguage`, the default): Sunday in Hebrew, Monday in English (v2 spec §4). Every
 *    install and backup made before this value existed holds 0 too, and there 0 was only ever
 *    the default, never a choice, so they read as "by language" with nothing to rewrite.
 *  - 1 (`monday`): the lifter chose Monday (the same value as before).
 *  - 7 (`sunday`): the lifter chose Sunday (ISO weekday 7). 7 ≡ 0 (mod 7), so an older build
 *    that restores a newer backup still starts its weeks on Sunday.
 */
export type WeekStartPref = 0 | 1 | 7

export const WEEK_START = { byLanguage: 0, monday: 1, sunday: 7 } as const satisfies Record<string, WeekStartPref>
