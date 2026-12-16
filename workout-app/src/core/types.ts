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
export type Locale = 'he' | 'en' | 'fr'
export type Units = 'kg' | 'lb'
export type ThemePref = 'system' | 'dark' | 'light'

/**
 * Text in every supported language (3.2, D74). Bundled content has all three; a stored record made
 * by an older build (a custom exercise's name, an imported label) may lack `fr` at run time, so
 * read it through `pickText` / `useL().text` (src/i18n), never `t[locale]` alone.
 */
export interface LocalizedText {
  he: string
  en: string
  fr: string
}
export interface LocalizedList {
  he: string[]
  en: string[]
  fr: string[]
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

/**
 * Coarse groups used for filters, weekly volume and colour coding.
 * v3 adds 'mobility': the group of the bundled stretch / mobility / drill items only (V3-SPEC §4.1,
 * §4.5). It stands for no muscle, so it adds nothing to weekly volume.
 */
export type MuscleGroup = 'chest' | 'back' | 'shoulders' | 'arms' | 'legs' | 'core' | 'mobility'

/**
 * The muscle a group stands for: the preselected primary muscle of a new custom exercise, and
 * the muscle its sets count toward if it was saved without one (older custom exercises).
 */
export const GROUP_MAIN_MUSCLE: Record<MuscleGroup, MuscleId | null> = {
  chest: 'chest',
  back: 'lats',
  shoulders: 'side-delts',
  arms: 'biceps',
  legs: 'quads',
  core: 'abs',
  // v3: a mobility item counts toward no muscle (null counts as nothing, stats.setsPerMuscle).
  mobility: null,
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
 *    and `overlays`; `mode` is the figure's look: clay (default), muscles (fibre direction) or the
 *    work map (V3-SPEC §8.1; PoseStill `anatomy`).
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
  | { kind: 'pose'; phase: number; view: PoseView; highlight?: string[]; overlays?: PoseOverlay[]; mode?: 'clay' | 'muscles' | 'work' }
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
  /* ── v3 (d) stretching; all optional, filled from phase 4 on (V3-SPEC §4.1) ── */
  /** Missing = 'strength' (every v2 exercise). */
  kind?: ExerciseKind
  /** Held or done once per side (left, then right). */
  perSide?: boolean
  /** What "right" means for this item, e.g. "the kneeling (back) leg". */
  sideRef?: LocalizedText
  /** Muscles tinted in stills. Never counted as volume. */
  stretched?: MuscleId[]
  /** Default hold, and the optional PNF contract (push seconds and its cue). */
  hold?: { defaultSec: number; pnf?: { pushSec: number; cue: LocalizedText } }
  /** e.g. "strap or towel". */
  equipmentNote?: LocalizedText
}

/** v3: what an exercise is. Missing on an ExerciseDef = 'strength'. */
export type ExerciseKind = 'strength' | 'stretch' | 'mobility' | 'drill'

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
  /* ── v3 (d): used by stretch routines (StretchRoutine.exercises); a lifting slot leaves them unset ── */
  /** Missing = 'manual' (the v2 behaviour). 'auto' = timed holds that advance by themselves. */
  pace?: 'manual' | 'auto'
  holdSec?: number
  /** Countdown before the next item (auto pace). */
  transitionSec?: number
  sidePolicy?: 'both' | 'dominant-extra' | 'dominant-only'
  extraDominantSets?: number
  /** PNF cycles per side (5 s gentle push, then a deeper stretch; V3-SPEC §9.1). Missing or 0 = a plain hold. */
  pnfCycles?: number
}

/**
 * A lifting workout of a program. v3 leaves it UNCHANGED on purpose (V3-SPEC X10, §4.5): stretch
 * routines live in their own table (`StretchRoutine`), so `program.workouts` holds lifting
 * workouts only. A type-level contract test (core/contracts.test.ts) pins its keys.
 */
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
  /* ── v3 (d): a stretch session snapshots its routine slot, so editing or deleting the routine later changes nothing ── */
  pace?: 'manual' | 'auto'
  /** Planned hold per set, seconds (the same number is each set row's planned `durationSec`). */
  holdSec?: number
  /** Countdown before the next item (auto pace); `restSec` is the gap between sides. */
  transitionSec?: number
  /** PNF cycles per side; every cycle is one set (D, D, N, N). Missing or 0 = a plain hold. */
  pnfCycles?: number
}

/**
 * v3: what a session is. Missing (every v1 / v2 session) = lifting. Any non-empty kind is "not
 * lifting": read it with `isLifting` (`@/core/kinds`), never by comparing with 'stretch', so a kind
 * a newer build adds is still kept out of the lifting paths.
 */
export type SessionKind = 'stretch'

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
  /* ── v3, all optional (V3-SPEC §4.1) ── */
  /** (d) Missing = lifting. A stretch session has programId and workoutId null. */
  kind?: SessionKind
  /** (d) The StretchRoutine it was started from. */
  routineId?: ID
  /** (d) The bundled template, e.g. 't3-mobility' (kept if the routine is deleted). */
  templateId?: string
  /** (d) A cool-down started from this lifting session's done view. */
  afterSessionId?: ID
  /** Session effort 0–10 (modified CR-10). NOT the 6–10 set RPE; never used in e1RM or progression. */
  effort?: number | null
  /** (b) Device summary; may arrive after endedAt. */
  metrics?: SessionMetrics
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
  /** v3 (b): start of the working phase, epoch ms (focus mode only). */
  startedAt?: number
  /** v3 (d): per-side holds and reps. */
  side?: 'left' | 'right' | null
}

/* ───────────────────────── v3: stretch routines (d) ───────────────────────── */

/** Weekday index, 0 = Sunday … 6 = Saturday (the same type as features/schedule `WeekdayIndex`). */
export type WeekdayIndex = 0 | 1 | 2 | 3 | 4 | 5 | 6

export type StretchRole = 'warm-up' | 'cool-down' | 'mobility' | 'quick'

/**
 * A stretch routine. Table `routines`, independent of programs (V3-SPEC X10): it never enters
 * `program.workouts`, so the rotation, presets, reminders and editors never see it. Phase 4 seeds
 * and edits it; phase 1 only lands the table.
 */
export interface StretchRoutine {
  id: ID
  /** Bundled template (stretchTemplates.ts); name and description resolve from it in the current language. */
  templateId?: string
  /** Set only when the lifter renames the routine. */
  name?: string
  role: StretchRole
  /** Same slot shape as a lifting workout (pace, holdSec, sidePolicy…). */
  exercises: ProgramExercise[]
  /**
   * Before 3.2: its own weekday slots. Dexie v4 moved them into the weekly plan (`WeekPlanDay`) and
   * dropped the field; only a backup from before 3.2 still carries it (importBackup converts it).
   */
  days?: WeekdayIndex[]
  /** Lifting ProgramWorkout ids whose done view offers this cool-down. */
  offerAfter?: ID[]
  /** false = guide only, no Garmin recording. */
  record?: boolean
  /** A bundled routine is hidden, never deleted. */
  hidden?: boolean
  createdAt: number
  updatedAt: number
}

/* ───────────────────────── v3: device metrics and heart rate (b) ───────────────────────── */

export type MetricsSource = 'watch' | 'health-connect' | 'fit'

/** A device's summary of a session or an activity. */
export interface SessionMetrics {
  source: MetricsSource
  /** As reported. Garmin activity kcal include resting energy [reported]; made active on read (X4). */
  kcalTotal?: number
  /** Only when a source states active kcal (Health Connect ActiveCaloriesBurned). */
  kcalActive?: number
  hrAvg?: number
  hrMax?: number
  /**
   * Garmin's resting heart rate of the day (Health Connect `RestingHeartRateRecord`): the zones and
   * the effort take it when the profile has no resting value of its own (`zoneProfile`).
   */
  hrRest?: number
  /** The watch's zone bounds (`z`), 6 numbers. */
  zones?: number[]
  /** Derived cache: seconds in zones 1–5. */
  zoneSec?: number[]
  distanceM?: number
  /** Health Connect's `metadata.lastModifiedTime` of the record read: a later one on the same id is re-read (W3-A15). */
  modifiedAt?: number
  garmin?: { recorded: boolean; saved: boolean | null; segments: number; sport?: number; subSport?: number; parts?: GarminPart[] }
}

/**
 * v3 (b, phase 2b): one recording segment of Spotter's watch app (V3-SPEC §5.3, §7.1). The watch
 * restarts its recording as segment g + 1 when its app is reopened mid-workout; each part keeps its
 * own calories, because Garmin's kcal restart with the recording (the resting share is taken off per
 * part, §7.8).
 */
export interface GarminPart {
  /** The watch segment (from 1). */
  g: number
  /** The recording's last state: started, saved, discarded or failed. */
  st?: 'started' | 'saved' | 'discarded' | 'failed'
  /** The watch's kcal so far (resting included), and the recorded seconds they cover. */
  kc?: number
  sec?: number
  /** Saved by the watch when its app closed mid-workout (`rec saved partial`). */
  partial?: boolean
}

/** Whose heart-rate series it is. Session and activity ids share one id space (`uid()`). */
export type HeartRateOwner = 'session' | 'activity'

/**
 * A 1 Hz heart-rate series (table `heartRate`, key [ownerId+segment]).
 * Segment 0 = an imported or backfilled series (never 'watch'); watch segments start at 1 and
 * count up when the watch app was reopened mid-workout (X17).
 */
export interface HeartRateSeries {
  ownerId: ID
  owner: HeartRateOwner
  segment: number
  source: MetricsSource
  /** Epoch ms (phone clock) of sample 0. */
  t0: number
  /** Seconds between samples: 1 (imports are resampled to 1 s). */
  stepSec: number
  /** One value per step; 0 = no reading. */
  bpm: number[]
  updatedAt: number
}

/* ───────────────────────── 3.2: the weekly plan and one-off days ───────────────────────── */

/**
 * One thing planned on a day (3.2, requests §6). `id` is stable inside its list (reorder, remove).
 *  - lifting: in the weekly plan a POSITION only: which workout comes from the active program's
 *    fixed days (`Program.schedule.days`), so each program keeps its own lifting days. On a date
 *    (`DayPlan`) it names that date's workout. Rotation mode never plans lifting on a day.
 *  - routine: a stretch routine (table `routines`).
 *  - activity: a catalog activity type (`ACTIVITY_TYPES`, kept as a string like `Activity.type`),
 *    with an optional label for 'other' ("Padel").
 */
export type PlanItem =
  | { id: ID; kind: 'lifting'; workoutId?: ID }
  | { id: ID; kind: 'routine'; routineId: ID }
  | { id: ID; kind: 'activity'; type: string; label?: string }

/**
 * The weekly plan, one row per weekday (table `weekPlan`, key `weekday`, 0 = Sunday): the
 * non-lifting items in their order, and where the day's lifting workout sits among them. A day
 * with a lifting workout and no lifting item has its workout first.
 */
export interface WeekPlanDay {
  weekday: WeekdayIndex
  items: PlanItem[]
  updatedAt: number
}

/**
 * One date planned apart from the weekly plan (table `dayPlans`, key `day`): its whole list of
 * items, replacing that weekday's for that date only. A weekly item missing from it was skipped; an
 * item not in the weekly plan was added; `replaces` names the weekly item a swap stands in for.
 */
export interface DayPlan {
  /** Local 'YYYY-MM-DD'. */
  day: string
  items: Array<PlanItem & { replaces?: ID }>
  updatedAt: number
}

/* ───────────────────────── v3: activities (c) ───────────────────────── */

/**
 * Catalog ids (src/data/activities.ts). `Activity.type` is stored as a plain string: an id this
 * build does not know (a newer backup) is shown as 'other' with its label and kept, never dropped.
 */
export const ACTIVITY_TYPES = ['run', 'treadmill', 'tennis', 'jump-rope', 'other'] as const
export type ActivityTypeId = (typeof ACTIVITY_TYPES)[number]

export type ActivitySource = 'manual' | 'phone' | 'watch' | 'health-connect' | 'fit'
export type ActivityIntensity = 'light' | 'moderate' | 'vigorous'

/** One constant stretch of a treadmill session. Canonical units. */
export interface TreadmillSegment {
  durationSec: number
  /** km/h (mph converted on input). */
  speedKmh: number
  /** Percent grade, 2 = 2 %. Negative = decline. */
  inclinePct: number
}

/**
 * One set of a tennis match, owner first: [games me, games opponent, tiebreak points me, tiebreak
 * points opponent, kind]. Kind 0 a normal set, 1 a set won in a 7-point tiebreak, 2 a match
 * tiebreak (games 1–0 or 0–1, the points in the tiebreak columns), 3 a set that did not finish.
 */
export type TennisSetRow = [number, number, number, number, 0 | 1 | 2 | 3]

/** The match format the watch kept score with (tennis on the watch). */
export interface TennisFormat {
  /** Best of 1 or best of 3. */
  sets: 1 | 3
  /** Advantage (true) or no-ad (a deciding point at 40–40). */
  ad: boolean
  /** A 7-point tiebreak at 6–6. */
  tb: boolean
  /** Best of 3: the deciding set is a match tiebreak to 10. */
  mtb: boolean
  first: 'me' | 'opp'
  doubles: boolean
}

/** A match kept on Spotter's watch app: where its score came from and its recording parts. */
export interface TennisWatchInfo {
  /** The match id ("tw" + start epoch seconds); also the activity id when the summary created it. */
  mid: string
  /** The summary's revision (a match continued after a restore sends v + 1). */
  v: number
  /** Where the score came from: a summary always wins over the FIT file's fields. */
  from: 'summary' | 'fit'
  /** Recording parts: start, end (epoch s), segment g, FIT saved (1) or not (0). */
  parts: Array<[number, number, number, 0 | 1]>
  /** Pause spans (epoch s): the duration leaves them out. */
  pauses?: Array<[number, number]>
  /** The point log, packed (base 4, 15 points per number), and its length. */
  log?: number[]
  n?: number
}

/** Tennis fields of an activity. `result` and `score` are typed by the lifter or kept by the watch. */
export interface ActivityTennis {
  result?: 'won' | 'lost' | 'unfinished' | null
  /** "6-4 7-6(5) 10-8": owner first, ASCII hyphens (shown with en dashes, left to right). */
  score?: string | null
  sets?: TennisSetRow[]
  format?: TennisFormat
  /** Points won by me and by the opponent. */
  points?: [number, number]
  /** Kept score on Spotter's watch app. */
  watch?: TennisWatchInfo
  /**
   * An import of a Spotter watch recording ("Spotter Tennis") whose score has not arrived yet: the
   * entry says to open Spotter on the watch. Cleared when the summary merges in.
   */
  watchPending?: boolean
}

/**
 * A non-lifting activity (table `activities`). Canonical units: seconds, metres, km/h, %, bpm,
 * kcal. Estimates (kcal, pace) are computed on read and never stored.
 */
export interface Activity {
  id: ID
  /** ActivityTypeId, kept as a string (forward compatible). */
  type: string
  /** Required for 'other' ("Padel"); any type: an optional title. */
  label?: string
  /** tennis 'singles' | 'doubles'; treadmill 'run' | 'walk'. */
  variant?: string
  /** tennis 'match' | 'practice'. */
  mode?: string
  startedAt: number
  /** null while a phone-timer activity is live (at most one; found by scan, never by index). */
  endedAt: number | null
  /** Moving time (pauses excluded); the basis for energy and pace. */
  durationSec: number
  distanceM?: number | null
  elevationGainM?: number | null
  /** Treadmill: one or more segments. */
  segments?: TreadmillSegment[]
  /** Jump rope. */
  jumps?: { count?: number | null; rounds?: number | null; workSec?: number | null; doubleUnders?: boolean }
  /** Tennis. */
  tennis?: ActivityTennis
  intensity?: ActivityIntensity | null
  /** Typed by the lifter. A device's numbers live in `metrics`. */
  hrAvg?: number | null
  hrMax?: number | null
  /** Typed ACTIVE kcal; overrides every estimate. */
  kcal?: number | null
  /** Session effort 0–10 (modified CR-10), not the set RPE. */
  effort?: number | null
  notes?: string
  /** A warm-up linked to a lifting session ("Add cardio"). */
  sessionId?: ID | null
  /** Device summary. */
  metrics?: SessionMetrics
  /**
   * Import dedupe key: 'hc:<metadata.id>' | 'fit:<hash>:<start>'. Unique index. OMITTED (never
   * null, never '') for manual entries; the activity helpers strip a null or empty key.
   */
  externalKey?: string
  /** Further source keys after an imported-vs-imported merge (§7.5); not indexed. */
  importKeys?: string[]
  source: ActivitySource
  createdAt: number
  updatedAt: number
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
  /**
   * v2 switch, kept for older builds and backups: always written as `screenAwake !== 'off'`. Read
   * `screenAwake` instead (a v2 row without it maps true → 'always', false → 'off').
   */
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
  /**
   * v2: the language of the exercise names sent to the watch ('en' by default). Ignored since 3.2
   * (D76): the watch follows `locale` unless `watchEnglish` is on. Kept for backups and older builds.
   */
  watchLanguage?: Locale
  /**
   * 3.2 (D76): the watch in English (its exercise names and its own words) whatever the app's
   * language, for a watch on which Hebrew does not read well. Off: the watch follows `locale`.
   */
  watchEnglish: boolean
  /* ── v3 (defaults merged by repo.getSettings / withSettingsDefaults; nothing is migrated) ── */
  /** Distance and pace unit. Follows `units` (kg → km, lb → mi) until the lifter picks one. */
  distanceUnit: DistanceUnit
  /** Treadmill speed unit, remembered from the last entry. */
  treadmillSpeedUnit: SpeedUnit
  /** For heart-rate calories and zones. Kept on the phone and in backup files; never sent anywhere. */
  profile: Profile
  /** Ask "How hard was the session?" (0–10) in the lifting finish sheet (skippable). */
  askSessionEffort: boolean
  /** (a) Derive primary / secondary muscles from the work maps (X7). Off until the owner approves. */
  volumeFromWorkMap: boolean
  /** (a) Show regional splits whose evidence is reasoning only. */
  showReasoningSplits: boolean
  /* ── v3 workout screen and notification (V3-WORKOUT-UX §4.21, §6.2, §6.4) ── */
  /** Focus mode keeps the screen on: smart (holds, sheets, 10 s after a tap), always, or off. */
  screenAwake: ScreenAwake
  /** The workout card: auto (the colour card until Live Updates are verified), card, or live (Android 16+). */
  notificationStyle: NotificationStyle
  /** One rest-end chime in the earbuds while the watch app is open and the phone is silent. */
  earbudChime: boolean
  /** Hidden developer switch (Settings › About, 7 taps): post the Live Update even when the system says it cannot. */
  debugForceLive: boolean
  /** (b) Spotter's watch app records the workout as a Garmin activity (V3-SPEC §4.1, decision 16). */
  garminRecord: boolean
  /** (b) The watch streams heart rate to the phone during a workout; off sends `hs: 0` (V3-SPEC §5.2). */
  watchHeartRate: boolean
  /** (b) Ask the watch to open Spotter when a workout starts and the watch app is not open within 20 s (V3-SPEC §7.9, decision 21). */
  openWatchApp: boolean
  /** (b, phase 2a) Garmin activities through Health Connect (V3-SPEC §7.5 "Mode", decision 11). */
  healthConnectImport: HealthConnectImport
  /* ── v3 stretching (V3-SPEC §4.1, §9, §10.4 rows 34, 42) ── */
  /** The dominant hand: first side and the extra sets of the shoulder items. Missing until the lifter answers (the first stretch start asks); stretching then assumes right. */
  dominantHand?: 'right' | 'left'
  /** One- or two-handed backhand: a one-handed backhand puts extra work on the wrist items. Missing until answered. */
  backhand?: 'one' | 'two'
  /** The modified sleeper stretch is offered (opt-in, off by default, §9.1). */
  stretchSleeper: boolean
  /** 3-2-1 ticks before a hold starts. */
  guidedTicks: boolean
  /* ── 3.2.0 rest display and watch fields (requests §9, §15; DECISIONS D56, D57) ── */
  /** The rest count reads the time since the rest began instead of the time left (the ring still drains). Sent to the watch as `rd`. */
  restCountUp: boolean
  /** The rest count shows the rest's length beside it, "1:22 / 2:00". Sent to the watch as `rd`. */
  restShowTotal: boolean
  /** The fields the watch shows, first first (core/watchFields.ts). Sent to the watch as `wf`. */
  watchFields: WatchFieldId[]
  /* ── 3.2.0 rep counting on the watch (requests §7; DECISIONS D71) ── */
  /** The watch counts each set's reps from the wrist and logs the count (UP / DOWN in the rest correct it). Each counted set carries `mv`. */
  watchRepCount: boolean
}

/** A field the Garmin watch can show (core/watchFields.ts, DECISIONS D56). */
export type WatchFieldId = 'time' | 'hr' | 'zone' | 'set' | 'exercise' | 'elapsed' | 'kcal' | 'prev' | 'sync'

/** The Health Connect import's settings (V3-SPEC §7.5). */
export interface HealthConnectImport {
  /** Read Garmin Connect's records on open and resume (at most every 15 min). Off until the lifter connects. */
  enabled: boolean
  /** Types added at once; any other type waits in History for Add / Dismiss. Default run, treadmill, tennis. */
  auto: ActivityTypeId[]
  /** Walks are imported (as "other") only when on (§7.5 mapping). */
  walks: boolean
}

export type ScreenAwake = 'smart' | 'always' | 'off'
export type NotificationStyle = 'auto' | 'card' | 'live'

export type DistanceUnit = 'km' | 'mi'
export type SpeedUnit = 'kmh' | 'mph'

/** The optional profile (Settings › Profile). Every field may be missing. */
export interface Profile {
  sex?: 'male' | 'female'
  birthYear?: number
  restingHr?: number
  maxHr?: number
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
