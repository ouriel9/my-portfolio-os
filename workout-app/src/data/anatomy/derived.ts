/**
 * Primary / secondary lists and weekly volume credit derived from the work maps (V3-SPEC §8.4,
 * X5, X7). Pure functions; nothing here is wired into the app's volume yet.
 *
 * - `primary`   = the v2 muscles with any region at level 3 (1 set);
 * - `secondary` = the v2 muscles whose highest level is 2 (0.5 set);
 * - level 1 is drawn but never counted (X5, D16).
 *
 * The switch `settings.volumeFromWorkMap` (default off, §17 decision 27) decides whether these
 * replace today's lists where volume is counted; the hook is `withWorkMapLists` (requested in
 * `docs/v3-requests/ana.md`). The change list the owner reads before turning it on is pinned below
 * (`SPEC_CHANGES` from V3-SPEC §8.4, `ADDITIONAL_CHANGES` found when the lists were generated) and
 * rendered into `docs/v3-research/derived-lists.md`.
 */
import { MUSCLES, type ExerciseDef, type LocalizedText, type MuscleId } from '@/core/types'
import { regionDef } from './regions'
import { levelCredit, type RegionalWorkMap, type WorkLevel } from './workMap'
import { clipWorkMap } from './workMaps'

export interface MuscleLists {
  primary: MuscleId[]
  secondary: MuscleId[]
}

/** Highest level any region of a v2 muscle reaches in this map (0 = not in the map). */
export function muscleWork(map: RegionalWorkMap, m: MuscleId): WorkLevel {
  let best: WorkLevel = 0
  for (const w of map.regions) if (regionDef(w.region).rollUp === m && w.work > best) best = w.work
  return best
}

/** The derived lists, in `MUSCLES` order. */
export function derivedLists(map: RegionalWorkMap): MuscleLists {
  const primary: MuscleId[] = []
  const secondary: MuscleId[] = []
  for (const m of MUSCLES) {
    const w = muscleWork(map, m)
    if (w === 3) primary.push(m)
    else if (w === 2) secondary.push(m)
  }
  return { primary, secondary }
}

/** Volume credit per v2 muscle for one hard set of this exercise: 1 / 0.5, level 1 and 0 omitted. */
export function setCredits(map: RegionalWorkMap): Partial<Record<MuscleId, number>> {
  const out: Partial<Record<MuscleId, number>> = {}
  for (const m of MUSCLES) {
    const c = levelCredit(muscleWork(map, m))
    if (c > 0) out[m] = c
  }
  return out
}

const CACHE = new Map<string, MuscleLists | null>()

/** The derived lists of an exercise's clip map (the default set-up), or null without a map. */
export function derivedListsFor(exerciseId: string): MuscleLists | null {
  if (!CACHE.has(exerciseId)) {
    const m = clipWorkMap(exerciseId)
    CACHE.set(exerciseId, m ? derivedLists(m) : null)
  }
  return CACHE.get(exerciseId) ?? null
}

/**
 * Wraps an exercise lookup so library exercises with a map report the derived lists; custom
 * exercises and exercises without a map keep their own. Pass it to `setsPerMuscle` only when
 * `settings.volumeFromWorkMap` is on. Volume is computed on read, so past weeks follow too (§8.4).
 */
export function withWorkMapLists<T extends Pick<ExerciseDef, 'primary' | 'secondary'>>(
  lookup: (exerciseId: string) => T | undefined,
): (exerciseId: string) => T | undefined {
  return (exerciseId) => {
    const ex = lookup(exerciseId)
    if (!ex) return ex
    const lists = derivedListsFor(exerciseId)
    return lists ? { ...ex, primary: lists.primary, secondary: lists.secondary } : ex
  }
}

// ── The change list against today's lists

export type ListRole = 'primary' | 'secondary' | null

export interface ListChange {
  exerciseId: string
  muscle: MuscleId
  from: ListRole
  to: ListRole
}

export interface ExplainedChange extends ListChange {
  reason: LocalizedText
}

const roleIn = (l: MuscleLists, m: MuscleId): ListRole =>
  l.primary.includes(m) ? 'primary' : l.secondary.includes(m) ? 'secondary' : null

/** Every muscle whose role differs between today's lists and the derived ones, in `MUSCLES` order. */
export function listChanges(exerciseId: string, today: MuscleLists, derived: MuscleLists): ListChange[] {
  const out: ListChange[] = []
  for (const m of MUSCLES) {
    const from = roleIn(today, m)
    const to = roleIn(derived, m)
    if (from !== to) out.push({ exerciseId, muscle: m, from, to })
  }
  return out
}

/** The changes for every exercise that has a clip map, in the order given. */
export function allListChanges(exercises: readonly Pick<ExerciseDef, 'id' | 'primary' | 'secondary'>[]): ListChange[] {
  return exercises.flatMap((ex) => {
    const d = derivedListsFor(ex.id)
    return d ? listChanges(ex.id, { primary: ex.primary, secondary: ex.secondary }, d) : []
  })
}

const ISO_BRACE: LocalizedText = { he: 'הבטן רק מייצבת (איזומטרי).', en: 'The abs only brace (isometric).' }
const FRONT_DELT_RAISE: LocalizedText = {
  he: 'הפעילות של הכתף הקדמית בהרחקה לצדדים אינה גבוהה מזו שבלחיצת חזה.',
  en: 'Front delt activity in lateral raises is no higher than in the bench press.',
}
const HIP_THRUST: LocalizedText = {
  he: 'היפ תראסט הגדיל את הארבע ראשי ואת המקרבים פחות מסקוואט.',
  en: 'Hip thrusts grew the quads and adductors less than squats.',
}
const CURL_CALVES: LocalizedText = { he: 'עוזר משני בכפיפת הברך.', en: 'A minor helper in knee flexion.' }
const PLANK_ISO: LocalizedText = {
  he: 'מייצב איזומטרי בלבד; בפלאנק נספרים הבטן והאלכסוניים.',
  en: 'An isometric stabiliser only; the plank counts the abs and obliques.',
}

/** V3-SPEC §8.4: the changes the spec lists (from [reg §7]). */
export const SPEC_CHANGES: readonly ExplainedChange[] = [
  { exerciseId: 'leg-press', muscle: 'glutes', from: 'primary', to: 'secondary',
    reason: { he: 'לחיצת רגליים מגדילה את העכוז, אבל פחות מאשר את הרחבים.', en: 'Glute growth from the leg press is real but secondary to the vasti.' } },
  { exerciseId: 'barbell-back-squat', muscle: 'hamstrings', from: 'secondary', to: null,
    reason: { he: 'סקוואט לא הגדיל את ההמסטרינג.', en: 'Squats did not grow the hamstrings.' } },
  { exerciseId: 'barbell-back-squat', muscle: 'abs', from: 'secondary', to: null, reason: ISO_BRACE },
  { exerciseId: 'conventional-deadlift', muscle: 'hamstrings', from: 'primary', to: 'secondary',
    reason: { he: 'ההמסטרינג כמעט לא משנים אורך; מחקרי EMG חלוקים.', en: 'The hamstrings change length little; EMG studies disagree.' } },
  { exerciseId: 'back-extension-45', muscle: 'lower-back', from: 'primary', to: 'secondary',
    reason: { he: 'בביצוע כציר ירך, זוקפי הגו מחזיקים את עמוד השדרה (איזומטרי).', en: 'With the hip-hinge set-up the erectors hold the spine (isometric).' } },
  { exerciseId: 'hip-abduction-machine', muscle: 'glutes', from: 'secondary', to: 'primary',
    reason: { he: 'הרחקת ירך הגדילה את החלק העליון של העכוז הגדול.', en: 'Abduction grew the upper gluteus maximus.' } },
  { exerciseId: 'decline-barbell-bench-press', muscle: 'front-delts', from: 'secondary', to: null,
    reason: { he: 'פחות עבודה של הכתף הקדמית מאשר בלחיצה שטוחה.', en: 'Less front delt work than in the flat press.' } },
  { exerciseId: 'cable-lateral-raise-bilateral', muscle: 'front-delts', from: 'secondary', to: null, reason: FRONT_DELT_RAISE },
  { exerciseId: 'dumbbell-lateral-raise', muscle: 'front-delts', from: 'secondary', to: null, reason: FRONT_DELT_RAISE },
  { exerciseId: 'barbell-hip-thrust', muscle: 'adductors', from: 'secondary', to: null, reason: HIP_THRUST },
  { exerciseId: 'barbell-hip-thrust', muscle: 'quads', from: 'secondary', to: null, reason: HIP_THRUST },
  { exerciseId: 'bulgarian-split-squat', muscle: 'hamstrings', from: 'secondary', to: null,
    reason: { he: 'בדומה לסקוואט, שלא הגדיל את ההמסטרינג.', en: 'By analogy to squats, which did not grow the hamstrings.' } },
  { exerciseId: 'seated-leg-curl', muscle: 'calves', from: 'secondary', to: null, reason: CURL_CALVES },
  { exerciseId: 'lying-leg-curl', muscle: 'calves', from: 'secondary', to: null, reason: CURL_CALVES },
  { exerciseId: 'pull-up', muscle: 'abs', from: 'secondary', to: null, reason: ISO_BRACE },
  { exerciseId: 'seated-cable-row', muscle: 'lower-back', from: 'secondary', to: null,
    reason: { he: 'הגו כמעט לא זז.', en: 'The torso barely moves.' } },
  { exerciseId: 'face-pull', muscle: 'side-delts', from: 'secondary', to: null,
    reason: { he: 'הכתף האמצעית רק מחזיקה את הזרוע למעלה (איזומטרי).', en: 'The side delts only hold the arm up (isometric).' } },
  { exerciseId: 'ab-crunch-machine', muscle: 'hip-flexors', from: 'secondary', to: null,
    reason: { he: 'תלוי במכונה; עוזר משני.', en: 'Depends on the machine; a minor helper.' } },
  { exerciseId: 'hanging-leg-raise', muscle: 'lats', from: 'secondary', to: null,
    reason: { he: 'הרחב הגבי רק מייצב את התלייה.', en: 'The lats only steady the hang.' } },
  { exerciseId: 'lying-ez-bar-skull-crusher', muscle: 'forearms', from: 'secondary', to: null,
    reason: { he: 'אחיזה בלבד.', en: 'Grip only.' } },
  { exerciseId: 'romanian-deadlift', muscle: 'upper-back', from: 'secondary', to: null,
    reason: { he: 'החזקת המוט, בלי קירוב שכמות.', en: 'Holding the bar, with no shoulder-blade retraction.' } },
]

/**
 * Changes the derived lists make that V3-SPEC §8.4 does not list. [reg §7] said "everything not
 * listed derives to the same lists as today", but its own §5 table does not; these are the ones
 * kept because the evidence (A/B) or the X5 level rules support them. The rest were aligned to
 * today's lists (see `workMaps.ts` "align" comments and the derived-lists document).
 */
export const ADDITIONAL_CHANGES: readonly ExplainedChange[] = [
  { exerciseId: 'barbell-bench-press', muscle: 'upper-chest', from: null, to: 'secondary',
    reason: {
      he: 'החלק הבריחי עובד משמעותית גם בלחיצה שטוחה (EMG), כמו שכבר נספר בלחיצת חזה עם משקולות יד.',
      en: 'The clavicular part works substantially in a flat press too (EMG), as the dumbbell bench press already counts.',
    } },
  { exerciseId: 'pec-deck', muscle: 'upper-chest', from: null, to: 'secondary',
    reason: {
      he: 'במחקר של 12 שבועות החלק הבריחי גדל בערך כמו חלק עצם החזה והצלעות.',
      en: 'In a 12-week trial the clavicular part grew about as much as the sternocostal part.',
    } },
  { exerciseId: 'back-extension-45', muscle: 'upper-back', from: 'secondary', to: null,
    reason: {
      he: 'אין עבודה של השכמות; זוקפי הגו בחלק החזי נספרים כגב תחתון.',
      en: 'No shoulder-blade work; the thoracic erectors count as lower back.',
    } },
  { exerciseId: 'standing-overhead-press', muscle: 'abs', from: 'secondary', to: null,
    reason: { he: 'הבטן רק מייצבת (איזומטרי), כמו במתח.', en: 'The abs only brace (isometric), as in the pull-up.' } },
  { exerciseId: 'lat-pulldown', muscle: 'traps', from: null, to: 'secondary',
    reason: {
      he: 'פולי עליון נע כמו מתח, שבו הטרפזים כבר נספרים.',
      en: 'The pulldown moves like the pull-up, which already counts the traps.',
    } },
  { exerciseId: 'parallel-bar-dip', muscle: 'abs', from: 'secondary', to: null,
    reason: { he: 'הבטן רק מייצבת (איזומטרי), כמו במתח.', en: 'The abs only brace (isometric), as in the pull-up.' } },
  { exerciseId: 'push-up', muscle: 'upper-chest', from: null, to: 'secondary',
    reason: { he: 'כמו בלחיצה שטוחה.', en: 'As in the flat press.' } },
  { exerciseId: 'push-up', muscle: 'abs', from: 'secondary', to: null,
    reason: { he: 'הבטן רק מייצבת (איזומטרי), כמו במתח.', en: 'The abs only brace (isometric), as in the pull-up.' } },
  { exerciseId: 'plank', muscle: 'front-delts', from: 'secondary', to: null, reason: PLANK_ISO },
  { exerciseId: 'plank', muscle: 'glutes', from: 'secondary', to: null, reason: PLANK_ISO },
  { exerciseId: 'plank', muscle: 'quads', from: 'secondary', to: null, reason: PLANK_ISO },
]

/** Every change the switch makes, §8.4 first: what the explainer sheet shows before any number moves. */
export const ALL_CHANGES: readonly ExplainedChange[] = [...SPEC_CHANGES, ...ADDITIONAL_CHANGES]
