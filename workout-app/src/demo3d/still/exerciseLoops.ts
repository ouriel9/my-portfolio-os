/**
 * The exercise loops (V3-WORKOUT-UX §3.13): one rep of each lifting clip, rendered ONCE by
 * scripts/exercise-loops.mjs from the clip's hero camera (the whole figure in clay, transparent
 * background) as a horizontal strip of frames, committed under src/assets/exercise-loops, so the
 * focus screen shows what an exercise is with no WebGL and no three.js. This module is the typed
 * lookup: exercise id → its strip. It imports no clip and no three.js; the strip's URL is loaded
 * lazily (`loadLoopUrl`), so only the exercise on screen is ever fetched.
 *
 *   const loop = exerciseLoop(exercise.animation)   // null: no clip, nothing to show
 *   const url = await loadLoopUrl(loop)              // the strip image
 *
 * Keys: the exercise's clip id. For a built-in exercise that is its id (`ExerciseDef.animation`),
 * a custom exercise names the clip it borrows; an unknown id, null and a stretch have no loop.
 */
import { EXERCISE_LOOP_DATA } from './exerciseLoops.data'

/** One generated strip (the manifest row written by the generator). */
export interface ExerciseLoopEntry {
  /** The clip id (= the built-in exercise's id). */
  id: string
  /** File name in src/assets/exercise-loops. */
  file: string
  /** Frames in the strip: one rep, t = k / frames. */
  frames: number
  /** Pixel size of one square cell: the largest CSS size a loop is shown at, times 2 (dpr 2). */
  cell: number
  bytes: number
}

/** The largest CSS size (px) the app shows a loop at: the transition card on REST. The strips' cell is twice it. */
export const LOOP_MAX_CSS = 96
/** One rep of the loop, in ms. */
export const LOOP_REP_MS = 2400

const BY_ID = new Map<string, ExerciseLoopEntry>(EXERCISE_LOOP_DATA.map((e) => [e.id, e]))

/** The strip of an exercise (by its clip id), or null when it has none (no clip, unknown, a stretch). */
export function exerciseLoop(key: string | null | undefined): ExerciseLoopEntry | null {
  return (key ? BY_ID.get(key) : undefined) ?? null
}

/** True when the exercise has a loop. */
export const hasExerciseLoop = (key: string | null | undefined) => exerciseLoop(key) !== null

/** The frame a still shows (reduced motion): the middle of the rep, where the movement is at its far end. */
export const stillFrame = (frames: number) => Math.floor(frames / 2)

const STRIPS = import.meta.glob('../../assets/exercise-loops/*.webp', { query: '?url', import: 'default' }) as Record<string, () => Promise<string>>

/** URLs already loaded in this page: a loop that comes back (REST, then GO) shows at once. */
const LOADED = new Map<string, string>()

/** The strip's URL if it has been loaded before, else undefined (no fetch). */
export const peekLoopUrl = (loop: ExerciseLoopEntry): string | undefined => LOADED.get(loop.id)

/** Loads in flight: every caller of the same strip shares one promise (and one fetch). */
const PENDING = new Map<string, Promise<string | null>>()

/**
 * The strip's image URL (Vite asset URL), loaded on demand; null when the file is missing. A strip
 * already loading returns the same promise, so a caller that awaits it after a mounted loop asked for
 * it resumes only after that loop has its URL.
 */
export function loadLoopUrl(loop: ExerciseLoopEntry): Promise<string | null> {
  const hit = LOADED.get(loop.id)
  if (hit) return Promise.resolve(hit)
  let pending = PENDING.get(loop.id)
  if (!pending) {
    pending = fetchStrip(loop).finally(() => PENDING.delete(loop.id))
    PENDING.set(loop.id, pending)
  }
  return pending
}

async function fetchStrip(loop: ExerciseLoopEntry): Promise<string | null> {
  const load = STRIPS[`../../assets/exercise-loops/${loop.file}`]
  if (!load) return null
  try {
    const url = await load()
    LOADED.set(loop.id, url)
    return url
  } catch {
    return null
  }
}

/** Every entry, in id order (the budget test and the docs). */
export const exerciseLoops = (): readonly ExerciseLoopEntry[] => EXERCISE_LOOP_DATA

/** Total bytes of the committed strips. */
export const exerciseLoopBytes = () => EXERCISE_LOOP_DATA.reduce((n, e) => n + e.bytes, 0)
