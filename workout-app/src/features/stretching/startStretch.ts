/**
 * The entry point the stretch runtime connects to (V3-SPEC §9.3, §4.5):
 *
 *   const session = await startStretchSession(routineId, { afterSessionId })
 *
 * It creates the live `Session` (kind 'stretch', routineId, templateId, afterSessionId; programId
 * and workoutId null, so no program code path can mistake it for a lifting workout) with one
 * `SessionExercise` per routine slot and one `WorkoutSet` per planned hold, in the order
 * `expandSlot` gives (dominant side first). It returns the already live session when there is one
 * (a double tap never creates two), like `repo.startSession`.
 *
 * What the runtime reads from it:
 *  - `SessionExercise.pace / holdSec / transitionSec / pnfCycles` and `restSec` (the gap between
 *    sides) are a snapshot of the routine slot, so editing or deleting the routine later changes
 *    nothing in a live or finished session;
 *  - every `WorkoutSet` is one hold: `side` ('left' | 'right' | null), `durationSec` = the PLANNED
 *    hold until it is logged (the focus plan's target, `PlanSet.target.durationSec`), then the time
 *    actually held. A PNF cycle is its own set (D1, D2, N1, N2); `StretchSet` (lib/expand.ts) gives
 *    the same sequence with `dominant` and `pnf`, if the runtime wants labels.
 * `finishSession` (repo) works unchanged: sets never logged are dropped, an empty session is deleted.
 */
import { db, type FormaDB } from '@/core/db'
import { uid } from '@/core/id'
import { getActiveSession, getSettings } from '@/core/repo'
import type { Session, SessionExercise, StretchRoutine, WorkoutSet } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { dominantSide, expandSlot, type Side } from './lib/expand'
import { routineName } from './lib/seed'

export interface StartStretchOptions {
  /** A cool-down started from this lifting session's done view. */
  afterSessionId?: string
  /** Overrides the settings' dominant hand (tests). */
  dominant?: Side
  /** Overrides the clock (tests). */
  now?: number
}

/** Why a start did nothing. */
export type StartStretchResult = { ok: true; session: Session; resumed: boolean } | { ok: false; reason: 'no-routine' | 'empty' }

/** Pure: the session, its exercises and its sets for a routine. Exported for the runtime's tests. */
export function buildStretchSession(
  routine: StretchRoutine,
  args: { dominant: Side; title: string; now: number; afterSessionId?: string; sleeper?: boolean },
): { session: Session; sets: WorkoutSet[] } {
  const id = uid()
  const exercises: SessionExercise[] = []
  const sets: WorkoutSet[] = []
  for (const slot of routine.exercises) {
    // The modified sleeper never runs while it is off in Settings (§9.1), whatever a routine holds.
    if (slot.exerciseId === 'sleeper-modified' && !args.sleeper) continue
    if (!getStretchItem(slot.exerciseId)) continue
    const planned = expandSlot(slot, args.dominant)
    if (!planned.length) continue
    const hold = planned[0].holdSec
    const se: SessionExercise = {
      id: uid(),
      exerciseId: slot.exerciseId,
      slotId: slot.id,
      repMin: hold,
      repMax: hold,
      restSec: slot.restSec,
      supersetGroup: null,
      pace: slot.pace ?? 'auto',
      holdSec: hold,
      ...(slot.transitionSec != null ? { transitionSec: slot.transitionSec } : {}),
      ...((slot.pnfCycles ?? 0) > 0 ? { pnfCycles: slot.pnfCycles } : {}),
    }
    exercises.push(se)
    for (const p of planned) {
      sets.push({
        id: uid(),
        sessionId: id,
        sessionExerciseId: se.id,
        exerciseId: se.exerciseId,
        index: p.index,
        kind: 'normal',
        weightKg: null,
        reps: null,
        durationSec: p.holdSec,
        rpe: null,
        done: false,
        completedAt: 0,
        createdAt: args.now,
        side: p.side,
      })
    }
  }
  const session: Session = {
    id,
    programId: null,
    workoutId: null,
    title: args.title,
    startedAt: args.now,
    endedAt: null,
    exercises,
    kind: 'stretch',
    routineId: routine.id,
    ...(routine.templateId ? { templateId: routine.templateId } : {}),
    ...(args.afterSessionId ? { afterSessionId: args.afterSessionId } : {}),
  }
  return { session, sets }
}

/** Starts a stretch session from a routine (see the file comment). */
export async function startStretchSession(routineId: string, opts: StartStretchOptions = {}, d: FormaDB = db): Promise<StartStretchResult> {
  const routine = await d.routines.get(routineId)
  if (!routine) return { ok: false, reason: 'no-routine' }
  const settings = await getSettings(d)
  const built = buildStretchSession(routine, {
    dominant: opts.dominant ?? dominantSide(settings.dominantHand),
    title: routineName(routine, settings.locale),
    now: opts.now ?? Date.now(),
    afterSessionId: opts.afterSessionId,
    sleeper: settings.stretchSleeper,
  })
  if (!built.sets.length) return { ok: false, reason: 'empty' }
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const existing = await getActiveSession(d)
    if (existing) return { ok: true, session: existing, resumed: true } as const
    await d.sessions.put(built.session)
    await d.sets.bulkPut(built.sets)
    return { ok: true, session: built.session, resumed: false } as const
  })
}
