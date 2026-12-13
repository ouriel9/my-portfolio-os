/**
 * V3-SPEC §4.5 contract tests: stretch routines never touch programs (X10).
 *  1. `ProgramWorkout` gains no field in v3 (type-level: this file stops compiling under
 *     `npx tsc -b` when a key is added or removed), so a routine cannot be stored as one.
 *  2. Saving, editing, deleting and running routines, and a backup restore that carries routines,
 *     leave every `programs` row deep-equal to before.
 */
import { describe, expect, expectTypeOf, it } from 'vitest'
import { FormaDB } from './db'
import * as repo from './repo'
import { deleteRoutine, getRoutines, saveRoutine } from './routines'
import { startActivity } from './activities'
import type { Program, ProgramWorkout, Session, StretchRoutine } from './types'
import { TEMPLATES } from '@/data/programs'

/** Every key ProgramWorkout has, and nothing else. */
const PROGRAM_WORKOUT_KEYS = { id: true, name: true, focus: true, exercises: true } satisfies Record<keyof ProgramWorkout, true>
// The reverse direction: a key added to ProgramWorkout is missing here and fails to compile.
const _exhaustive: Record<keyof ProgramWorkout, true> = PROGRAM_WORKOUT_KEYS
void _exhaustive

describe('ProgramWorkout is unchanged in v3', () => {
  it('has exactly the v2 fields', () => {
    expectTypeOf<keyof ProgramWorkout>().toEqualTypeOf<'id' | 'name' | 'focus' | 'exercises'>()
    expect(Object.keys(PROGRAM_WORKOUT_KEYS).sort()).toEqual(['exercises', 'focus', 'id', 'name'])
  })

  it('a routine is not a ProgramWorkout (it has no name or focus, and a role)', () => {
    expectTypeOf<StretchRoutine>().not.toMatchTypeOf<ProgramWorkout>()
    expectTypeOf<keyof StretchRoutine>().toEqualTypeOf<
      'id' | 'templateId' | 'name' | 'role' | 'exercises' | 'days' | 'offerAfter' | 'record' | 'hidden' | 'createdAt' | 'updatedAt'
    >()
  })
})

describe('programs are untouched by routine work', () => {
  it('saving, editing, deleting and running routines, and a restore with routines, leave every program row deep-equal', async () => {
    const d = new FormaDB('contracts-programs')
    const programs: Program[] = TEMPLATES.map((t) => t.build('he'))
    programs[0].schedule = { mode: 'weekdays', days: [programs[0].workouts[0].id, null, programs[0].workouts[1].id, null, null, null, null] }
    for (const p of programs) await repo.saveProgram(p, d)
    await repo.activateProgram(programs[0].id, d)
    const before = structuredClone(await d.programs.toArray())
    const settingsBefore = await repo.getSettings(d)

    const r: StretchRoutine = {
      id: 'r1',
      templateId: 't2-a',
      role: 'cool-down',
      exercises: [{ id: 'x1', exerciseId: 'doorway-pec-stretch', sets: 2, repMin: 1, repMax: 1, restSec: 0, pace: 'auto', holdSec: 30 }],
      days: [0, 3],
      offerAfter: [programs[0].workouts[0].id],
      createdAt: 1,
      updatedAt: 1,
    }
    await saveRoutine(r, d)
    await saveRoutine({ ...r, name: 'אחרי A', exercises: [...r.exercises, { ...r.exercises[0], id: 'x2', holdSec: 45 }] }, d)
    await saveRoutine({ ...r, id: 'r2', role: 'mobility', hidden: true }, d)
    await deleteRoutine('r2', d)
    expect((await getRoutines(d)).map((x) => x.id)).toEqual(['r1'])

    // "Running" a routine: a stretch session (programId / workoutId null) logged and finished.
    const stretch: Session = { id: 'st', kind: 'stretch', routineId: 'r1', templateId: 't2-a', programId: null, workoutId: null, title: 'אחרי A', startedAt: Date.now(), endedAt: null, exercises: [{ id: 'se', exerciseId: 'doorway-pec-stretch', repMin: 1, repMax: 1, restSec: 0 }] }
    await d.sessions.put(stretch)
    await d.sets.put({ id: 'h1', sessionId: 'st', sessionExerciseId: 'se', exerciseId: 'doorway-pec-stretch', index: 0, kind: 'normal', weightKg: null, reps: null, durationSec: 30, side: 'left', done: true, completedAt: Date.now(), createdAt: Date.now() })
    expect(await repo.finishSession('st', d)).toMatchObject({ kind: 'stretch' })
    // An activity on the side changes nothing either.
    await startActivity({ type: 'tennis', variant: 'doubles' }, d)

    expect(await d.programs.toArray()).toEqual(before)
    expect((await repo.getSettings(d)).activeProgramId).toBe(settingsBefore.activeProgramId)

    // A backup restore that carries the routines restores the same program rows.
    const exported = JSON.parse(JSON.stringify(await repo.exportBackup(d)))
    await repo.importBackup(exported, d)
    expect(await d.programs.toArray()).toEqual(before)
    expect((await d.routines.toArray()).map((x) => x.id)).toEqual(['r1'])
    d.close()
  })
})
