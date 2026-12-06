/**
 * Dev-only demo data: ~10 weeks of realistic A/B history for the owner's
 * program (with progressive overload, a few misses, PRs, bodyweight trend).
 * Used for screenshots / visual QA. Call `window.__formaSeedDemo()` in dev,
 * or navigate to `#/dev/seed`.
 */
import { db } from '@/core/db'
import { uid } from '@/core/id'
import { dayKey } from '@/core/dates'
import { getSettings, updateSettings } from '@/core/repo'
import type { Session, SessionExercise, WorkoutSet } from '@/core/types'
import { ensureSeed, installTemplate } from '@/app/seed'

/** Deterministic PRNG so screenshots are stable. */
function rng(seed: number) {
  let s = seed >>> 0
  return () => {
    s = (s * 1664525 + 1013904223) >>> 0
    return s / 2 ** 32
  }
}

const START_KG: Record<string, number> = {
  'barbell-bench-press': 70, 'decline-barbell-bench-press': 65, 'pec-deck': 45, 'rope-triceps-pushdown': 25,
  'overhead-cable-triceps-extension': 20, 'cable-lateral-raise-bilateral': 7.5, 'face-pull': 20, 'cable-reverse-fly': 10, 'ab-crunch-machine': 40,
  'pull-up': 0, 'seated-cable-row': 55, 'seated-dumbbell-curl': 12, 'seated-hammer-curl': 14, 'preacher-curl-machine': 25,
  'leg-press': 140, 'leg-press-calf-raise': 100, 'leg-extension': 45, 'seated-leg-curl': 40, 'hip-abduction-machine': 50,
  'hip-adduction-machine': 50, 'back-extension-45': 0, 'side-back-extension': 0,
}

export async function seedDemoHistory(opts: { weeks?: number; leaveActive?: boolean } = {}) {
  const weeks = opts.weeks ?? 10
  await db.transaction('rw', [db.sessions, db.sets, db.bodyweights, db.programs, db.settings], async () => {
    await db.sessions.clear()
    await db.sets.clear()
    await db.bodyweights.clear()
  })
  await ensureSeed()
  if ((await db.programs.count()) === 0) await installTemplate('my-ab')
  const settings = await getSettings()
  const program =
    (settings.activeProgramId ? await db.programs.get(settings.activeProgramId) : undefined) ??
    (await db.programs.toCollection().first())!
  const rand = rng(42)
  const now = Date.now()
  const DAY = 864e5
  const start = now - weeks * 7 * DAY
  const load: Record<string, number> = { ...START_KG }
  const reps: Record<string, number> = {}
  const sessions: Session[] = []
  const sets: WorkoutSet[] = []
  let w = 0
  // 4 sessions/week alternating A/B: Sun, Mon, Wed, Thu at ~18:30
  for (let day = 0; day < weeks * 7; day++) {
    const t0 = start + day * DAY
    const dow = new Date(t0).getDay()
    if (![0, 1, 3, 4].includes(dow)) continue
    if (rand() < 0.08) continue // skipped day
    const workout = program.workouts[w % program.workouts.length]
    w++
    const startedAt = new Date(new Date(t0).setHours(18, 20 + Math.floor(rand() * 30), 0, 0)).getTime()
    const sessionId = uid()
    let t = startedAt + 6 * 60_000
    const exercises: SessionExercise[] = []
    for (const slot of workout.exercises) {
      const se: SessionExercise = { id: uid(), exerciseId: slot.exerciseId, slotId: slot.id, repMin: slot.repMin, repMax: slot.repMax, restSec: slot.restSec }
      exercises.push(se)
      const id = slot.exerciseId
      const base = load[id] ?? 20
      const target = reps[id] ?? slot.repMin + 1
      let allTop = true
      for (let k = 0; k < slot.sets; k++) {
        const fatigue = Math.floor(k * 0.6 + rand() * 1.4)
        const r = Math.max(slot.repMin - 2, Math.min(slot.repMax + 1, target - fatigue + (rand() < 0.25 ? 1 : 0)))
        if (r < slot.repMax) allTop = false
        t += (slot.restSec + 35 + rand() * 30) * 1000
        sets.push({
          id: uid(), sessionId, sessionExerciseId: se.id, exerciseId: id, index: k, kind: 'normal',
          weightKg: base, reps: r, rpe: null, done: true, completedAt: t, createdAt: t,
        })
      }
      // double progression
      if (allTop) {
        const inc = id.includes('dumbbell') || id.includes('curl') ? 2 : id === 'pull-up' || id.startsWith('back-ext') || id.startsWith('side-back') ? 0 : 2.5
        load[id] = base + inc
        reps[id] = slot.repMin
      } else {
        reps[id] = Math.min(slot.repMax, target + (rand() < 0.6 ? 1 : 0))
      }
      if (id === 'pull-up' && allTop) reps[id] = slot.repMax
    }
    const endedAt = t + 4 * 60_000
    sessions.push({ id: sessionId, programId: program.id, workoutId: workout.id, title: workout.name, focus: workout.focus, startedAt, endedAt, exercises })
  }
  const bodyweights = Array.from({ length: weeks * 2 }, (_, i) => {
    const t = start + i * 3.5 * DAY
    return { id: uid(), day: dayKey(t), kg: Math.round((82.4 - i * 0.12 + (rand() - 0.5) * 0.8) * 10) / 10, createdAt: t }
  })
  await db.transaction('rw', [db.sessions, db.sets, db.bodyweights], async () => {
    await db.sessions.bulkPut(sessions)
    await db.sets.bulkPut(sets)
    await db.bodyweights.bulkPut(bodyweights)
  })
  await updateSettings({ onboarded: true })
  return { sessions: sessions.length, sets: sets.length }
}

declare global {
  interface Window {
    __formaSeedDemo?: typeof seedDemoHistory
  }
}
if (import.meta.env.DEV && typeof window !== 'undefined') window.__formaSeedDemo = seedDemoHistory
