# Schedule: requests for the integrator

These come from the fixed-days work (spec §4, contracts §8). They cover files outside the schedule
role's paths (`src/features/programs/**`, `src/features/home/**`, `src/features/schedule/**`,
`src/native/reminders.ts`, `e2e/schedule.spec.ts`). Item 1 is needed for reminders to fire. Item 2
is a bug fix. Items 3 and 4 are notes.

## 1. main.tsx: start the reminder sync at app start (needed)

**What.** Call `initReminders()` from `@/native/reminders` once, after the database is open.

**Where.** `src/main.tsx`, `bootstrap()`, right after `root.render(<App />)`:

```ts
import { initReminders } from '@/native/reminders'
// …
  root.render(<App />)
  initReminders()

  if (native) setupNativeChrome()
```

A static import is fine: the module pulls `@capacitor/local-notifications` and `@capacitor/app`
in only through dynamic imports, and only on native.

**Why.**
- Reminders are one-shot local notifications for the next 28 days (ids 7400 to 7431, channel
  `forma_workout_reminders`).
- `initReminders()` keeps them in sync. It watches the active program, its schedule, the
  language and today's sessions with a Dexie `liveQuery`, and listens to the app's `resume`.
  It also registers the tap listener that opens the Train tab.
- Without the call, nothing is ever scheduled.
- The call is idempotent: a second call returns the same cleanup.
- It is a no-op on the web.
- It never asks for permission. That happens only from the reminder switch in the program
  editor.

## 2. repo.duplicateProgram: carry the fixed days over to the copy (bug)

**What.** Remap the schedule's workout ids to the copy's new workout ids.

**Where.** `src/core/repo.ts`, `duplicateProgram`:

```ts
import { remapSchedule } from '@/features/schedule/schedule'
// …
  const idMap = new Map<string, string>()
  copy.workouts = copy.workouts.map((w) => {
    const id = uid()
    idMap.set(w.id, id)
    return { ...w, id, exercises: w.exercises.map((e) => ({ ...e, id: uid() })) }
  })
  copy.schedule = remapSchedule(copy.schedule, idMap)
```

`remapSchedule` is pure and unit-tested. It leaves a rotation schedule, or `undefined`, as it is.

**Why.**
- The copy gets new workout ids, but `schedule.days` still holds the original ids.
- So every training day of the copy resolves to a deleted workout.
- The editor flags them with a warning, and the Train tab treats them as rest days.

## 3. Optional: `since` on the weekdays schedule (cleaner than a meta key)

**Now.**
- When the days change, the schedule role stores the time in the `meta` table under
  `schedule.since:<programId>` (`src/features/schedule/data.ts`).
- Planned days before that time are never shown as "missed". This avoids a false "missed"
  prompt right after the days are first set.
- The meta row is not part of backups and is not copied by `duplicateProgram`. Without it, only
  yesterday can count as missed, which is safe.

**Proposal.**
- Add `since?: number` (epoch ms) to the `weekdays` variant of `ProgramSchedule` in
  `src/core/types.ts`.
- The schedule role would then set it in `updateSchedule` and read it from the program instead
  of the meta table.
- It would also travel with backups and copies.
- This is not needed for v2.

## 4. Note: `missedWorkout` semantics (`src/features/schedule/schedule.ts`)

- **Any finished session counts.** A finished session on or after the planned day means the day
  is not missed, whatever program or workout it was. This covers a switched program and an
  ad-hoc session.
- **New optional 5th parameter.** `opts: { since?: number }` was added. It is additive, so
  existing calls still work.
- **No current callers outside the schedule role.**
