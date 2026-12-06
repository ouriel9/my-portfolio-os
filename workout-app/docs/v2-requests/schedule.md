# Schedule: requests for the integrator

These come from the fixed-days work (spec §4, contracts §8). They cover files outside the schedule
role's paths (`src/features/programs/**`, `src/features/home/**`, `src/features/schedule/**`,
`src/native/reminders.ts`, `e2e/schedule.spec.ts`). Item 1 is needed for reminders to fire. Item 2
is a bug fix (worked around in this role's own callers). Item 5 is a contracts addition every
Android role needs. Items 3, 4 and 6 are notes.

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
- Reminders are one-shot local notifications for the next 28 days (ids 7600 to 7631, channel
  `forma_workout_reminders`; see item 5).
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

**Status.** Both UI callers (Programs list, program editor menu) now go through
`duplicateProgramKeepingDays` (`src/features/programs/data.ts`, unit-tested), which remaps the
copy's days after `repo.duplicateProgram` and copies the plan history meta rows. The root fix
above is still wanted so any other caller (backup tools, future code) gets it too; the wrapper
stays correct after it lands (already-mapped ids pass through `remapSchedule` unchanged).

## 3. Optional: plan history on the weekdays schedule (cleaner than meta keys)

**Now.** The plan history lives in the `meta` table (`src/features/schedule/history.ts`):
- `schedule.since:<programId>`: when the fixed days were switched on (rotation → fixed days).
  Only that moves it. Day picks, quick fills and undos no longer do, so a small edit never wipes
  the week's done / missed days.
- `schedule.changed:<programId>`: per weekday (0 = Sunday), when its workout last changed. A day
  is judged against the plan only from then on (turning last Wednesday's rest into B today does
  not report it as missed; editing Saturday leaves Wednesday's missed A as it was). An undo
  restores the map it had.
- Neither row is part of backups. Without them every past planned day of the week is judged.
  "Duplicate program" copies them (item 2).

**Proposal.**
- Add `since?: number` and `changed?: Partial<Record<0|1|2|3|4|5|6, number>>` (epoch ms) to the
  `weekdays` variant of `ProgramSchedule` in `src/core/types.ts`.
- The schedule role would then keep them on the program instead of the meta table, so they
  travel with backups and copies.
- This is not needed for v2.

## 4. Contracts §8 note: what "trained" means (`src/features/schedule/schedule.ts`)

Please add to V2-CONTRACTS §8:

> "Trained on a day" = a finished session of **any** program that started that local day
> (`trainedOn`). One rule for the week strip's `done`, the Train hero's "today's workout is done"
> and `missedWorkout`, so the strip and the hero never disagree, and a lifter who switched
> programs is not told a workout "is still waiting". `missedWorkout(program, sessions, now?,
> lookbackDays = 1, history?: PlanHistory)`: the 5th parameter (`{ since?, changed? }`) is
> additive.

- §8 currently says "no finished session of the program"; the code has counted any program for
  `missedWorkout` since the first round, and now `doneToday` follows the same rule (it used to
  require this program, which let the strip show today as done while the hero still offered
  today's workout).
- `weekProgress` ("N/M workouts this week") = days trained, one per day, capped at the planned
  days; the line is hidden when no day is planned.
- No callers outside the schedule role.

## 5. V2-CONTRACTS §6: reserved Android notification ids and request codes (needed)

**What.** Add a table to V2-CONTRACTS §6 (native session bridge), so every role that posts a
notification or builds a PendingIntent picks from its own block:

| owner | block | used for |
|---|---|---|
| rest timer (`RestTimerNotifications.java`, `features/timer/sync.ts` iOS) | 7300–7319 | ids 7301 countdown, 7302 finished (iOS 7301); request codes 7310–7316 |
| workout session (NATIVE: `WorkoutNotifications` / `WorkoutMedia` / `WorkoutSession.java`) | 7400–7499 | id 7401 ongoing; request codes 7420–7430 |
| training-day reminders (SCHEDULE: `src/native/reminders.ts`) | 7600–7631 | notification ids AND the plugin's tap PendingIntent request codes (same number) |

**Why.**
- `@capacitor/local-notifications` posts a reminder with `notify(id)` and builds its tap intent
  as `PendingIntent.getActivity(ctx, id, <launcher intent for MainActivity>, …)`.
- A reminder id equal to a native notification id replaces that notification (the ongoing
  workout notification, while a session runs).
- A reminder id equal to a native `getActivity` request code with the same launcher intent is the
  same PendingIntent (extras are ignored by `filterEquals`): one cancels or rewrites the other.
- The first round used 7400–7431, which collided with NATIVE's 7401 and 7420–7430. Reminders now
  use 7600–7631. `src/features/schedule/reminders.test.ts` reads every `*.java` file under
  `android/app/src/main/java` and fails if any 7xxx literal there falls in the reminder block.

## 6. Note: week start of the fixed-days views

- Program editor day chips: Sunday first in Hebrew, Monday first in English (spec §4, display
  only), so the quick presets read Sun · Tue · Thu / Mon · Wed · Fri.
- Train tab week strip and its "N/M workouts this week": a calendar week, so it follows
  `weekStartFor(locale, settings.weekStartsOn)` like History, Progress and the rotation "This
  week" (Hebrew: Sunday; English: the setting, default Sunday). Before, English always used
  Monday there and ignored the setting.
- If the integrator wants the English editor chips to follow the setting too, change
  `scheduleWeekStart` in `src/features/schedule/schedule.ts` (a one-line change in the schedule role).
