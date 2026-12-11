# ACT requests

## Reminders: skip today only for a lifting session (phase 4)
- What: the "trained today, no reminder" check counts lifting sessions only, so a stretch session
  (phase 4) never silences the lifting reminder. Activities are in their own table and already do
  not count.
- Where: `src/native/reminders.ts`, `loadInput()`, the `skipToday` line.
- Why: V3-SPEC §4.5 (`reminderPlan`: lifting days only) and §6.3.
- Proposal:
  ```ts
  import { isLifting } from '@/core/kinds'
  skipToday = (await db.sessions.where('startedAt').aboveOrEqual(startOfDay(now)).filter(isLifting).count()) > 0
  ```
- Status: applied in 8b46a96 (`.filter(isLifting)` on the start-of-today count).

## V3-SPEC §6.2: two verified running rows left out of the interpolation
- What: decide whether the running anchors include Compendium 12045 (5.5 mph, 9.6 MET) and 12060
  (6.7 mph, 10.5 MET). Both are verified at the official 2024 source and are kept in
  `src/data/compendium.ts`, but `RUNNING_ANCHOR_CODES` leaves them out because the §6.2 worked
  example (8 km in 45:00 → 555 kcal, codes 12050 / 12070) is defined without them. With them, that
  example reads 10.35 MET (+0.9 %, about 560 kcal).
- Where: `docs/V3-SPEC.md` §6.2 (lead); `src/data/compendium.ts` `RUNNING_ANCHOR_CODES` (ACT) follows.
- Why: the spec should name the anchor set; today it is implied by the fixture.
- Proposal: keep the fixture as is (no change), or add both codes and update the fixture to 560.
- Status: declined: the spec's worked example defines the anchor set (§6.2: 8 km in 45:00 → MET 10.26, ≈ 555 kcal). `RUNNING_ANCHOR_CODES` and the fixture stay as they are; 12045 and 12060 stay in `compendium.ts` as verified rows outside the interpolation.

## Chip and ChipGroup in `src/ui`, with a one-line scrolling row
- What: move `Chip` / `ChipGroup` (and `CHIP_UNIT`) from `src/features/exercises/components/Chip.tsx`
  to `src/ui/Chip.tsx`, re-exported from the old path, and give `ChipGroup` a `scroll` prop (one
  line, horizontal scroll, `flex-nowrap`, hidden scrollbar).
- Where: `src/features/exercises/components/Chip.tsx` (ANA) → `src/ui/Chip.tsx`; then
  `src/features/history/HistoryPage.tsx` (ACT) switches to `<ChipGroup scroll>`.
- Why: History's filter chips (V3-SPEC §10.1 row 11) import a component from the exercises feature,
  and `ChipGroup` always sets `flex-wrap`, so History overrides it with `flex-nowrap!` (cn() does
  not merge Tailwind classes). With up to 10 chips the wrapped layout took three lines at 360 px.
- Proposal:
  ```tsx
  export function ChipGroup({ label, children, single, scroll, className }: { …; scroll?: boolean }) {
    return (
      <div role={single ? 'radiogroup' : 'group'} aria-label={label}
        className={cn('flex gap-2', scroll ? 'flex-nowrap overflow-x-auto [scrollbar-width:none]' : 'flex-wrap', className)}>
        {children}
      </div>
    )
  }
  ```
- Status: applied in 0a8bc90 (`src/ui/Chip.tsx`, exported from `@/ui`; the old path re-exports it) and 294ca36 (History uses `<ChipGroup scroll>`).

## Notification id 7302 is shared by the rest timer and the workout session (AC-U11)
- What: let `WorkoutNotifications` / `WorkoutCopy` (workoutSession block) use 7302, the rest-over
  alert, which V3-WORKOUT-UX §4.1 shares with the rest timer on purpose ("shared with the rest
  timer, so the two can never double"; only one class owns it at a time, §4.10). Document 7404 /
  7405 (live activity) and request codes 7432–7451 in the workoutSession block's comment.
- Where: `src/core/notificationIds.ts` (`NOTIFICATION_ID_BLOCKS` comment, a new `SHARED_IDS`),
  `src/core/notificationIds.test.ts` (the "outside" filter).
- Why: the FOCUS-NATIVE work in progress posts the alert as 7302 from `WorkoutNotifications.java`;
  the full suite then fails "every 7xxx id … sits in its owner's block" (4 hits, all 7302). Found
  by FOCUS-APP while running the full suite; not caused by FOCUS-APP files.
- Proposal:
  ```ts
  /** Ids two owners post on purpose (one at a time): the rest-over alert (V3-WORKOUT-UX §4.1, §4.10). */
  export const SHARED_IDS: Readonly<Record<number, readonly IdBlockName[]>> = { 7302: ['restTimer', 'workoutSession'] }
  // test: const outside = found.filter(({ n, block }) => !inBlock(NOTIFICATION_ID_BLOCKS[block], n) && !SHARED_IDS[n]?.includes(block))
  ```
- Status: declined: `WorkoutNotifications.ID_ALERT` reuses `RestTimerNotifications.ID_FINISHED` instead (one class owns 7302 at a time, V3-WORKOUT-UX §4.10), so `notificationIds.ts` and its test need no `SHARED_IDS`

## The Progress week card counts Garmin's calories for a workout the watch recorded
- What: when a lifting session carries device calories (`session.metrics`), the week card's lifting
  kcal uses Garmin's active number (resting removed) instead of Spotter's MET estimate, the same number
  History's row, the workout page and its energy sheet now show.
- Where: `src/features/progress/components/WeeklyMuscleSets.tsx` (the `liftingKcal.set(...)` line).
- Why: decision 17 (Garmin's kcal without resting is the headline; V3-SPEC §7.8). After FOCUS-APP part 3
  (commits 297297a, 60c93d9) History shows Garmin's number while Progress still sums the estimate, so the
  two screens disagree for the same workout. Found by FOCUS-APP; not a FOCUS-APP path.
- Proposal:
  ```ts
  import { deviceEnergy } from '@/features/history/lib/deviceEnergy'
  // …
  const kg = session.bodyweightKg ?? bwAt(session.startedAt)
  const device = deviceEnergy(session, kg)?.active
  liftingKcal.set(session.id, device ?? sessionEnergy(session, sets, groupOf, bwAt, activities ?? [])?.kcal ?? 0)
  ```
- Status: applied in e14119e (`workoutKcal` in `src/features/progress/lib/weekVolume.ts`: Garmin's active kcal first, the estimate otherwise)
