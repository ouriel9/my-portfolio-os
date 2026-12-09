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
- Status: open

## V3-SPEC §6.2: two verified running rows left out of the interpolation
- What: decide whether the running anchors include Compendium 12045 (5.5 mph, 9.6 MET) and 12060
  (6.7 mph, 10.5 MET). Both are verified at the official 2024 source and are kept in
  `src/data/compendium.ts`, but `RUNNING_ANCHOR_CODES` leaves them out because the §6.2 worked
  example (8 km in 45:00 → 555 kcal, codes 12050 / 12070) is defined without them. With them, that
  example reads 10.35 MET (+0.9 %, about 560 kcal).
- Where: `docs/V3-SPEC.md` §6.2 (lead); `src/data/compendium.ts` `RUNNING_ANCHOR_CODES` (ACT) follows.
- Why: the spec should name the anchor set; today it is implied by the fixture.
- Proposal: keep the fixture as is (no change), or add both codes and update the fixture to 560.
- Status: open
