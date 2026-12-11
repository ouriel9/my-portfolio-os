# Report: rest-timer-31-fix

## Rest timer read 31 after "+30 s": the app is wrong, not the test

**Verdict:** the bug is in the app. The test's 29–30 check is correct.

The spec says "+30 s" from overtime sets `restEndsAt = now + 30 s` and goes back to REST (V3-WORKOUT-UX §4.4 actions row, and §2.2 "REST: the time left"). So right after the press the dock must read exactly 0:30. It turns 0:29 once a full second has passed. 31 is never correct.

The fix is commit **d0b1f17** on branch `fix-rest31` in `/home/user/wt-flk`. It is signed, not pushed, and the trailer is exact.

### Root cause
`workout-app/src/features/timer/useRestClock.ts` computed the clock as `readClock(s, s.endsAt != null ? now : Date.now())`. Here `now` is a state value that only the hook's own per-second tick updates.

- **The stale time:** nothing ticks while no rest is running (idle, paused, or the green "rest is over" state). So `now` stays frozen at the moment the last rest ended.
- **The wrong frame:** on the render where a new `endsAt` arrives, the remaining time is measured against that old `now`. That render can be "+30" from overtime, the first set's tick, or resume. It shows the rest plus the time spent idle.
- **Why it stays on screen:** the fix-up `setNow` runs in a passive effect at default priority, which is a separate task. The wrong frame is committed, with `data-rest-over` already removed, and stays for about one frame.
- **Why the e2e sees 31:** its overtime before the press is under a second, so `ceil(30.x)` gives 31. The test only fails when its single read lands in that one-frame window. That is why it fails roughly 2 runs in 20.

It is not a `ceil` rounding problem. `readClock`'s maths is correct.

### Evidence
I added a MutationObserver probe in the browser against my own preview build:

- **Before the fix, every run:**
  - The first frame after the press was "0:31", then "0:30" 11–17 ms later in a separate task.
  - When the press came about 20 s into overtime, the first frame was "0:51".
- **A second, lasting defect, visible to the owner:** `DrainBar` creates its animation on that first frame, keyed on `endsAt|totalSec`, and never redoes it. So the bar keeps the wrong duration for the whole rest. I read it with `getAnimations()`:
  - a 3:00 rest started 20 s after the screen opened filled over 200.9 s instead of 180 s;
  - "+30" about 20 s into overtime filled over 50.7 s instead of 30 s.
- **After the fix:** the first frame is "0:30", and the bars fill over 179.998 s and 29.999 s.

`useRestOver` (the late line in `RestDock.tsx`) had the same pattern. When a finish was found late, it showed "0:00" for one frame. A finish more than 30 minutes old turned the dock green for one frame.

### The fix
- **`useRestClock.ts`:** the clock is now always read with `Date.now()` at render time (`readClock(s, Date.now())`). The tick state is only a trigger to re-render, and the redundant `setNow` when a rest ends is gone.
- **`RestDock.tsx`:** in `useRestOver`, `now = Date.now()` at render time.

### New unit tests (fake timers, every committed frame recorded)
All of them fail on the old code and pass with the fix.

- **`src/features/timer/useRestClock.test.tsx`** (7 tests):
  - "+30" after 1, 400, 999 and 42,400 ms of overtime: the first frame is 30, `remainingMs` is 30000, the bar animates over 30000 ms, it still shows 30 at 999 ms and 29 at 1007 ms.
    - Old code: [31, 30] for the three short overtimes and [73, 30] for 42.4 s.
  - First rest after 20 s on the screen: [180], bar 180000.
    - Old code: [200, 180].
  - Resume after a pause: [50], bar 50000.
    - Old code: [110, 50].
  - +30 on a running rest: bar 89600.
    - Old code: 89992.
- **`src/features/timer/RestDock.test.tsx`** (2 tests):
  - A late finish shows "8:05" on its first frame (old code: "0:00").
  - A finish over 30 minutes old is never green (old code: green with "0:00" for a frame).

### Results, against my own vite preview on port 5381 with `E2E_BASE_URL` set
- `npx playwright test e2e/workout.spec.ts --project=phone-360 --repeat-each=30`: **60 passed, 0 failed**. That is the two @small tests × 30, including the "v3 classic" test 30 times.
- `workout.spec.ts` and `workout-flow.spec.ts` on phone-360 and phone-390 once: **12 passed**.
- I also ran `safety.spec.ts` and `focus.spec.ts` on both projects, because they use the rest dock: **36 passed**.
- `npx tsc -b`: clean.
- `CI=1 npx vitest run --maxWorkers=2`: **166 files, 2,459 tests, all passed**.

Before the fix, 20 repeats on the quiet machine all passed. The flake needs a read to land in the one-frame window, which load makes more likely. The probe, though, showed the wrong frame on every run.

### Housekeeping
- The temporary probe files are deleted and my preview server is stopped.
- The working tree is clean apart from the untracked `node_modules` symlink, which was already there.
- No docs were changed, because the task named no doc file.
