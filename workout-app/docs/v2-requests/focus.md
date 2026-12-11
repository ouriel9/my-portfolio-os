# FOCUS → requests to other roles

From the focus-mode work (`src/features/focus/**`, the v2 rows in `src/features/settings/**`).
Focus mode works without each item. Each one says what falls back.

## 1. INTEGRATOR: mount `<FocusNativeSync />` outside focus mode (should do)

**What.** The native bridge calls (`start` / `update` / `stop` / `drain`) run inside
`useFocusController`, so only while `#/focus` or `#/focus/details` is mounted. Without help, a
workout that never opens focus mode (`defaultStartMode = 'classic'`, or a resume straight into the
full log) never gets the ongoing notification or the watch session, and while the full log is
open the notification shows a stale set and presses on it wait in the native queue (NATIVE
request §5 asks for the same).

**Ready.** `src/features/focus/FocusNativeSync.tsx` runs the same controller headless. It does
NOT only call `update()` (`WorkoutMirror.update` is a no-op until a plan is held):
- on mount it restores the focus state and calls `start(toSessionPlan(…), toSnapshot(…))`, and
  `start` again whenever the plan changes; `update` after every other change;
- sets ticked in the full log become the rest the notification shows (`followOutsideLogs`), and the
  classic view's own rest timer is left alone (`timerDrift` only follows the same rest);
- it drains commands (on mount, on `'event'`, on resume) and applies them with their DB writes and
  rest-timer effects;
- when the active workout ends while it is mounted (finish / discard anywhere) it calls `stop()`.
It renders nothing and returns early on web.

**Where.** `src/app/AppShell.tsx` (not a FOCUS path).

**Proposal.** Mount it next to `ActiveWorkoutBar`, only on Android and only while the route is not
`#/focus*` (focus mode runs its own controller; two controllers would fight over one state):

```tsx
import { FocusNativeSync } from '@/features/focus/FocusNativeSync'
// …
const onFocusRoute = location === routes.focus || location.startsWith(`${routes.focus}/`)
{native && !onFocusRoute && <FocusNativeSync />}
```

(It may be lazy-loaded like FocusPage; it pulls in the controller, not the 3D code.)

## 2. INTEGRATOR: stop the native session at app start when no workout is active (should do)

**What.** NATIVE request §2. `getWorkoutSession().stop()` now runs on focus finish / discard,
classic finish / discard (`WorkoutPage.tsx`), backup import and delete-all (`DataSection.tsx`).
The Train page has no discard of its own, so the remaining hole is a workout that ended while the
app was not running the JS (for example, data restored by Android backup).

**Where.** App start: a one-off effect in `src/app/AppShell.tsx` or `src/app/App.tsx`.

**Proposal.**

```ts
import { getActiveSession } from '@/core/repo'
import { getWorkoutSession } from '@/native/workoutSession'

useEffect(() => {
  const bridge = getWorkoutSession()
  if (!bridge.available) return
  void getActiveSession().then((s) => {
    if (!s) void bridge.stop().catch(() => undefined)
  })
}, [])
```

It does nothing when no session is running natively. Native also drops a session after 12 h on
its own.

## 3. NATIVE: declare `exerciseSets` on `SessionPlan` (nice to have)

**What.** NATIVE request §1 is done. `toSessionPlan()` (`src/features/focus/sessionPlan.ts`)
returns `SessionPlan & { exerciseSets: Array<{ total; done }> }`: per exercise in plan order, the
sets not skipped and the sets logged. It is covered by `sessionPlan.test.ts`.

**Where.** `src/native/workoutSession.ts`, `interface SessionPlan`.

**Proposal.** Add the optional field so the type says what the JSON carries:

```ts
/** Per exercise in plan order: sets not skipped, and sets logged (progress segments). */
exerciseSets?: Array<{ total: number; done: number }>
```

Once it is there, FOCUS will drop the intersection type in `sessionPlan.ts`.

## 4. UI: a watch icon (nice to have)

**What.** The Garmin row in Settings (`WatchSection.tsx`) uses `ClockIcon` because
`src/ui/icons.ts` has no watch glyph.

**Where.** `src/ui/icons.ts`.

**Proposal.** Export `WatchIcon` from the same Phosphor set the file already uses (`Watch`, the
regular weight), the same way as the other icons. FOCUS will then switch the row to it.

## 5. INTEGRATOR (timer strings): say that focus mode always times its rests (nice to have)

**What.** Focus mode now starts the rest timer for every rest it shows, whatever "start rest after
each set" (`settings.autoStartRest`) says: its screen counts the rest down and turns to "ready",
so the sound, vibration and native rest alarm must follow (spec §5, review round 1). The setting
still governs ticks in the full log. The Settings → workout screen choice already says it
("…and a rest timer after every set").

**Where.** `src/features/timer/strings.ts`, `autoStartHint` (en + he).

**Proposal.**
- en: `autoStartHint: 'Starts when you tick a set in the full log. Never after a drop set. Focus mode always times its rests.'`
- he: `autoStartHint: 'מתחילה כשמסמנים סט ביומן המלא. לא אחרי דרופ סט. במצב מיקוד יש תמיד טיימר מנוחה.'`

## Status of requests to FOCUS from other roles

- NATIVE §1 / §2 / §3: done earlier (`exerciseSets`, `stop()` on every end, bridge status in Settings).
- NATIVE §5: `FocusNativeSync` is ready (request 1 above); it needs the AppShell mount.
- NATIVE §6: done. A `'commands'` event during a drain now drains again right after it.
- NATIVE §7: done. The Settings row reads "Open Garmin Connect" and points to the USB install guide.
