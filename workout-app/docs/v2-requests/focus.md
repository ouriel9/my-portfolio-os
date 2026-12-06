# FOCUS → requests to other roles

From the focus-mode work (`src/features/focus/**`, the v2 rows in `src/features/settings/**`).
Focus mode works without each item. Each one says what falls back.

## 1. INTEGRATOR: keep the native session in sync while the classic log is open (should do)

**What.** The native bridge calls (`start` / `update` / `stop` / `drain`) run inside
`useFocusController`, so only while `#/focus` or `#/focus/details` is mounted. If someone opens
the full log from the focus menu and logs or edits sets there, the ongoing notification and the
watch keep showing the old set until focus mode opens again. Commands sent from the notification
during that time wait in the native queue. Nothing is lost, but the notification is stale.

**Where.** `src/app/AppShell.tsx` (not a FOCUS path).

**Proposal.** FOCUS can add a headless `<FocusNativeSync />` in
`src/features/focus/FocusNativeSync.tsx`. It would run the same plan → restore → `toSessionPlan`
→ `update` path, with no UI and no timer alignment, whenever there is an active session and the
route is not `#/focus*`. AppShell then mounts it next to `ActiveWorkoutBar`:

```tsx
{native && <FocusNativeSync />}
```

Say if you want it and FOCUS will add the component with tests. Until then, the full log behaves
as it did in v1.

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
