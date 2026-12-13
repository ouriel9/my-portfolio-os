# Requests to FOCUS-NATIVE

## LOG row 3b: no LOG ends a set within 2 s of its start
- What: in `working`, a LOG with `at − phaseStartedAt < LOG_GUARD_MS` does nothing.
- Where: `WorkoutMirror.logSet` (before `pushUndo` in the WORKING branch).
- Why: V3-CONTRACTS §11.1. A bouncy double tap on "▶ התחלת החזקה" lands on "■ סיום החזקה" (same
  place, same set id): the first LOG starts the hold, and without this row the second ends it at
  0 s. JS (`machine.ts` `log()`) already has the row; without it in the mirror the card shows a
  rest that JS then drops.
- Proposal: `if (WORKING.equals(cur.phase) && cmd.at - cur.phaseStartedAt < LOG_GUARD_MS) return false;`
- Status: applied in 71bf47b (`WorkoutMirror.logSet`, tested in `WorkoutMirrorTest`)

## SET_NEXT keeps a negative load
- What: `next {w}` with `w < 0` keeps the value.
- Where: `WorkoutMirror.setNext` (`Math.max(0.0, cmd.w)`).
- Why: for a bodyweight exercise the load is the ADDED load and negative means assistance
  (`FocusValues.weightKg`); JS `SET_NEXT` does not clamp it, so the mirror would show another GO load.
- Proposal: `Double w = cmd.hasW ? cmd.w : null;`
- Status: applied in 71bf47b (`WorkoutMirror.setNext`; the card writes such a load in words in Hebrew, rule B3)

## The watch keys of §2.8 and the idle keys of §10.6
- What: `WorkoutWatch` sends `ot`, `mm`, `pr`, `nr`, `gn`, `sk` as `toWatchState()` does
  (`src/features/focus/sessionPlan.ts`, tested in `sessionPlan.test.ts`), and `ls` / `le`.
- Where: `WorkoutWatch.java`, `garmin/source/Session.mc`.
- Why: V3-WORKOUT-UX §2.8, V3-CONTRACTS §11.4. `workoutSession.android.test.ts` checks each group
  ("oneTap", "idleAfterSave") all or none per side; once both sides have them, please make the check
  unconditional (move the keys into `STATE_KEYS`).
- Status: applied: `ls` / `le` sent in 426ddcb; `ot`, `mm`, `pr`, `nr`, `gn`, `sk` sent in a763317; `Session.mc`
  reads both groups (and the 2b keys) in dcbaa8b. Request to make the check unconditional filed in `focus-app.md`

## The v3 plugin methods
- What: `refreshCard`, `openPromotionSettings`, `openSettings`, `restore`, the `'card'` event.
- Where: `WorkoutSessionPlugin.java`.
- Why: V3-CONTRACTS §10.3. `workoutSession.android.test.ts` checks them all or none; once they are
  in, please add them to the unconditional `methods` list of that test.
- Status: applied in 426ddcb (request filed in `focus-app.md` to make the check unconditional)

## WorkoutLiveView reads the shared fixture
- What: `WorkoutLiveViewTest` runs every case of `src/features/focus/__fixtures__/liveView.json`.
- Where: `android/app/src/test/.../WorkoutLiveViewTest.java`.
- Why: V3-WORKOUT-UX §2.1, format in V3-CONTRACTS §11.3 (every output key is present in `expect`).
- Status: applied in 71bf47b

## The watch shows its menu and its START action (Owner directive 2)
- What: every watch screen shows what can be done from it: a menu sign beside UP, a START hint with the
  current action, and a complete workout menu (Undo last set, End rest, Pause / Resume in auto pace, End
  workout, Exit with "the workout goes on on the phone"). A hold of UP never also changes reps.
- Where: `garmin/source/MainView.mc`, `Session.mc` (`openMenu`), `Menus.mc`, a new pure menu model next to
  `ButtonMap.mc` with a Node test in `garmin/tools/`, `resources*/strings`.
- Why: V3-WORKOUT-UX "Owner directive 2" (top of the document). After installing the v2 build on the Epix
  Pro the owner found no way to end the workout from the watch: the menu exists but nothing shows it.
- Proposal: as the directive lists it, built into FOCUS-NATIVE part 2's new watch map (§2.8), not on top of
  the v2 one.
- Status: applied in dcbaa8b (`MenuModel.mc` with `tools/menu-model.test.mjs`, every menu row and START label;
  the menu sign and the START hint as keep-out boxes in `MainView` / `Ui`; UP by press and release;
  V3-CONTRACTS §13.4). [device] on the Epix Pro: both signs in every state, hold UP without a reps change

