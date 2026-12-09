# Integration ledger: VERIFY

The last step of the v2 integration: apply the HANDOFFs the integration lanes and the rename left
open, make the whole repo green (types, unit tests, build, the whole e2e suite on both projects),
and look at every main screen in he / en × dark / light at 360 / 412 px.

Every item has one of four outcomes: **done** (commit, how), **already done before** (evidence),
**declined** (why), **HANDOFF** (to whom, what).

## Commits

| commit | what |
|---|---|
| `02ec1e6` | V2-CONTRACTS: INT-APP's three HANDOFFs (§1, §4, §8) |
| `b2c73d6` | The unused `copyPlanHistory` (INT-APP known gap) is gone |
| `f9b874c` | Hebrew welcome-back card title without the second person (D14) |
| `8b241f3` | The 3D viewer's drag hint sits on a pill (unreadable over the machine in light theme) |

## HANDOFFs from the integration ledgers

| From | Item | Outcome |
|---|---|---|
| `_integration-app.md`, schedule.md §4 | V2-CONTRACTS §8: what "trained on a day" means; `missedWorkout`'s 5th parameter; `weekProgress` | **Done** in `02ec1e6`. §8 now says a day counts as trained when a finished session of **any** program started on it (`trainedOn`), one rule for the week strip, the Train hero and `missedWorkout`; the signature is `missedWorkout(program, sessions, now?, lookbackDays = 1, history?: PlanHistory)`, with `PlanHistory = { since?, changed? }` additive; `weekProgress` counts days trained, one per day, capped at the planned days. Checked against `src/features/schedule/schedule.ts` (`trainedOn`, `missedWorkout`, `weekProgress`). |
| `_integration-app.md`, schedule.md §7 | V2-CONTRACTS §1 "Repo helpers": `activateProgram`, `duplicateProgram` | **Done** in `02ec1e6`. Both helpers are listed with what they do. The proposed sentence "every path that changes the active program goes through it" was not quite true: `src/features/programs/data.ts` (`setActiveProgram`, `archiveProgram`, `restoreProgram`) writes the same record in its own transactions. The contract names both routes instead. |
| `_integration-app.md`, cue-ui.md §5 / §7 | V2-CONTRACTS §4: `SetupCardView heading?`, `hasCues(exerciseId)` | **Done** in `02ec1e6`, in the component table, matching `SetupCardView.tsx` and `RichCues.tsx`. |
| `_integration-app.md`, schedule.md §5 | Optional: `reminders.ts` on the reserved id block | **Already done before** by INT-NATIVE in `fea1d4a`. |
| `_integration-native.md` | To INT-APP: push `update` when the snapshot changes | **Already done before** by INT-APP in `d1e923e`. |
| `_integration-content.md` | (no HANDOFF) | Nothing to apply. |
| `_integration-rename.md` | (no HANDOFF of its own; it passed INT-APP's three on) | See the first three rows. |

## Known gaps named in the ledgers

| From | Gap | Outcome |
|---|---|---|
| `_integration-app.md` | `copyPlanHistory` in `src/features/schedule/history.ts` is exported but unused | **Done** in `b2c73d6`: removed with its re-export in `schedule/data.ts`; `duplicateProgram` copies the rows itself. |

## Green

Run from `workout-app/`, on the tip of this step.

| Check | Result |
|---|---|
| `npx tsc -b` | clean |
| `npx vitest run` | 81 files, 1022 tests passed |
| `npx tsc -b && npx vite build --outDir <scratch>/v2-verify-dist --emptyOutDir` | built; `dist/` untouched. Main chunk `index` 555.98 kB (178.70 kB gzip), the only startup script; the largest lazy chunks are `fit` 945.17 kB, `library` 858.14 kB, `DemoCanvas` 262.83 kB. The one budget in the repo, `chunkSizeWarningLimit: 1500` (vite.config.ts), is not reached by any chunk. Three `INEFFECTIVE_DYNAMIC_IMPORT` notices: `src/native/reminders.ts` imports `wouter/use-hash-location`, `@capacitor/app` and `native/restTimer` dynamically while the main chunk already has them statically, so nothing is lost; left as is. |
| `E2E_BASE_URL=http://localhost:5197/ npx playwright test --trace off` (preview of that build, both projects) | 45 passed (phone-390 and phone-360 @small), twice in a row on `02ec1e6`, then twice in a row again on the final build (`8b241f3`). No retries, no flaky test, nothing skipped. |

## Screenshot review

184 screenshots: 23 screens × he / en × dark / light × 360 / 412 px, deviceScaleFactor 1, from the
production build (list and notes in the scratch `SHOTS.md`, not in the repo). Every one was looked
at; the matrix was shot again, whole, after the fixes.

| Seen | Outcome |
|---|---|
| Light theme: the 3D viewer's "Drag to rotate" ran over the dark machine tower, last word unreadable | **Done** in `8b241f3` |
| Hebrew welcome-back title "טוב לראות אותך שוב" (second person; found reading the Train strings) | **Done** in `f9b874c` ("חזרה לאימונים") |
| Hebrew Settings offers "השבוע מתחיל ביום: שני", but `weekStartFor` (progress/lib/weeks.ts) uses Sunday for Hebrew whatever the setting, since v1, so the choice does nothing | **Done** in `1810421`: `weekStartFor` follows the setting in every language (default Sunday at the time; since `2c12fc6` the default is "by language": Sunday in Hebrew, Monday in English, and an explicit choice wins everywhere); Train strip and counters, the editor's day chips, History and Progress all use it. |
| English: Train week strip starts on Sunday (the setting), the program editor's day chips on Monday | **Done** in `1810421`: the chips follow the same week-start setting as the strip. |
| Focus overtime in light theme: dark digits on a yellow marker instead of yellow digits | **Declined**: deliberate (`REACHED` in FocusMain.tsx), yellow text on white fails contrast. |
| Program editor: the reminder switch is live on the web while the watch rows are disabled | **Declined**: the reminder is stored with the program and works once the Android app has it; the footer says so. |
| Smaller things (tagline wrap at 360 in English, rest-day spacing, the stylised pulley line at chin level, seeded 140-minute sessions, full-page capture artefacts) | **Declined**: not defects; listed in `SHOTS.md`. |

No leftover "Forma" in the UI or the built bundle (`src/dev/UiGallery.tsx` has "פלטפורמה", a Hebrew
word, in a dev-only gallery), no emoji, no horizontal overflow at 360, targets 44 px or more,
number runs isolated LTR in Hebrew.
