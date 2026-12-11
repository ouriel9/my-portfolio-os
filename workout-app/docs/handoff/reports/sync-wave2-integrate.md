# Report: sync-wave2-integrate

Sync v4 wave 2 is merged and pushed. The pushed sha is 0f66d071e747a5174537fbb5befa556b6da6cb5a on claude/workout-tracking-app-ls1czg, a fast-forward from 4a90a21. The push CI (Spotter Garmin watch app, Spotter Android APK) and the watch try with shots both finished green. All checks pass except one e2e test, which also flakes at base 4a90a21. One mutation that lane S reported as caught was actually missed; I added a test so it is caught now.

## Commits (all signed, each ending with the two trailer lines, none with a forbidden tag)
- **fe1c0e1** Merge sync v4 wave 2: watch (W2b), phone (N2) and the radio sim (S).
  - `git merge --no-ff sync-s`, parents 4a90a21 and ba0410c. It merged cleanly; sync-s already holds the w2b+n2 merge (7f5584c) and bbda3f6, 97e6187, ae942bc, ba0410c in order.
  - The merged tree is identical to sync-s.
- **3dcfb42** Watch sync test: a loose clock that moves dates this run's presses again.
  - The first run of `check-mutations.mjs` on the merge missed one of S's mutations: `Sync.mc` "`if (all || e[E_PT] == -1 || e[E_Q] >= fromQ) {`" → "`if (all || e[E_PT] == -1) {`".
  - It is also missed in /home/user/wt-s, so S's "all caught" was wrong. No test dated a press that already had a time from a loose clock.
  - Added that case to `garmin/tools/sync.test.mjs` (sync now 124 checks). The mutation is caught now; the unmutated code passes.
- **0f66d07** Docs: sync v4 wave 2 is built.
  - **V3-CONTRACTS §15.0:** both waves built, with what wave 2 added per side.
  - **§15.1:** the watch's mode as built. It waits 10 s of states without `cy` while presses are pending, then goes legacy. Restored presses are dropped, not turned into legacy cmds; the doc now says so, as the W2b review recommended.
  - **§15.2:** End workout stays the legacy `end` and waits for the acks; a legacy start's sk is −1 when unknown.
  - **§15.9:** `CYCLE_MAX_MS` applies to legacy only; Cancel set stays a plain undo on 3.0.x phones.
  - **§15.10:** pressTime is not clamped; `Clock.tight`; `Protocol.cmdV4` maps the codes.
  - **New §15.12, the watch on v4:** press path, sk −1 refusals, applyV4, undo, End workout, Link, persistence, Recorder gate, late dot, and the size and memory figures.
  - **New §15.13:** the radio sim, its invariants and its SIM_* switches.
  - **DECISIONS D38:** a short note on what wave 2 wired.
  - **V3-WORKOUT-UX §2.8:** every "(v4)" marker removed. The tables now describe a v4 phone, with 3.0.x differences in §2.8.5. Added the 16-press limit, the resend schedule, the hollow dot, "Undo waits for phone", the undo entries, the auto-pace `cs` path, and a "Sync with the phone" row in §2.8.7.
  - **GARMIN.md:**
    - a new Hebrew section, "סנכרון עם הטלפון (sync v4)", with the legacy behaviour kept;
    - a troubleshooting row for the hollow dot;
    - a Hebrew-first device checklist, C1–C11 adjusted to what was built plus C12 (watch app exit and phone app restart);
    - the English summary rewritten to match, with the checklist.

## Check results (on the merged tree)
| Check | Result |
|---|---|
| `npx tsc -b` | exit 0 |
| `CI=1 npx vitest run --maxWorkers=2` (once, at 0f66d07) | 164 files, 2450 tests passed |
| `./gradlew --no-daemon --max-workers=2 testDebugUnitTest assembleDebug` (ANDROID_HOME=/opt/android-sdk) | BUILD SUCCESSFUL; 260 tests in 21 classes, 0 failures or errors; app-debug.apk built |
| `node garmin/tools/check.mjs` | all passed (clock 176, sync 124, cycle 237, link 41, session 137, watch cases 361, button map 296, menu 776, auto edge 18) |
| `node --test garmin/tools/*.test.mjs` | 9/9 pass |
| `node garmin/tools/check-mutations.mjs` | 129/130 on the merge (one missed); all 130 caught after 3dcfb42 |
| e2e (`vite preview` on port 5361 with `E2E_BASE_URL`): focus, focus-demo, focus-preview, workout, workout-flow, garmin-live on phone-390 and phone-360 | 55 passed, 4 skipped (opt-in screenshot tests), 1 failed |

- **The e2e failure** is `[phone-360] e2e/workout.spec.ts:109` "v3 classic: the sticky bar…". After "עוד 30 שנ׳" from overtime, the rest timer read 31 where at most 30 is expected.
  - At HEAD it failed 2 of 20 runs (`--repeat-each=10`, both projects).
  - On a build of base 4a90a21 it failed 4 of 15 runs (phone-360) with the same "Received: 31".
  - So it was already there before the merge, in classic-mode code that wave 2 does not touch. I did not fix it.

## CI
- **Push runs on 0f66d07:**
  - Spotter Garmin watch app: run 48708694279, success.
  - Spotter Android APK: run 48708694266, success.
  - Notification and watch screenshot runs on push: skipped, as expected.
- **Watch try with shots:** tag sync2-final-b-1796961011, run 48708745956 (job 149726443100), success. Base is the pushed sha with an empty patch.
  - My first dispatch, run 48708696490, failed at once: I passed a gzip of the empty diff, and `git apply` rejects an empty patch. I re-dispatched with `inputs[patch]=` empty.
- **.prg size:** 237116 bytes on each of epix2pro51mm, 47mm and 42mm.
  - That is +15648 over 221468, and 30.2% of the 786432-byte limit.
  - The app built with no warnings. The gallery builds are 258508 (en) and 260588 (he) bytes, with only the two Gallery warnings that were already there.
- **Peak memory** in the simulator: 102768 (en) and 103280 (he) of 781888 bytes, at most 13.2%, at 47-v4-menu-working.
- **Shots:** 50 per language. The folder is /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/watch-shots/round-sync2/, with contact-he.png and contact-en.png made by the decoder. The log is /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/int2-sync2-final.log.
  - I looked at both sheets. The v4 steps 42–48 match W2b's round: GO / NOW, predicted WORKING 0:01, predicted REST 1:30 "Set 1 done", phone REST 1:08 with heart rate 126, the hollow dot next to the red dot, the menu with Cancel set 2, and the degraded REST "--" / "Next set".

## Left open
- The e2e flake above.
- The device checks C1–C12 in GARMIN.md need the owner's watch and phone.
- **Minor items from the W2b review, not changed:**
  - MainView leaves pen width 2 after the dot.
  - A resend can be duplicated while a list is in flight.
  - A state queued at app start can briefly mis-set the clock or give a stray rest-end buzz.
  - `TP_WINDOW_MS` of 30 s accepts a very late state.
  - The 10 s keep's worst case on a downgraded 3.0.x phone.
  - Auto pace: LAP in a hold sends x 's'. In a countdown, Undo sends x 'l' and needs a logged set, otherwise "Not now". The N2 review notes the phone rejects 'l' in WORKING.
- **Not built:** PARALLEL_CMD (optional in the design).
- **Pre-existing:** Java `saveQueue` rewrites the whole command log on every save.
- **The sim's limits:** it does not model card presses or presses made before the first v4 state. Its Lane is a port of `GarminLink.Lane`, so any change to the Java Lane must be copied into it.
- Nothing was committed from `local.properties` or node_modules, and no other lane's worktree was touched. The scratch base worktree I made for the flake comparison is removed, and both preview servers I started are stopped.
