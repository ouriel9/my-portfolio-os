# Spotter 3.1.0: handoff (state on 11 December 2026)

This file lets a new session continue the Spotter 3.1.0 work exactly where the previous one stopped. Read it fully before doing anything. Then read the documents it points to as each step needs them.

## 0. Who and how

- The owner speaks Hebrew. **Every chat message to the owner is in Hebrew**, short and plain. Code, commits and repo docs stay in English, except the Hebrew strings and the Hebrew sections that already exist in the docs.
- Stay silent on green CI. Speak up on a failure, a risk, or a decision the owner must make.
- The owner raised token cost. Ultracode is on, but keep orchestration in proportion:
  - one builder and one adversarial reviewer per lane, at most two agents at a time;
  - no repeated full-suite runs;
  - no extra design rounds once a design exists.
- Ship **one final APK** for 3.1.0, plus the watch `.prg`. Nothing goes to Telegram before that final release commit.
- The notification card must be big and beautiful, with big buttons.
- Every watch screen shows its menu and actions.

## 0.1 What matters, and your freedom of method

What the owner cares about, in order:
1. **The watch reacts at once and stays in sync with the phone.**
   - This is built and on the main branch.
   - It still needs to be proven on the real devices: the owner runs the checklist.
2. **Tennis scoring from the watch.**
   - The engine, the screens and the phone side are built.
   - Wiring it into the watch app (T-W2b) and the end-to-end check remain.
3. **Every watch screen looks beautiful, clear and professional.**
   - The redesign is half built.
4. **One clean 3.1.0 release** (APK and `.prg` to Telegram), with no regressions.

What is already done is listed in §1 and §3. What remains is §4.

**The method is yours to choose.** The previous session worked in a specific way:
- separate lanes, each with a builder and an adversarial reviewer;
- CI-only watch builds;
- long design documents.

You do not have to keep that method. If you see a faster, simpler or cheaper way to reach the same result with the same quality, use it, and say so to the owner in one line. For example:
- install the Connect IQ SDK and simulator locally instead of waiting for CI tries;
- merge and fix directly instead of opening another lane;
- review once at the end of a group of changes instead of after every step;
- drop a planned step that turns out to be unnecessary.

The order in §4 is a suggestion. The rules in §2 and the owner's requests in §3 are not optional.

## 0.2 Work locally, without depending on GitHub

The owner no longer wants to depend on GitHub. After the one-time clone, everything is done on this PC.
- **Branches.** All `claude/wip-*` branches were fetched as local branches at setup. Merge them locally. Pushing to GitHub is only an optional backup, and only when the owner asks.
- **Watch builds and screenshots.**
  - Install the Connect IQ SDK 9.2.0 with Garmin's SDK Manager: the owner logs in to their Garmin account once. Add the device files for epix2pro51mm, 47mm and 42mm.
  - Make a local developer key: `openssl genrsa` → `pkcs8 -outform DER`, the same commands as in `garmin-watch.yml`. Keep it outside the repo.
  - Build with `monkeyc` and photograph in the simulator. Gallery and jungle files: `shots.jungle`, `shots-he.jungle`, `tools/watch-shots.sh`, `tools/sim-hebrew-fonts.py`.
  - This replaces the CI try mechanism in §5.
- **APK.** Install Java 21 and the Android SDK, then run `./gradlew assembleRelease` (or the debug build). The release keystore is committed in the repo (D18), so a local build installs as an update over the owner's current app.
- **Delivery at release.** Ask the owner which they prefer, and do not start a GitHub workflow for it:
  - (a) install over USB: `adb install -r` for the APK, and copy the `.prg` into the watch's `GARMIN/APPS` folder;
  - (b) send both files to their Telegram from this PC with the Bot API. The owner sets `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` as their own environment variables. Never write the token into any file or the repo.
- The rules in §2 that mention CI tags apply only if GitHub CI is used again.

## 1. Repository and branches

- Repo: `ouriel9/my-portfolio-os`. It is public. The app lives in `workout-app/`. Draft PR #1. **Never merge PR #1.**
- Main working branch: `claude/workout-tracking-app-ls1czg`.
  - Head `0eac670`: sync v4 waves 1 and 2 and their final review fixes.
  - CI is green on it (Garmin watch app, Android APK).
- Work branches, pushed but not merged:

| Branch | Base | What it holds | Status |
|---|---|---|---|
| `claude/wip-tennis-watch` | 15ef699 | Tennis engine (`Tennis.mc`, `TennisMap.mc`, Node tests, golden fixture) and the tennis watch screens (`TennisRun/View/Delegate/Txt.mc`, `resources*/strings/tennis.xml`, gallery steps 42–66). The recording seam `TennisRec` is a no-op. | Built and adversarially reviewed. Not yet wired into the app (T-W2b). |
| `claude/wip-tennis-phone` | 0f66d07 | Merge of the phone JS lane (T-J, reviewed) plus the native Java lane (T-N: `TennisStore`, summary parse, `tk` to the watch, plugin methods, match HR). | T-N built. Its adversarial review was **stopped midway**, after two fix commits (`e792ef3`, `cc86230`). |
| `claude/wip-watch-redesign` | 4a90a21 | The redesign of every non-tennis watch screen (drawn menu, custom confirm, key map, new layouts, gallery steps). | Spec and spec review done. The build was **stopped midway** (8 commits, about 3 shot rounds). Review not done. |
| `claude/wip-rest-timer-fix` | 0f66d07 | Root-cause fix of the classic rest timer showing 31 after "+30 s" (stale `now` in `useRestClock`; DrainBar animation length wrong). | Done with unit tests. Evidence: repeat-each 30 gives 0 failures, full vitest passes. Needs a quick review, then merge. |
| `claude/wip-handoff` | 0eac670 | This folder: designs, notes, lane reports. | Reference only. Do not merge it into the release, or delete `docs/handoff` before the release. |

- Paths in the reports that start with `/tmp/claude-0/.../scratchpad/` refer to the old cloud machine:
  - Designs are in `docs/handoff/designs/`.
  - Notes and patches are in `docs/handoff/notes/`.
  - Shot PNGs are gone. Regenerate them with a watch try (§5).
- Old cloud worktree paths (`/home/user/wt-*`) are gone. The branches above replace them.

## 2. Rules that must hold (security and repo hygiene)

- The Telegram bot token is never written, committed or shared. Only the GitHub secrets `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` are used. The Garmin secrets `GARMIN_USERNAME` and `GARMIN_PASSWORD` exist only in CI.
- Never commit the owner's personal data (birth date, sex, email). The repo is public.
- Never name an AI model or assistant in code, docs, commit text or PR text.
- `[telegram]`, `[telegram-watch]`, `[notif-shots]` and `[watch-shots]` in a commit message trigger CI sends. Use them **only** on the final release commit (`[telegram][telegram-watch]`). Never dispatch the Garmin or Android workflows by hand; they send Telegram messages. Dispatching `watch-shots.yml` (the try mechanism) is fine.
- Push only to `claude/workout-tracking-app-ls1czg`. The `claude/wip-*` branches are read sources. Never force-push.

## 3. What 3.1.0 contains

**Done and on the main branch**
- Tennis effort from heart rate, from the Garmin import (D35).
- Weekly 40-minute whole-body stretch (D36).
- Phone exercise preview next to the exercise name and at transitions (D37).
- Watch reactivity and sync, D38 and sync v4:
  - START/LAP mean "start the set", then "done";
  - the one-press log is in the menu as "Set N already done", plus "Cancel set N";
  - local-first presses, same-frame redraw, haptics per action, guards;
  - the protocol v4 `cs` list with acks and back-dating, clock offset anchors, persistence;
  - the hollow "late" dot;
  - the radio simulation test.
  - See V3-CONTRACTS §15, V3-WORKOUT-UX §2.8 and GARMIN.md.

**To finish (owner's requests)**
1. **Tennis scoring from the watch.** The owner's words: "בטניס תעשה שמהשעון יהיה אפשר גם לקבוע ניקוד בנוסף". Design: `designs/tennis-watch-design.md`.
   - Owner defaults, not objected to:
     - D-T1: the Spotter watch app records the match itself.
     - D-T2: UP = my point, DOWN = opponent's point, BACK = undo, START held 0.6 s = menu, a short START shows the key map.
     - D-T4: best of 3, ad, tiebreak at 6–6, match tiebreak to 10.
     - D-T5: no live score on the phone.
     - Left wrist by default, with a right-wrist setting.
2. **Watch visuals.** The owner asked to look at the watch app personally, critique it, and make every screen beautiful, clear and professional.
   - Critique: `designs/watch-critique-round1.md`.
   - Spec: `designs/watch-redesign-spec.md`, including its "Review changes".
   - **The lead must personally look at the final shots** before merging.

## 4. Next steps, in order

1. **Rest timer fix.**
   - Review the diff of `claude/wip-rest-timer-fix` (report: `reports/rest-timer-31-fix.md`).
   - Merge it into the main branch.
   - Run `tsc`, vitest on `src/features/timer` and `src/features/workout`, and the `workout.spec.ts` e2e on phone-360 with `--repeat-each=10`.
2. **Tennis phone.**
   - Finish the T-N adversarial review on `claude/wip-tennis-phone`. Reuse the prompt idea in `reports/tennis-T-N-java-build.md`. Focus areas:
     - store-before-ack;
     - tombstones;
     - thread safety under LOCK;
     - malformed input;
     - tennis traffic must not touch `watchHeardAt` or `contentKey`;
     - HR files for `tw…` ids;
     - the T-J merge not dropping behaviour.
   - Then merge it into the main branch. The main branch is 4 commits ahead of its base: the final sync review touched `workoutSession.android.ts` `parseCommands`, so merge carefully.
   - Run gradle `testDebugUnitTest assembleDebug`, `tsc`, full vitest once, and the e2e `tennis-watch` and `garmin-live` specs.
3. **Watch redesign.**
   - Continue the build on `claude/wip-watch-redesign`: shot rounds until every spec acceptance item passes.
   - Bring it up to the main branch first: merge main into it. Expect conflicts:
     - `MainView.mc`: wave 2 added the hollow late dot. Wire `Session.syncLate(now)` at the redesign's line marked `W2b: syncLate`.
     - `Gallery.mc` steps: wave 2 added v4 steps 42–48. Renumber the steps.
     - Strings.
     - `Txt.mc`.
     - `check-mutations.mjs`.
   - Then run one adversarial review: visual and code, with no behaviour change.
   - Then **the lead looks at every final PNG in he and en** against the critique's P0/P1 list.
   - Then merge into the main branch.
4. **Tennis watch.**
   - Merge `claude/wip-tennis-watch` into the main branch, after the redesign:
     - renumber its gallery steps (they collide with the v4 and redesign steps);
     - apply `notes/tw1-check-lists.patch` (check.mjs test list plus 16 tennis mutations);
     - keep `WatchUi.KEY_ENTER` in the check.mjs allowlist.
   - Then build **T-W2b** per `tennis-watch-design.md` §7.1 and §7.4:
     - the Recorder tennis region and FIT fields, named `F_TN_*`, with `FROZEN_FIT_FIELDS`;
     - the Session, MenuModel/Menus and MainView hooks, including the idle START "▶ טניס";
     - `TennisRec` wired to Recorder;
     - check.mjs rules (the TennisDelegate rule);
     - the summary message `t:"tennis"` and the `tk` ack, matching T-N.
   - Acceptance is in design §7.4: simulator golden run, timing, restart, phone-absent, touch, exit leak, corrupt restore.
   - Then **T-INT**:
     - unify the golden fixture: `garmin/tools/fixtures/tennis-golden.json` vs `src/core/__fixtures__/tennis-golden.json`;
     - run end to end (watch summary → native → JS row; no duplicate with the Health Connect import);
     - do one adversarial review of the whole tennis path.
5. **Docs.**
   - DECISIONS rows: D-T1…D-T5 become D39…D43, then a row for the watch redesign.
   - V3-SPEC: §7.1 wording, a new §7.x "Tennis on the watch", §18.5.
   - GARMIN.md: the tennis key map, plus the owner device checks. Sync C1–C12 are already in GARMIN.md; add tennis C1–C15 from design §7.7.
   - Take the content from `notes/*-docs-to-add.md`.
6. **Small open items.**
   - Root-cause the vitest flake `src/demo3d/still/ExerciseLoop.test.tsx` "fetches only the strip of the clip it shows". It fails only under load.
   - Stretch focus at 360×640: the cue line is cut in the "again" countdown.
   - The PNF hamstring stretch reads "סט 1 מתוך 6".
   - Tennis import: Health Connect resting HR is not read; the HC sample spacing is unknown (the HR chart and zones use a 10 s fill).
7. **Release 3.1.0.**
   - Version: 3.1.0, versionCode 5. Find every place 3.0.1 / versionCode 4 appears: package.json, android build.gradle, any app constant, the watch manifest or version string.
   - Hebrew release notes. Cover:
     - the tennis HR effort;
     - the 40-minute stretch;
     - the exercise preview;
     - the watch start/done and sync;
     - the watch redesign;
     - tennis scoring on the watch;
     - the rest timer fix.
   - Run all checks (§6).
   - Push one final commit whose message contains `[telegram][telegram-watch]`.
   - Confirm the APK and the `.prg` arrive on Telegram (check the CI run logs).
   - Then send the owner, in Hebrew: what is new, how to install the watch app, and the device checklist (sync C1–C12, tennis C1–C15).

## 5. Watch builds: the CI try mechanism

- The Monkey C app compiles in CI (`garmin-watch.yml`, SDK 9.2.0, devices epix2pro51mm, 47mm, 42mm). On a PC with the Connect IQ SDK and simulator installed, you can compile and run it locally instead, which is much faster. It is optional, and the SDK needs a Garmin login.
- **Try without pushing:**
  - Dispatch `watch-shots.yml` with these inputs:
    - `base`: a sha that is on the remote;
    - `patch`: `git diff <base> -- workout-app/garmin ':!workout-app/garmin/tools/*.test.mjs' | gzip -9 | base64 -w0`, under 60000 chars;
    - `tag`: unique;
    - `shots`: true or false.
  - Dispatch command:
    ```
    gh api -X POST repos/ouriel9/my-portfolio-os/actions/workflows/watch-shots.yml/dispatches -f ref=claude/workout-tracking-app-ls1czg -f "inputs[base]=$B" -f "inputs[patch]=$P" -f "inputs[tag]=$TAG" -f "inputs[shots]=true"
    ```
  - An empty patch must be an empty string, not a gzip of nothing.
  - Find the run with `.../workflows/watch-shots.yml/runs?event=workflow_dispatch&per_page=20`, matching display_title "Watch try <tag>".
  - Get the job log and decode the PNGs with `node workout-app/scripts/notif-shots-decode.mjs <log> <dir>`.
  - Timing: compile only takes about 2 min, shots about 10–12 min.
- If the patch is too big: push first, then dispatch with base = the pushed sha and an empty patch. GARMIN.md documents the same.
- Local watch checks (Node), all of which must pass:
  - `node workout-app/garmin/tools/check.mjs`
  - `node workout-app/garmin/tools/check-mutations.mjs`
  - `node --test workout-app/garmin/tools/*.test.mjs`
- Hebrew on the watch: the simulator lays out each drawText line left to right. Draw multi-number values as separate tokens. No Hebrew string starts with a digit, ends with "?" or "…", or uses a maqaf.

## 6. Checks before any merge to the main branch

Run in `workout-app/`:
- `npx tsc -b`
- `CI=1 npx vitest run --maxWorkers=2`
- the Garmin Node checks above
- `cd android && ./gradlew --no-daemon testDebugUnitTest assembleDebug` (needs Java 21 and the Android SDK; CI also runs it)
- Playwright (projects phone-390 and phone-360). The default config builds the app and serves `vite preview` on port 4318. To use another server, set `E2E_BASE_URL`. `focus-preview.spec` needs the built app.

## 7. Lane reports

`reports/` holds every lane's final report, including the sync wave 2 lanes, the integrator and the final review: what was built, the decisions taken where a design left a choice, and the known gaps. Read the report of a lane before touching its code.
