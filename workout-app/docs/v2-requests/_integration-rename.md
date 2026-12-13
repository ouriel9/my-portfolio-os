# Integration ledger: RENAME (Forma → Spotter)

The owner renamed the app **Spotter**: the same Latin name in the Hebrew and the English UI, never
transliterated. This step changed every user-visible "Forma" and the docs, and kept every id an
installed app, its data, its notification settings or an old backup depends on.

## Commits

| commit | what |
|---|---|
| `29ec2c2` | App, Android, watch app: user-visible strings in he + en, launcher label, notification channel names, web title / meta / manifest, onboarding wordmark, About version, backup file names, the dev pages, product-name comments. The backup format id stays `forma-backup`, with a test. Version 2.0.0 (package.json) / versionName 2.0, versionCode 2. |
| `84f9db7` | CI and docs: Android workflow display name, artifacts, the APK file name sent and the Telegram caption. Watch workflow outputs `spotter.prg`. README, GARMIN.md, NATIVE-V2.md, the doc headers, V2-CONTRACTS §1 (backup id) and DECISIONS D17. |
| `fac8d5f` | e2e: the first-run test checks the title, the manifest name, the wordmark and that no "Forma" text is on screen. The rejected-file test checks the error names `spotter-backup-…`. |
| (this commit) | This ledger. |

## What changed (user-visible)

- **Android**: `strings.xml` `app_name` and `title_activity_main` are "Spotter". `values-iw` needs no
  `strings.xml`: the Hebrew label is the same Latin name, so the default applies. The quiet rest
  channel's English name and description say Spotter; the Hebrew ones already said "האפליקציה".
  Channel ids are unchanged, so the owner's channel settings stay. `capacitor.config.ts`
  `appName` is "Spotter".
- **Web**: `<title>`, `apple-mobile-web-app-title`, a new `application-name` meta and the
  description in `index.html`. `manifest.webmanifest` `name` / `short_name` are "Spotter"; its
  Hebrew description has no brand and was kept. The manifest `id` (`./`) is unchanged, so an
  installed PWA stays the same app.
- **In-app**, he + en:
  - `src/app/strings.ts`: update prompt, offline toast, reload, save failure, the storage screens.
  - `features/settings/strings.ts`: home-screen install hint, import errors, licences, demo credit.
  - `features/timer/strings.ts`: notification and battery help.
  - `features/schedule/strings.ts`: reminders denied.
  - `features/settings/watchStrings.ts`: watch app missing.
  - Also the onboarding wordmark, the About row ("Spotter 2.0.0") and the import error's file name.
- **Hebrew grammar**: "Forma" took feminine agreement. A Latin brand has no agreed gender in
  Hebrew, so the name never carries agreement now. Where a verb or adjective agreed with it, the
  subject is "האפליקציה" or the sentence is impersonal:
  - "האפליקציה עודכנה בחלון אחר"
  - "האפליקציה עובדת עכשיו גם בלי רשת"
  - "האפליקציה לא יכולה לשמור במכשיר הזה"
  - "שום דבר לא נמחק"
  - "לסגור את Spotter לגמרי ולפתוח מחדש"
  - "רק כשהאפליקציה פתוחה"
  - "האפליקציה בנויה בעזרת…"

  Possessives and objects keep the name: "של Spotter", "את Spotter", "ל-Spotter". No second person
  (D14).
- **File names offered to the user**:
  - backup `spotter-backup-<day>.json`, CSV `spotter-sets-<day>.csv`. The share title is the file name.
  - CI artifacts `spotter-debug-<run>` / `spotter-release-<run>`; Telegram sends `Spotter.apk` with
    the caption "Spotter 2.0 · build …".
  - watch artifact `spotter-watch-<run>` with `spotter.prg` and `spotter-epix2pro47mm.prg` /
    `spotter-epix2pro42mm.prg`.
- **Watch app**: `AppName` "Spotter" in `resources/` and `resources-heb/`. The manifest UUID
  `d486cfd7-…` is unchanged, so the phone still finds the app. GARMIN.md (he + en) and the
  workflow summary say: delete an older `forma.prg` from `GARMIN/APPS` before copying `spotter.prg`,
  so there is one copy of the app (same id).
- **Version**: About showed "1.0.0" while the Telegram caption said "2.0". It is now `2.0.0`
  (package.json + lockfile root), and Android `versionName "2.0"` / `versionCode 2` (a higher code
  updates in place).

## Decisions

- **Backup format id: kept `forma-backup`, in new exports too.** Every backup made before the
  rename carries it. Keeping it in new exports also lets an older build (an APK still installed
  somewhere) restore a new backup. Only the offered file NAME changed; import reads the file's
  `format` field and never its name. Documented in `src/core/repo.ts` (`BACKUP_FORMAT`),
  `settings/backup.ts`, V2-CONTRACTS §1 and DECISIONS D17. Tests in `src/features/settings/backup.test.ts`
  ("backups made before the rename to Spotter"):
  - an old v1 file named `forma-backup-2026-11-30.json` (`"format": "forma-backup"`, no
    `exerciseMemos`) imports, and its memos are rebuilt;
  - new exports still write `forma-backup`, under the file name `spotter-backup-…`.
- **The import error names only `spotter-backup-….json`**, not the old name. Old `forma-backup-…`
  files still import. The rule is no "Forma" in UI text; the README says the old name in one line.
- **Icon: kept.** The launcher icon is a loaded bar end: a light bar with green / yellow / blue
  plates on the dark `#100e0d` tile. It has no letterform and nothing specific to Forma, and it
  fits Spotter. Checked at 48 px (mdpi square and round), 96 px (round), 192 px, 512 px, the
  maskable 512, the splash and the 60 px watch icon, on dark and light wallpaper:
  `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/v2-rename/shots/icons-sheet.png`.
  The notification icon `ic_stat_forma` is the same mark in white. Its resource name is kept
  (Java and `capacitor.config.ts` reference it); only its comment changed.
- **Workflow file name, triggers and concurrency group are unchanged** (`forma-android.yml`, its own
  path in `on.push.paths`, `forma-android-<ref>`). A comment at the top says why. Both workflows
  were parsed with `yaml.safe_load`; the `on:` blocks are identical to before.
- **The npm package name** is now `spotter` (private, not used at runtime).
- **Comments**: about 35 comment lines that only named the product now say Spotter (TS, Java,
  Monkey C, XML). Class and file names stay (`FormaDB`, `FormaApp.mc`).

## Remaining "forma" hits: all intentional

Searched with `grep -rniP "forma(?!t|n|l|ble)"` over `workout-app` (without node_modules, dist,
test-results, build, the generated `android/app/src/main/assets`) and `.github/workflows`.

| category | examples | why kept |
|---|---|---|
| Android ids | `applicationId` / `namespace` `app.forma.training`; the Java package and folders `app/forma/training`; `package_name` / `custom_url_scheme`; intent actions `app.forma.training.resttimer.*`, `app.forma.training.workout.*`, `app.forma.training.ROUTE` | Changing them makes a different app (no in-place update, data lost) or breaks pending intents and alarms. |
| Notification channel ids and prefs | `forma_rest_*`, `forma_workout_session`, `forma_workout_rest_quiet`, `forma_workout_reminders`; SharedPreferences `forma_rest_timer`, `forma_workout_session`; MediaSession tag `FormaWorkout`; resource `ic_stat_forma` | New ids would make new channels and drop the owner's sound and vibration settings. The others are internal names the user never sees. |
| Web storage | Dexie database `forma` (`FormaDB`); localStorage `forma.locale`, `forma.settings.mirror`, `forma.timer*`, `forma.train.*`, `forma.tools.v1`, `forma.progress.range`, `forma.workout.stopwatch`, `forma.restTimer.*`, `forma.dev.*`; reminder kind `forma.reminder` | Renaming them would lose the owner's data and settings. |
| Backup | `BACKUP_FORMAT = 'forma-backup'` and its test fixture | See Decisions. |
| Internal runtime ids | toast ids `forma-update`, `forma-toast-*`, `forma-pinned-*`, `forma-rest-ended`; web notification tag `forma-rest`; CSS `@keyframes forma-spin`; three.js cache key `forma-mannequin-*`; dev globals `__formaBack`, `__formaSeedDemo`; a temp-dir prefix in `check-mutations.mjs` | Never shown to the user. |
| Watch app | `FormaApp.mc`, `entry="FormaApp"`, `check.mjs`'s file table | A class name; the user sees `AppName` ("Spotter"). |
| CI | `.github/workflows/forma-android.yml` (file name and its own trigger path), concurrency group `forma-android-<ref>` | Kept as asked. Triggers are unchanged. |
| Tests asserting kept ids | `restTimerAndroid.test.ts` channel ids, `Toaster.test.ts` ids, `e2e/support.ts` (opens IndexedDB `forma`), `e2e/onboarding.spec.ts` (asserts no "Forma" text) | They test the kept ids. |
| Docs naming the former name on purpose | README rename note, GARMIN.md "delete an older `forma.prg`", the garmin workflow summary line, V2-CONTRACTS §1 backup note, DECISIONS D17, PROMPT.md header "(לשעבר Forma)", research headers "then called Forma", paths `app/forma/training` in README and NATIVE-V2 | They describe the rename or a real path or id. |
| Historical documents | `docs/research/*.md` bodies (android-timer.md with its reference code, training-science.md, design-principles.md, user-voice.md, component-libs.md), the role request files and integration ledgers in `docs/v2-requests/` | Dated research and records of past work; rewriting them would change history, not the app. |

## Request items considered

Every file in `docs/v2-requests/` was read. Only the items below touch the product name. Every
other item is the work of the three integration lanes and is closed in their ledgers
(`_integration-app.md`, `_integration-content.md`, `_integration-native.md`); this step did not
redo them.

| file § | item | outcome |
|---|---|---|
| garmin.md §1 | The fallback in the guide: "turn Forma off in Garmin Connect's notification settings" | **Done** in `84f9db7`. GARMIN.md (he + en) says "Spotter". The item itself was done by INT-NATIVE in `d1a5c0f`. |
| garmin.md §2 | Sideload help names `forma.prg` | **Already done before**, without a file name, by INT-APP in `cedef70` (`watchStrings.ts`). **Done** here for the guide and CI: `spotter.prg`, plus "delete an older `forma.prg` first" (`84f9db7`). |
| native.md §7 | Proposed help "Install Forma on the watch over USB" | **Already done before** without a brand (`cedef70`). The remaining brand string `garminAppMissing` ("The Forma watch app isn't installed…" / "אפליקציית Forma לא מותקנת…") **done** in `29ec2c2`. |
| native.md §4, §8 | CI workflow (`forma-android.yml`) | No brand change needed from these items. The JUnit step (INT-NATIVE `56a4fc3`) is kept as it was; the rename touched only the display name, the artifacts, the APK name and the caption. |
| schedule.md §1, §5 | Reminder channel `forma_workout_reminders` | **Kept** (a channel id). The channel's name ("תזכורות אימון" / "Workout reminders") has no brand. The reminders-denied text **done** in `29ec2c2`. |
| _integration-app.md, known gap | "Existing Settings copy still says Forma (notification text)" | **Done** in `29ec2c2`: timer notification and battery help, reminders denied, settings help. |
| _integration-app.md, HANDOFFs to V2-CONTRACTS (§8 "trained", §1 `activateProgram` / `duplicateProgram`, §4 `SetupCardView heading?` / `hasCues`) | Not rename items | **HANDOFF unchanged** to the verify step. This step edited only V2-CONTRACTS' header and the §1 backup-id line. |
| _integration-native.md, HANDOFF to INT-APP | Push on a snapshot change | Already done by INT-APP (`d1e923e`); not a rename item. |
| clips.md §1–4, content-L1 §1–5, content-L2 §1–5, content-P1 §1–5, content-P2 §1–3 | 3D clips and cue content | No product name in them. Closed in `_integration-content.md`. |
| cue-ui.md §1–8 | Styles, navigation, memo notes, focus details | No product name in them. Closed in `_integration-app.md` / `_integration-content.md`. |
| focus.md §1–5 | Native sync, app-start stop, `exerciseSets`, watch icon, timer copy | No product name in them. Closed in `_integration-app.md` / `_integration-native.md`. |
| native.md §1–3, §5, §6 | Session plan, stop, settings wiring, sync, drain | No product name in them. Closed in `_integration-native.md`. |
| garmin.md §3, §4 | Timed sets on the watch; per-press id | No product name in them. Done / declined in `_integration-native.md`. |
| schedule.md §2–4, §6, §7 | Duplicates, plan history, "trained", week start, active record | No product name in them. Closed in `_integration-app.md`. |

## Tests

- `npx tsc -b`: clean.
- `npx vitest run` (full): 81 files, 1022 tests passed. That is +2: the old-backup import and the
  format id kept in new exports.
- `node garmin/tools/check.mjs`: all checks passed (app id equals the contract; heb 26/26 strings).
  `check-mutations.mjs`: all 28 mutations caught.
- e2e on a production build served on port 5196, project phone-390: the whole suite, 41 of 41 passed.
  This includes the new checks in `onboarding.spec.ts` (title, manifest name, wordmark, no "Forma")
  and `backup.spec.ts` (`spotter-backup-` in the error).
- Both workflows parse (`yaml.safe_load`), and their triggers are unchanged.

## Screenshots looked at

All in `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/v2-rename/shots/`:

- `onboarding-{he,en}-{dark,light}-{360,412}.png`: the Spotter wordmark on the first screen.
  LTR, Latin, at the start edge in both directions.
- `about-{he,en}-{dark,light}-360.png`: About "Spotter 2.0.0", and the offline toast
  ("האפליקציה עובדת עכשיו גם בלי רשת" / "Spotter now works offline").
- `licences-{he,en}-{dark,light}-360.png`
- `train-{he,en}-{dark,light}-360.png`: the app header shows no name.
- `import-error-{he,en}-{dark,light}-360.png`: the error names `spotter-backup-….json`.
- `storage-blocked-*`, `storage-timeout-*` ({he,en} × {dark,light}, 360): the storage screens with
  the Hebrew rewording.
- `icons-sheet.png`: the launcher, round, watch and web icons on dark and light.

## Not verified here

- Gradle and the Connect IQ compiler cannot run in this sandbox. The Android change is resource
  strings, two Gradle version fields and comments; the watch change is one string and comments.
  CI builds both.
- What the watch does with two `.prg` files that have the same app id in `GARMIN/APPS` was not
  tested, so the guide asks to delete the old one first.
- The launcher label on the phone shows "Spotter" only after the next APK install; a home-screen
  PWA updates its name when the browser refreshes the manifest.

## HANDOFF

None from this step. INT-APP's three V2-CONTRACTS HANDOFFs (§8, §1, §4) are still open for the
verify step.
