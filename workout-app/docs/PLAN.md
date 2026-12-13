# Spotter — Work Plan

Built from the research in `docs/research/` (index: `docs/RESEARCH.md`). Decisions made because of ambiguity are logged in `docs/DECISIONS.md`.

## 1. Product principles (from research)
1. **Logging is the core.** Re-doing last session's numbers takes 1 tap per set; changing a value takes ≤ 3 taps. No modal ever blocks mid-workout. A change that adds a tap to the core loop is rejected. Sources: user-voice P4, competitors #1.
2. **The timer must never die.** Remaining time is always derived from an absolute `endsAt`. On Android it shows a native chronometer notification with actions plus an exact alarm. Sources: user-voice P2, Fitbod bug.
3. **Zero data loss.** Every edit writes to IndexedDB immediately. The active workout survives a reload or a killed process. Storage is persisted, deletes offer undo, and export/import cover backup. Source: user-voice P3.
4. **Previous values where you type**, shown as ghost placeholders. A ghost is never pre-filled into the input, so the user never has to erase it. Source: user-voice P5.
5. **Nothing paywalled, no account, no ads, works offline.** Sources: user-voice P1 and P10.
6. **Differentiators:** a rotatable 3D demo inside the logger, Hebrew-first RTL, Android-first background timer, machine/cable setup memory, an A/B/ABC rotation-first home screen, and transparent progression hints. Source: competitors §4.
7. **Design direction A "Platform".** Dark by default, scoreboard numerals (Noto Sans Hebrew, condensed via the `wdth` axis), white primary action, plate-code colours for the A/B/C day tags, red only for PRs and destructive actions. No slop tells. Source: design-principles.

## 2. Architecture
```
src/
  core/        domain types, Dexie DB, repo (all writes), pure logic (lifting, progression, stats, rotation, dates, units) + unit tests
  data/        exercise library (generated content + curated meta), muscles map, program templates (incl. the owner's A/B)
  i18n/        typed per-feature string dictionaries (he/en), locale store, Intl formatting
  app/         App/router (wouter hash), AppShell, TabBar, overlays/back-button, settings hook, seed, routes
  ui/          design system (tokens in styles/index.css), Base UI-based primitives, NumberPad, Sheet, charts
  native/      Capacitor bridges: RestTimer (custom plugin), haptics, keep-awake, notifications fallback
  features/
    home/        Train tab: next workout in rotation, start, program switcher, week strip
    workout/     active session: exercise cards, set grid, number pad, set types, rest dock, finish + summary, PR banner
    timer/       timer store (absolute endsAt), rest dock UI, sound/vibration, native sync
    programs/    program list, program editor, workout editor (add/reorder/sets/reps/rest), templates
    history/     calendar + session list, session detail (editable)
    progress/    overview (weekly sets per muscle, PR feed, bodyweight), charts
    exercises/   library (search/filter), exercise page (summary card + collapsible sections, V3-WORKOUT-UX §3.14), custom exercises
    settings/    preferences, units, language, theme, rest defaults, backup/restore/CSV, about
    tools/       plate calculator, 1RM calculator, warm-up ramp
    onboarding/  language → units → program (owner's A/B preselected) → notifications permission
  demo3d/      procedural mannequin engine (rig, IK, muscles, props), clips, DemoCanvas, validation, dev harness
android/       Capacitor project + RestTimer native plugin (Java)
```
**Data flow:** UI reads with `useLiveQuery`. All writes go through `core/repo.ts`. Weights are stored in kg. Timer state is kept in zustand and persisted to localStorage, then mirrored to native.

## 3. Data model
`programs` (embedded workouts → slots), `sessions` (embedded session-exercise list), `sets` (indexed `[exerciseId+completedAt]`, `sessionId`), `bodyweights` (unique day), `customExercises`, `exercisePrefs` (sticky note, machine setup memory, rest/increment overrides), `settings` (singleton). Backup = JSON of all tables; CSV = flat set log. Schema versions are append-only.

## 4. Modules, owners and acceptance criteria

| # | Module | Acceptance criteria |
|---|---|---|
| M0 | Foundations (core, i18n, data model, seed) — lead | Unit tests green; seed installs the owner's A/B; rotation A→B→A |
| M1 | Design system + shell | Tokens for both themes; all primitives in the `#/dev/ui` gallery; RTL/LTR correct; 4 tabs; Android back closes sheets; icons and manifest |
| M2 | 3D engine | Rig + two-bone IK, muscles overlay, prop kit, DemoCanvas, validation test, contact-sheet tooling, 3 reference clips convincing from every angle |
| M3 | Exercise clips (≈44) | Every library exercise has a clip; validation passes; contact sheets reviewed at 4 angles × 4 phases, no penetration or floating, correct biomechanics |
| M4 | Workout logging | Start A, log 4 sets with 1 tap each using ghost values; edit via number pad; set types; add/remove/swap/reorder; superset grouping; notes and setup memory; PR banner; finish → summary; resume after reload |
| M5 | Rest timer | Auto-start on ✓ (not before a drop set); ±15 / skip / pause; sound + vibration at 0; Android live chronometer notification + actions + exact alarm; web best effort; keep-awake |
| M6 | Programs | Create/duplicate/delete; A/B/ABC/custom; drag reorder; per-slot sets/reps/rest; templates; set active; next-up rotation with manual override |
| M7 | Progress + history | Per-exercise chart (e1RM / max / volume / reps), range picker, PR markers, scrubbing; records table; history calendar + list; edit past sessions; weekly sets per muscle; bodyweight log + chart |
| M8 | Library + technique | Search (he/en + aliases), filters by group/equipment; exercise page with 3D viewer (presets, orbit, speed, play/pause), setup/execution/cues/mistakes; custom exercises; alternatives swap |
| M9 | Settings, tools, onboarding, backup | Units/locale/theme/rest defaults; JSON backup/restore + CSV; plate calculator with plate diagram; 1RM and warm-up tools; onboarding 4 steps |
| M10 | Android build | GitHub Actions builds a debug APK; notification plugin compiles; icons and splash |
| M11 | QA | Vitest + Playwright e2e green; screenshot audit (he/en × dark/light × 360/390); adversarial code review; animation review; loop until a clean round |

## 5. Sequencing
1. Research (done) → this plan.
2. M0 (done) ∥ M1 ∥ M2.
3. M4–M9 in parallel on top of M1, each in its own folder (no shared-file edits; requests go to the lead).
4. M3 in parallel once M2 lands (clip batches by equipment family).
5. Integration pass by the lead: routes, cross-links, strings.
6. M11 QA loop: e2e + visual audit + review → fixes → repeat until clean.
7. M10 Android CI, README, PR.

## 6. Risks and mitigations
| Risk | Mitigation |
|---|---|
| Procedural animations look wrong | IK-driven pose specs, automatic reach/penetration validation, multi-angle contact sheets reviewed by eye, dedicated fix rounds |
| Native plugin can't be compiled locally (no Android SDK here) | Build in GitHub Actions and iterate on CI logs; keep the plugin small and use only APIs verified for core 1.17 / Capacitor 8 |
| OEM battery killers | Exact alarm plus a chronometer notification needs no app wake-ups; in-app guidance to disable battery optimisation |
| RTL bugs | Logical properties only; `<bdi>` for numbers; both locales screenshot-tested |
| Bundle size (three.js) | 3D lazy-loaded only on the technique view; rest of the app stays small |
| Parallel agents conflicting | Strict folder ownership; the lead integrates shared files |
