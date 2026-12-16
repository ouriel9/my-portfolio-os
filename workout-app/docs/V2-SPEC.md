# Spotter v2 — owner feedback round (spec)

Source: owner message (Hebrew) + answers to clarifying questions, 2026-12-06. This file is the single
reference for the v2 build. Where it conflicts with PLAN.md, this file wins. Everything ships in Hebrew
(RTL) and English, dark and light, 44 px targets, reduced-motion support, offline.

## 0. Owner answers (binding)
- **Rear delts** = **Cable Reverse Fly, two pulleys, cables crossed**, pulleys set **slightly above shoulder
  height**, arms *almost straight* (soft elbows ~10–15°, fixed), sweep out to a T. NOT the face pull.
- **Biceps (both seated curls: supinated `seated-dumbbell-curl` and `seated-hammer-curl`)**: done on an
  adjustable bench, **seat at its lowest setting, backrest slightly reclined ≈ 65° from horizontal**
  (i.e. ~25° back from vertical — NOT the deep 45° incline curl). Back, shoulders and head against the pad,
  upper arms hang straight down (vertical to the floor, so slightly behind the torso line).
- **Garmin**: build all three: (1) watch vibration + readable alert at rest end via phone notifications,
  (2) optional control of set/rest from the watch's music buttons (MediaSession; opt-in toggle because it
  takes over music controls), (3) a dedicated Connect IQ watch app for **Epix Pro (Gen 2) 51 mm**
  (round 454×454 AMOLED; Connect IQ device id `epix2pro51mm` — verify spelling against Garmin's device list
  when building).

## 1. Exercise corrections
1. **Program template `my-ab`**: workout A slot 7 `face-pull` → `cable-reverse-fly` (4 sets, 12–20 reps,
   60 s rest). Face pull stays in the library as an alternative.
2. **Data migration for existing installs** (runs once, idempotent, flag stored in the meta table):
   in every saved program, every slot whose `exerciseId === 'face-pull'` becomes `cable-reverse-fly`
   (keep sets / reps / rest / notes). History is NOT rewritten (logged face-pull sets stay face-pull).
   An unfinished live session is not touched. Covered by a unit test.
3. **Curls**: content (setup / execution / cues / mistakes) and the 3D clips of both seated curls switch to
   the 65° reclined bench described above. Names: he "כפיפת מרפקים בישיבה בשיפוע קל (65°)" / "כפיפת פטישים
   בישיבה בשיפוע קל (65°)", en "Seated Incline Dumbbell Curl (65°)" / "Seated Incline Hammer Curl (65°)"
   (aliases keep the old names so search still finds them).
4. **Cable reverse fly**: clip pulleys move from shoulder height to slightly above it (~8–10 cm above the
   acromion line), cables crossed, arms nearly straight — content matches.

## 2. Setup card (pulley height, stance, machine settings) — per exercise
New structured content `setupCard` for every exercise where it applies:
```ts
type PulleyHeight = 'floor' | 'shin' | 'knee' | 'hip' | 'navel' | 'chest' | 'shoulder' | 'above-shoulder'
  | 'forehead' | 'above-head' | 'top'
interface SetupCard {
  pulley?: { height: PulleyHeight; towers: 1 | 2; attachment: LocalizedText; note?: LocalizedText }
  stance?: LocalizedText          // feet, stagger, knees, hip hinge / lean angle
  position?: LocalizedText        // where to stand/sit relative to the tower/machine, distance in steps/cm
  machine?: Array<{ label: LocalizedText; value: LocalizedText }>  // seat height, pad, handles, backrest angle…
}
```
- Pulley height is shown **relative to the body** ("slightly above shoulder") with a diagram, because
  every gym numbers its tower differently.
- **"My number" memo**: the owner's gym tower has numbered holes. Each exercise has user-editable
  key/value memos (e.g. "גובה פולי: 14", "מושב: 3") stored in Dexie (new table, see contracts), shown on
  the exercise page, in focus mode on the exercise intro, and in the details screen. One tap to edit.
- Cable exercises in the library and their expected heights (content agents confirm/refine):
  rope-triceps-pushdown → top; overhead-cable-triceps-extension → chest height since 3.2 (D65), back to the tower
  (owner: "pulley slightly lower"; head height until 3.1); cable-lateral-raise-bilateral → floor/lowest, 2 towers;
  cable-reverse-fly → above-shoulder, 2 towers, crossed; face-pull → forehead; cable-crossover → top/above
  head, 2 towers; seated-cable-row / lat-pulldown → fixed stations (machine settings instead).
  The 3D clips must show the same heights.

## 3. Technique cues with "?" explanations and diagrams
Replace the flat cue list with rich cues (6–10 per exercise, all 44 exercises):
```ts
interface RichCue {
  id: string                    // stable kebab id, unique within the exercise
  text: LocalizedText           // the short cue (≤ 90 chars), imperative
  detail: LocalizedText         // the "?" explanation: 3–6 plain-language sentences for a beginner —
                                // what to do, why it matters (muscle/joint/safety), how it should feel,
                                // a simple self-check or analogy, common way people get it wrong
  diagram?: DiagramSpec         // only where a picture genuinely helps
}
type DiagramSpec =
  | { kind: 'pose'; phase: number; view: 'front' | 'side' | 'back' | 'top' | 'three-quarter';
      highlight?: string[]; overlays?: PoseOverlay[] }      // still frame of this exercise's 3D clip
  | { kind: 'angle'; from: number; to: number; label: LocalizedText; subject: 'bench' | 'joint' | 'torso' | 'cable' }
  | { kind: 'path'; shape: 'vertical' | 'j-curve' | 'arc' | 'diagonal'; label: LocalizedText }
  | { kind: 'pulley'; height: PulleyHeight; towers: 1 | 2 }
  | { kind: 'tempo'; phases: Array<{ label: LocalizedText; sec: number }> }
  | { kind: 'compare'; good: DiagramSpec; bad: DiagramSpec; goodLabel: LocalizedText; badLabel: LocalizedText }
type PoseOverlay = { type: 'angle'; joint: string } | { type: 'level'; at: 'pulley' | 'shoulder' | 'hip' }
  | { type: 'arrow'; joint: string; dir: 'up' | 'down' | 'forward' | 'back' | 'in' | 'out' }
```
- The final authoritative TS types live in `src/core/types.ts` (foundation); joint/landmark names are the
  rig's (`src/demo3d/rig/landmarks.ts`). A validator test fails on unknown joints, phases outside 0–1,
  missing translations, cue text > 90 chars, detail < 2 sentences, or duplicate ids.
- Source of content: one JSON file per exercise, `docs/research/cues/<exercise-id>.json`
  (`{ id, cues: RichCue[], setupCard?: SetupCard, mistakes_detail?: … }`), merged by
  `scripts/build-exercises.mjs` into `exercises.generated.ts`. The old flat `cues_he/en` stay as a fallback
  only for exercises without a cue file (should end at zero).
- UI: each cue row has a "?" (44 px target, aria-label) that opens a bottom sheet with the detail text and
  the diagram. Pose diagrams render the exercise's own clip as a still at `phase` from the named view,
  with joint highlights and overlays drawn on top. SVG diagrams use theme tokens, no gradients, and read
  correctly in RTL and LTR.
- Accuracy matters more than volume: every cue must be biomechanically correct, safe, consistent with the
  3D clip, and written in natural Hebrew (not translated-sounding). An adversarial review pass checks this.

## 4. Fixed training days
- Program-level schedule: `schedule?: { mode: 'rotation' } | { mode: 'weekdays'; days: (workoutId|null)[7];
  reminder?: { enabled: boolean; time: 'HH:MM' } }` (index 0 = Sunday). Default `rotation` (current
  behaviour) so nothing changes until the owner opts in.
- Program editor: a "ימים קבועים" section: 7 day chips (week starts Sunday in he, Monday in en display
  only), pick a workout or rest per day, quick presets (e.g. A/B alternating on 4 days).
- Train tab in weekdays mode: a week strip (7 days, workout letter, done/missed/today states); today's
  workout as the hero; on a rest day "יום מנוחה · הבא: B ביום שלישי" with "להתאמן בכל זאת" (offers the
  scheduled next workout). Missed workout yesterday → gentle prompt to do it today instead.
- Optional reminder notification on training days at the chosen time (local notifications, Android +
  web fallback no-op), rescheduled whenever the schedule changes.

## 5. Focus mode ("מצב מיקוד") — the main live-workout screen
Starting a workout opens focus mode by default (setting: default start = focus | classic list). The
existing WorkoutPage remains as the "full log" / details view and both edit the same session data.
**Interaction (one big tap target, the lower ~60 % of the screen):**
- `ready` (only before the very first set and after an exercise change): exercise intro — name, setup
  card summary incl. the owner's pulley number, target `weight × reps` for set 1. Tap → `working`.
- `working`: set timer counts up; tap → `rest` (set recorded as done with the prefilled reps/weight).
- `rest`: rest countdown (per-slot rest), reps quick-entry prefilled (target or last time's reps for this
  set) with big −/+ and the weight adjustable; the next set preview. Tap → `working` of the next set.
  After the last set of an exercise the rest shows the next exercise preview (+ pulley number); the tap
  goes to `working` of the next exercise's set 1 (an explicit `ready` intro is shown during that rest).
- At rest end: sound + vibration (existing timer cue), the screen shifts to a clear "ready" emphasis and
  counts overtime. Undo of the last tap is always one tap away (accidental taps happen). Skip set / skip
  exercise / end workout in a small menu.
**Always visible, minimal:** exercise name, "סט 2 מתוך 4", workout progress (exercise 3/8 · 11/32 sets,
thin segmented bar), elapsed workout time, the big timer, target/last values. **Background:** the
exercise's 3D animation, slowed and dimmed behind a solid scrim (no blur/glass), paused in rest if
reduced motion. Keep-awake on. Looks premium: strong type scale, tabular numerals, one accent colour,
motion only for state changes.
**Details screen** (swipe up / "פרטים"): rich cues with "?", setup card + memo editing, this exercise's
sets table (edit any logged set), last 3 sessions, notes, swap exercise.
**State** is a pure, unit-tested reducer (`src/features/focus/machine.ts`) driven by taps, timer events,
and native/watch commands; the cursor is persisted so killing the app resumes in the same place.

## 6. Android notification (lock screen + shade) — mirrors focus mode
- One ongoing, well-designed notification for the whole active workout (foreground service), visible on
  the lock screen (VISIBILITY_PUBLIC): exercise, "סט 2/4", workout progress, phase (working timer /
  rest countdown via chronometer), next up, and action buttons that change with the phase:
  working → [סיום סט]; rest → [התחלת סט] [+30] [דלג]. Collapsed and expanded layouts, dark/light,
  RTL-correct.
- Android 16+ (API 36): use `Notification.ProgressStyle` (segments = exercises, points = sets) and request
  promoted ongoing (Live Update) when allowed; older versions: DecoratedCustomViewStyle RemoteViews.
- Notification actions work while the WebView is paused: a native mirror of the focus state machine walks
  a precomputed `SessionPlan` (remaining sets with labels, targets, rest) and appends events to a
  persisted native queue; JS drains the queue on resume and applies them through the same reducer.
- **Rest-end alert** (separate, auto-cancelling, high-importance notification with sound + vibration):
  title "המנוחה נגמרה · סט 3/4", text "לחיצת חזה · 80 ק״ג × 8". This is what Garmin mirrors to the watch.
- **Music-button control (opt-in)**: a MediaSession whose metadata shows exercise + "סט 2/4"; play/pause =
  start/finish set, next = skip rest. Off by default; explained in settings.
- **Connect IQ companion**: phone side of the watch protocol (below), via Garmin's
  `com.garmin.connectiq:ciq-companion-app-sdk` (Maven Central). Disabled gracefully when Garmin Connect
  is not installed.

## 7. Garmin Connect IQ watch app (`garmin/`)
- Watch app for `epix2pro51mm` (round 454×454 AMOLED, 5 buttons). Screens: active set (big set timer),
  rest (ring countdown + next set), exercise intro. START = finish/start set, UP/DOWN = reps ±1 during rest,
  BACK = undo (long-press menu: end workout). Vibrates at rest end. Dark UI suited to AMOLED.
- Protocol (phone ↔ watch, dictionaries via `Communications`): phone→watch `{t:'state', …snapshot}`;
  watch→phone `{t:'cmd', c:'start'|'finish'|'skip'|'reps', v?}`. Versioned (`p:1`). The phone is the source
  of truth. Exercise names sent in a watch-language setting (default English, Hebrew optional).
- Build: GitHub Actions workflow builds the `.prg` when repository secrets with a Garmin developer login
  exist (device files require login); otherwise it reports how to enable it. A Hebrew guide explains
  sideloading via USB (GARMIN/APPS) and building locally with VS Code + Monkey C.

## 8. Quality gates
TypeScript clean; all unit tests pass (new: reducer, schedule, migration, content validators, native
event-queue mapping); e2e: start A in focus mode, run 3 sets with taps, undo, rest, change reps, kill/reload
and resume, finish; screenshots of focus mode (ready/working/rest/overtime/details), cue sheet with each
diagram kind, schedule editor + train week strip — he/en × dark/light at 360/412 widths, looked at and fixed.
Android build green in CI (APK artifact).
