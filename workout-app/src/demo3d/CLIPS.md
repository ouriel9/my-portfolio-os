# Spotter 3D — clip authoring guide

This folder is the exercise-demonstration engine: a procedural, license-free
mannequin, procedural gym equipment, a pose solver (FK spine + analytic
two-bone IK limbs), a validator, and the `<DemoCanvas>` viewer. A **clip** is a
small TypeScript module that describes one looping exercise rep.

Read the three reference clips first — they are templates:

| Clip | Pattern it demonstrates |
| --- | --- |
| `clips/barbell-bench-press.ts` | lying on a pad, settling the body onto a surface, solving a grip width from the anatomy, a free barbell moved by the clip, J-curve bar path |
| `clips/rope-triceps-pushdown.ts` | standing cable work where the **arms drive the attachment** (FK arms → fist positions → cable/rope state → exact grips) |
| `clips/leg-extension.ts` | seated machine **fitted to the mannequin** (`machine.hip`, `machine.ankleAt(lever)`), one state value drives both machine and limbs |

`dev/gallery.ts` has 16 more short fit-check clips (back squat in a power rack,
leg press, leg curls, pec deck, hip abduction, ab crunch, seated row, preacher
curl, back extension, dips, pull-up, crossover, dumbbell curl, floor crunch,
decline bench). They are not in
the registry but are validated in CI — copy from them freely.

---

## 1. Conventions

* **Units**: metres, degrees (all angle fields), seconds.
* **World**: Y up, floor at y = 0. The figure's default facing is **+Z**; the
  figure's **LEFT is +X**, its right is −X. The default camera looks from +Z
  toward the origin (the "front" view shows the figure's face).
* **Camera azimuth**: 0 = front (+Z), 90 = the figure's left side (+X),
  180 = back. `camera.azimuthDeg/elevationDeg` is the clip's hero view (used by
  the `'three-quarter'` preset; `'top'` looks down from its azimuth). The
  `front/side/back` presets show the figure's face, left side and back: they
  assume the default facing unless the clip sets `camera.facingDeg` (world
  azimuth of the figure's front — e.g. 180 for a set-up built with the head
  toward −Z and the left at −X). `camera.sideView: 'right'` makes `'side'`
  show the right side (a one-sided exercise's working side). A test checks
  every clip's facing against these presets.
* **Body frame** (pelvis/thorax): x = figure's left, y = toward the head,
  z = belly direction.
* **`poleSpace: 'body'`** vectors are `[outward, up, forward]` in the thorax
  (arms) or pelvis (legs) frame, where *outward* is +x for **both** sides — so
  the same vector works for the left and the right limb.
* **Equipment local frames**: origin on the floor, +Y up, +Z = the direction the
  user faces when using it normally, +X = the user's left. `position` + `yaw`
  (degrees about +Y) place it. Exceptions are documented on the class (the
  cable tower's pulley faces its local +Z; the lying leg curl has the head at +Z).
* Left/right in names (`gripL`, `lGrip`, `shinPadL`) always mean the
  **figure's** left/right.

## 2. Anatomy of a clip

```ts
import { LegExtension } from '../props'
import { hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const machine = new LegExtension({ position: [0, 0, 0] })      // props are built ONCE at module load
const timing = rep({ first: 'concentric', concentric: 1.1, bottomPause: 0.6, eccentric: 2, topPause: 0.3 })

export const legExtension = defineClip({
  id: 'leg-extension',                         // = ExerciseDef.animation
  title: 'Leg extension',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 68, elevationDeg: 12, zoom: 1.1 },   // target/distance optional → auto-fit
  phases: timing.phases,
  muscles: { primary: ['quads'], secondary: [] },            // default highlight
  props: { machine },                                        // keys are used by frame().props and contacts
  contacts: [                                                // checked by the validator every sample
    { landmark: 'lShinFront', prop: 'machine', anchor: 'shinPadL', tolerance: 0.02 },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
  ],
  frame(t) {                                   // t ∈ [0, 1), must be pure & deterministic
    const lever = mix(4, 80, timing.progress(t))
    return {
      pose: { root: { pos: machine.hip, pitch: -machine.recline }, legs: { /* … */ } },
      props: { machine: { lever } },          // typed: StateOf<LegExtension>
      effort: timing.effort(t),                // 0..1, drives the muscle glow
    }
  },
})
```

Then add it to `CLIPS` in `clips/registry.ts` **and** to `CLIP_IDS` in
`clip-ids.ts` (a test enforces they match).

Rules: `frame()` must be pure (no state between calls, no randomness), cheap
(it runs every frame) and loop seamlessly (`frame(0)` ≈ `frame(1)`; `rep()`
guarantees that). Do expensive set-up (solving grip widths, settling the body)
once at module level — see the bench press.

## 3. PoseSpec reference (`rig/pose.ts`)

```ts
interface PoseSpec {
  root: RootSpec                     // pelvis
  spine?: SpineSpec                  // lumbar + thorax
  neck?: JointAngles; head?: JointAngles
  scapula?: { l?: ScapulaSpec; r?: ScapulaSpec }
  arms?: { l?: ArmSpec; r?: ArmSpec } // default: relaxed at the sides
  legs?: { l?: LegSpec; r?: LegSpec } // default: hanging straight
}
```

### Root (pelvis)
`root.pos` is the **midpoint of the two hip joints** (standing: y ≈ 0.943).
Orientation either by angles — `yaw` (about world Y; 90 = facing +X), then
`pitch` (+ tip forward, −90 = lying on the back), then `roll` (+ head toward the
figure's left) — or by vectors: `forward` (belly direction) + `up` (head-ward).
Helpers: `rootFromAngles(pos, yaw, pitch, roll)`, `rootFromVectors(pos, fwd, up)`,
`standingPose(x, z, yaw)`.

* Supine on a bench, head toward −Z: `{ forward: [0, 1, 0], up: [0, 0, -1] }`
* Prone, head toward +Z: `{ forward: [0, -1, 0], up: [0, 0, 1] }`
* Seated, reclined 15°: `{ pos: machine.hip, pitch: -15 }`

### Spine, neck, head (`JointAngles`)
`flex` (+ bend forward / chin down, − arch / look up), `lateral` (+ toward the
figure's left), `twist` (+ upper body turns to the left). `spine.flex` etc. are
distributed (lumbar 45 % / thorax 55 % for flexion); `spine.lumbar` /
`spine.thorax` add per-joint extras. A crunch is `spine: { flex: 35 }`; a bench
arch is root tilted up + `spine: { flex: -18 }`.

### Scapula
`{ elevation: −1 … +1, protraction: −1 … +1 }` move the shoulder joint
(−1 = depressed / fully retracted, +1 = shrugged / fully protracted). Rows end at
`protraction: −0.9`, the stretch is `+0.7`; bench press keeps `{ elevation: −0.45,
protraction: −0.75 }`; a dead hang is `elevation: +0.85`. Overhead arm elevation
adds a little upward rotation automatically. Rear-delt work (face pull, cable
reverse fly) holds the blades forward for the whole set (`protraction` +0.35…+0.5,
D65): only the arms move. The crossover holds them back (`−0.45`) through the
squeeze; the seated dumbbell press lets them rise to `elevation +0.3` at lockout.
Write the scapula as one constant when the cue says it does not move, and pin it
with a `clavicleProtraction` expectation.

### Arms — three modes
```ts
// 1) Grip (hand closes around a handle) — the normal mode for equipment
{ grip: V3, thumb: V3, pole?, poleSpace?, poleTarget?, wristFlex?, hand? }
// 2) Reach (free hand)
{ wrist: V3, palm?: V3, pole?, wristFlex?, wristDev?, hand?: 'relaxed' | 'flat' | 'grip' }
// 3) FK relative to the thorax
{ fk: { flex, abduct, rotate, elbow }, pronation?, wristFlex?, hand? }
```
* `grip` is the **centre of the handle inside the fist**; the solver offsets the
  wrist from it (`GRIP_OFFSET`) and aligns the fingers with the forearm, so the
  handle always sits in the palm.
* `thumb` is the direction the thumb points **along the handle** — it decides
  pronated/supinated/neutral. Use `hold(anchor, side, { thumb: 'in' | 'out' | V3 })`:
  on a horizontal bar `'in'` = overhand (thumbs toward the middle: bench press,
  pull-up, rows with a bar), `'out'` = underhand (curls, chin-ups); for vertical
  or angled handles pass a direction (`[0, 1, 0]` = thumbs up).
* **Elbow pole** = where the olecranon points. Give it in body space for
  stability (`pole: [0.35, -0.3, -1], poleSpace: 'body'` = back, a bit out and
  down — the default), or aim at a point (`poleTarget`). Never let the pole be
  parallel to the shoulder→hand line (the solver warns: "pole parallel").
* `fk.flex` raises the arm forward, `abduct` sideways, `rotate` + = internal
  rotation (forearm swings in), `elbow` 0–150. `pronation` + turns the palm
  back/down. FK is ideal when the *body* drives the hand (pushdowns, curls).
* `wristFlex` + flexes the palm toward the forearm, − extends (bench ≈ −14).
  `wristDev` (reach arms) + turns the fingers toward the little finger (ulnar
  deviation), − toward the thumb.
* `hand`: `'grip'` (default for grip mode), `'relaxed'`, `'flat'` (palms on a
  pad/floor).

### Legs — three modes
```ts
{ plant: V3, toe?: V3, normal?: V3, heelLift?: number, pole? }  // foot flat on a surface
{ ankle: V3, ankleFlex?: number, toeOut?: number, pole? }          // free foot (machines)
{ fk: { flex, abduct, rotate, knee }, ankleFlex?, toeOut? }        // hanging legs, kneeling…
```
* `plant` is the point on the support surface **directly under the ankle**; the
  sole is flat on the plane with normal `normal` (default floor +Y). `toe` is the
  foot direction. `heelLift` (deg) raises the heel (calf raise / split stance).
* Knee pole defaults to "between the pelvis forward and the toe direction" for
  planted feet → knees track the toes. Override with `pole` / `poleTarget`.
* For seated machines, put the ankle on the machine's lever helper
  (`machine.ankleAt(lever, ±HIP_HALF_WIDTH)`) — the knee lands exactly on the pivot.

### Limits & diagnostics
Elbow and knee flexion are clamped to 0–150°. If a target is out of reach the
limb straightens toward it and the miss is recorded. `solvePose()` returns
`diagnostics: { reachErrors, clamped, warnings }` plus `angles`
(elbow/knee/forearm twist/wrist deviation/ankle) — the dev harness prints them
live at the top of the viewer.

## 4. Attaching the body to equipment

Every prop is a `PropModel<State>` (`props/types.ts`): construct it once with
its config, give it a state per frame, and read **anchors** — named world
points with an optional `axis` (handles) and `normal` (pads/seats):

```ts
const bar = new Barbell({ plates: [20, 10], gripHalfWidth: 0.43 })
const a = bar.anchors({ center: c })                  // { gripL, gripR, center }
arms: { l: hold(a.gripL, 'l', { thumb: 'in' }), r: hold(a.gripR, 'r', { thumb: 'in' }) }
props: { bar: { center: c } }
contacts: [{ landmark: 'lGrip', prop: 'bar', anchor: 'gripL' }, …]
```

Two directions of control:
* **Prop drives the body** (machines, fixed handles): compute the prop state
  (`lever`, `travel`, `angle`), read anchors / helpers, put the hands & feet there.
* **Body drives the prop** (free weights you hold, ropes, dumbbells): pose the
  limbs (often FK), read the fist positions from `solvePose(...).joints.lGrip`,
  and feed them into the prop state (see the pushdown and `dev-dumbbell-curl`).

**Body landmarks** for contacts (`rig/landmarks.ts`, `LANDMARK_DOC`):
`lGrip/rGrip, lPalm, lWrist, lSole, lHeel, lToe, lBall, lShinFront (82 % down the
shin), lCalfBack, lKneeFront, lThighFront (75 %), lUpperThigh, lThighBack,
lUpperArmBack, lElbowBack, lForearmBack, sitBones, sacrum, lowerBack, upperBack,
chest, sternum, belly, hipFront, headBack`.
Contact `mode: 'point'` checks distance ≤ tolerance (default 1.5 cm);
`mode: 'surface'` checks the distance along the anchor normal (default 2 cm) —
use it for seats, back pads, foot plates.

### Equipment catalogue (`props/index.ts`)

| Class | State | Anchors (+ helpers) |
| --- | --- | --- |
| `Barbell({ plates, gripHalfWidth })` | `{ center, axis? }` | `gripL`, `gripR`, `center`; `gripAt(s, offset)`, `plateRadius`, `SHAFT_RADIUS` |
| `Dumbbell()` | `{ center, axis }` (axis = thumb dir) | `grip` |
| `EzBar({ plates })` | `{ center, axis?, up? }` | `gripCloseL/R`, `gripWideL/R` (angled), `center` |
| `Bench({ angle, seatAngle, raisePlates })` | — | `hinge`, `backPad`, `seatPad`, `headEnd`, `footEnd`; `padPoint(s, x)`, `padNormal(s)`, `headward` |
| `BenchRack({ hookHeight, halfWidth })` | — | `barRest` |
| `SquatRack({ hookHeight, halfWidth, frontZ, backZ, safetyHeight })` | — | `barRest`, `safetyL/R`, `pullUp`; getter `barRest` |
| `FloorMat({ length, width })` | — | `top` |
| `PullUpBar({ height, gripHalfWidth })` | — | `gripL`, `gripR`, `bar`; `gripAt(x)` |
| `DipStation({ handleHeight, halfWidth })` | — | `handleL`, `handleR` |
| `PreacherBench({ seatHeight, padAngle })` | — | `hip`, `seat`, `armPad`, `padTop`, `barRest`; `shoulderLocal`, `armDir`, `padNormal`, `padPoint(d, x)` |
| `Hyperextension({ angle, hipHeight })` | — | `hip` (axis = body up, normal = belly), `hipPad`, `hipPadTop`, `footPlate`, `plantL/R`, `ankleRollerL/R`; getters `hip`, `hipPadTop` |
| `CableTower({ pulleyHeight, attachment, barHalfWidth, restCable })` | `CableState` | rope: `gripL/R`, `carabiner`; d-handle: `grip`; v-handle/bar: `gripL/R`, `center`; always `pulley`, `connect`; getter `pulley` |
| `CableCrossover({ halfSpan, pulleyHeight, attachment })` | `{ left?: CableState, right?: CableState }` | per side with suffix L/R (`gripL` = left tower's handle), `pulleyL/R`; `pulley(side)` |
| `SeatedCableRow({ seatHeight, attachment })` | `CableState` (`center`, `up`) | `gripL/R`, `center`, `hip`, `seat`, `footPlate`, `pulley`; `footPlant(x, up)`, `plateUp`, `plateNormal` |
| `LegExtension({ seatHeight, recline, rollerDistance })` | `{ lever }` 0 = shin down, ≈80 lockout | `pivot`, `hip`, `seat`, `backrest`, `shinPadL/R`, `handleL/R`; `ankleAt(lever, x)`, `shinDir(lever)`, `hip`, `pivot` |
| `SeatedLegCurl({ seatHeight, recline })` | `{ lever }` 0 = legs straight, ≈95 curled | `pivot`, `hip`, `seat`, `backrest`, `calfPadL/R`, `thighPadL/R`, `handleL/R`; `ankleAt` |
| `LyingLegCurl({ pivotHeight })` | `{ lever }` 0 = straight, ≈115 | `pivot`, `hip`, `thighPad`, `chestPad`, `calfPadL/R`, `handleL/R`; `ankleAt` |
| `LegPress({ railAngle, recline })` | `{ travel }` 0 bottom … 1 top | `hip`, `seat`, `backrest`, `footPlate`, `plantL/R`, `handleL/R`; `footPlate(travel)`, `plant(travel, x, up)` |
| `PecDeck({ seatHeight, radius })` | `{ angle }` 0 open … ≈100 closed | `hip`, `seat`, `backrest`, `handleL/R`; `handlePositions(angle)`, `shoulderLocal` |
| `HipMachine({ mode: 'abduction' \| 'adduction' })` | `{ spread }` deg per side | `hip`, `seat`, `backrest`, `kneePadL/R`, `handleL/R`; `knee(side, spread)`, `plant(side, spread)`, `toe(side, spread)` |
| `AbCrunch({ seatHeight })` | `{ flex }` spine flexion | `hip`, `seat`, `backrest`, `handleL/R`, `footRollerL/R`; `handles(flex)` |

Machines are **fitted to the mannequin**: their constructors solve the figure
in the seat and build pads, pivots and handles around its landmarks. Put the
pelvis at `machine.hip` with the machine's recline and you are in contact by
construction. Authoring new machines: extend `Assembly` (`props/kit.ts`), use
`PartBuilder` + `geo.*` primitives (merged per material → few draw calls), put
moving parts in their own groups updated in the returned updater, mark parts
that may block the view with `userData.occluder = true` (or `occluder = true`
on the model) so they fade when they hide the figure. The fade is decided per
camera view over the whole rep (`scene/occlusion.ts`), so a part that hides the
figure for only part of the rep stays faded instead of blinking; give it its
own materials (`createMaterials()`) when the rest of the prop must stay opaque.

## 5. Timing (`clips/timing.ts`)

```ts
const timing = rep({ first: 'eccentric', eccentric: 2.0, bottomPause: 0.35, concentric: 1.1, topPause: 0.6 })
timing.durationSec   // → clip.durationSec
timing.progress(t)   // 0 = start position, 1 = turnaround, eased (slow eccentric, firm concentric)
timing.effort(t)     // concentric ≈ 1, eccentric ≈ 0.5, lockout ≈ 0.25 — return it as `effort`
timing.phases        // → clip.phases  ([{ at, key, kind }])
repCycle(t, timing)  // progress only
```
`first: 'eccentric'` for presses/squats (start at lockout), `'concentric'` for
pulls, curls, extensions, pushdowns (start stretched). `bottomPause` = pause at
p = 1, `topPause` = pause at p = 0. `labels` renames phase keys
(`{ concentric: 'pull', eccentric: 'forward', bottom: 'squeeze' }`).

The four numbers come from the exercise's tempo code in
`docs/EXERCISE-TECHNIQUE.md` (lowering-pause-lifting-hold, decision D68):
with `first: 'eccentric'` they are `eccentric` T1, `bottomPause` T2,
`concentric` T3, `topPause` T4; with `first: 'concentric'` they are
`concentric` T3, `bottomPause` T4, `eccentric` T1, `topPause` T2. A 0 is a
smooth turnaround with no segment. A retime moves the phase table: regenerate
`docs/research/cues/_clip-phases.json` (`WRITE_CLIP_PHASES=1 npx vitest run
src/demo3d/clip-phases.test.ts`), move every cue pose diagram's `phase` to the
same place in the same segment, and rebuild `src/data/exercises.generated.ts`
(`node scripts/build-exercises.mjs`).

Paths: interpolate positions with `lerp`/`mix`, curve them with
`bezier2(a, ctrl, b, p)` (bench J-curve) or `arc(center, axis, from, deg)`.
`lerpPose(a, b, t)` blends two PoseSpecs of the same shape (positions lerp,
directions nlerp, root slerp) when a clip is easier to write as start/end poses.

## 6. Placement helpers (`clips/helpers.ts`) — derive, don't guess

* `restOn(pose, ['sacrum', 'upperBack'], planePoint, normal, sink?)` — translate
  the root along the normal so the lowest listed landmark rests on the plane.
* `solve1d(f, lo, hi)` — bisection; the bench press uses it to find the arch
  where glutes and upper back touch together, the neck angle that rests the
  head on the pad, and the grip width that makes the forearms vertical.
* `where(pose, landmark)` — solve and read one landmark.
* `hold(anchor, side, opts)`, `thumbOnBar(axis, side, 'in' | 'out')`.

## 7. Validate & look at it

1. **Validator** (`rig/validate.ts`): `npx vitest run src/demo3d` samples every
   registered clip (and every dev clip) at 48 points and fails on: reach error
   > 1.5 cm, a joint at its limit, a contact off its anchor, heel/toe below the
   floor or a joint touching it, an elbow/knee hinge flipping between samples,
   a knee more than 30° off its toe line on a planted foot, forearm twist
   > 100° (wrong thumb direction), wrist deviation > 40° (handle not across the
   palm), a prop self-check (rope over-stretched, attachment in the pulley),
   NaNs, or effort outside 0..1. It also checks seamless looping.
2. **Dev page** (`npx vite --port 5199`):
   * `/dev-demo.html?list` — all clip ids (registered + dev)
   * `/dev-demo.html?clip=<id>` — live viewer; Space toggles play; diagnostics
     overlay (green = OK) and live joint angles / reach errors at the top
   * `…&t=0.5&az=30&el=15` — frozen frame from a fixed view;
     `&tx=&ty=&tz=&d=` close-up target/distance; `&hl=chest,front-delts|triceps`
     (primary|secondary) or `&hl=0`; `&bg=#111` background; `&w=&h=` size
   * `/dev-demo.html?sheet=<id>` — contact sheet: t ∈ {0, .25, .5, .75} ×
     the clip's front / side / back presets and 45° off its front (the
     captions give the azimuths). `window.__demoReady` turns true when done.
     `&ts=0,mid1,end,mid2,0.8` picks the times (`end` = the turnaround,
     `mid1` / `mid2` = the middle of each moving half); `&views=front,side,back,
     top,3/4,hero,200:30` the views (an azimuth with an optional `:elevation`);
     `&el=15` the default elevation.
3. **Screenshots**: `node scripts/shoot-clips.mjs --url http://localhost:5199
   --out ./.shots [--cell 300] [clip-id …]` saves `<out>/<id>.png` sheets and
   prints the validator report (exit 1 on failure);
   `--frame <id>:<t>:<az>:<el>` saves single frames; `--query "ts=…&views=…"`
   passes sheet parameters. `scripts/exercise-loops.mjs` and
   `scripts/stretch-stills.mjs` take `--url` to render from a running dev server.
   * `--timeout <sec>` (default 180) bounds the wait for each page; a timed-out
     page is reloaded once.
   * **Other people editing files?** Vite's HMR reloads `dev-demo.html`
     mid-render and the shot times out. Use `--no-hmr` (alias `--serve`)
     instead of `--url`: the script starts its own Vite through the JS API with
     `server.hmr = false` and the file watcher off (`--port`, default 5199, the
     next free port if taken), shoots, and closes it. It serves the files as
     they were when the run started. Use it only when no other dev server is
     running for the project (Vite 8 allows one per project); otherwise point
     `--url` at the running server and rely on the automatic retry. `.shots/` is a scratch
   output folder — don't commit it. **Open the PNGs and look at them** from
   every angle before calling a clip done.

## 8. Checklist of common mistakes

- [ ] **Hands not on the bar** — never place a wrist by hand; use `grip` /
      `hold(anchor)` and declare a `contacts` entry for every hand on equipment.
- [ ] **Wrong grip** — thumbs `'in'` for overhand bar work, `'out'` for curls;
      the validator flags > 100° forearm twist.
- [ ] **Knees caving** — planted feet: toes slightly out, let the default knee
      pole track the toes; validator flags > 30°.
- [ ] **Figure floating above / sinking into the seat or pad** — position the
      pelvis from `machine.hip` or `restOn(...)`, and add `surface` contacts for
      `sitBones`, `upperBack`, `sacrum`.
- [ ] **Penetrating pads / rollers** — use the machine helpers
      (`ankleAt(lever)`, `plant(travel)`) and pad contacts (`shinPadL`, `calfPadL`).
- [ ] **Wrong facing** — the figure faces +Z by default; left is +X. A lying
      figure's `up` is its head direction. A set-up turned any other way needs
      `camera.facingDeg`, or the Front/Side/Back buttons show the wrong side.
      Check the `front`/`side` sheet columns.
- [ ] **Elbow/knee flipping** — keep poles roughly perpendicular to the limb and
      continuous over the rep (body-space poles are the safest); validator flags flips.
- [ ] **Hyperextended / clamped joints** — keep lockouts soft (elbows ~8–12°,
      knees ~5–15°); targets beyond reach show as reach errors.
- [ ] **Floating feet at lockout** — standing feet are `plant` specs on y = 0,
      never free ankles.
- [ ] **Non-looping clip** — use `rep()`; anything else must satisfy
      `frame(0) ≈ frame(1)`.
- [ ] **Hard-coded body sizes** — import from `rig/proportions.ts`
      (`THIGH`, `UPPER_ARM`, `HIP_HALF_WIDTH`, `SIT_DEPTH`, …).
- [ ] **Forgot `muscles`** — the default highlight when the host passes none.

## 9. Embedding (`DemoCanvas.tsx`)

```tsx
const DemoCanvas = lazy(() => import('@/demo3d/DemoCanvas'))
<Suspense fallback={null}>
  <DemoCanvas clipId={ex.animation} playing={playing} speed={1} cameraPreset={preset}
              highlight={{ primary: ex.primary, secondary: ex.secondary }}
              accent="var(--color-muscle)" secondaryAccent="var(--color-muscle-soft)"
              active={onScreen && docVisible} resetKey={reframe}
              onOrbitStart={() => setFree(true)} onClipError={report}
              onReady={() => setReady(true)} className="h-80 w-full" />
</Suspense>
```

| Prop | Meaning |
| --- | --- |
| `clipId` | registered clip id (`@/demo3d/clip-ids` lists them without three.js) |
| `playing`, `speed` (0.25–1.5), `t` | playback; `t` (0..1) freezes / scrubs |
| `cameraPreset` | `'front' \| 'side' \| 'back' \| 'top' \| 'three-quarter' \| 'free'` (animated transitions) |
| `resetKey` | change it to re-frame to `cameraPreset` — also when the preset is unchanged (after the user orbited away) |
| `highlight` | `{ primary, secondary }` muscle ids (default: the clip's `muscles`) |
| `accent`, `secondaryAccent`, `bodyColor` | colours: hex/rgb/hsl, **any CSS colour incl. `oklch()`**, or **`var(--token)`** (re-resolved on theme changes). `secondaryAccent` defaults to a soft body/accent mix |
| `background` | `'transparent'` (default) or a colour (same formats) |
| `active` | `false` when off-screen / hidden: the render loop is set to `'never'` — no frames at all, orbit controls and their damping disabled. Default `true` |
| `onOrbitStart`, `onOrbitEnd` | user starts / ends a drag or pinch |
| `onViewChange(view)` | `{ azimuthDeg, elevationDeg, distance, user }`, at most once per rendered frame while the camera moves (`user` = drag vs preset animation) |
| `onPhase(phase, i)` | rep phase changes |
| `onReady()` | once the scene is lit and settled (environment captured, shaders compiled) |
| `onClipError(error, clipId)` | the clip threw (`frame()`, a prop's `build()`/`update()`) or produced a non-finite pose. The viewer keeps running and shows the `idle-stand` stance with the muscles highlighted and the equipment hidden. Without the callback the error is logged once |
| `quality` | `'auto'` (default: `'low'` on phones / ≤ 4 cores / ≤ 4 GB), `'high'`, `'low'` |
| `maxDpr` | device-pixel-ratio cap (default 2 on high, 1.6 on low) |
| `className`, `style` | container styling |
| advanced | `view, cameraTarget, cameraDistance, instantCamera, interactive, preserveDrawingBuffer, onEvaluate, children` |

Rendering is on demand: frames are drawn only while playing, while the camera
animates / is dragged / damps (the damping tail is cut once motion is
imperceptible), during highlight fades, and for a few settle frames after mount;
never while the document is hidden or `active` is false. The `'low'` tier uses a
256² contact-shadow pass rendered every 2nd frame while playing; on every tier
the shadow is reused on camera-only frames (orbiting a paused pose). All assets
are procedural — nothing is fetched from the network.

## 10. Pose stills (`still/`)

`<PoseStill>` (`still/PoseStill.tsx`, props in V2-CONTRACTS §4) shows one frame
of a clip as an image with an SVG overlay. Cue sheets use it.

* **Dev gallery** (`/dev-demo.html?stills…`, `dev/stills.tsx`):
  * `?stills`: the reference set, one still per overlay type and view, plus
    the fallbacks.
  * `?stills=<exercise-id>`: every pose diagram in
    `docs/research/cues/<id>.json`.
  * `?stills=content`: every pose diagram of every cue file.
  * Params: `theme=dark|light`, `lang=en|he`, `size=<px>` (default 240),
    `cols=<n>`, `view=<preset>` and `from=`/`to=` (index range).
    `window.__demoReady` turns true once every still has rendered or fallen
    back.
* **Engine** (`still/engine.ts`, loaded with `import()` so three.js stays out
  of the page chunk):
  * ONE offscreen WebGL renderer for the app, created on the first still and
    torn down after 15 s without work. Teardown releases the context and drops
    the cached images nobody shows.
  * Renders are queued one at a time. A request whose holders all released it
    before its turn is skipped. A lost context fails the current still (it
    shows a retry), and the next render starts on a fresh renderer.
  * Same staging as the viewer (lights, environment, floor, contact shadow).
    The camera uses the viewer's presets, framed on the figure's bounds over
    the whole loop (`still/camera.ts`); `'three-quarter'` is the clip's hero
    camera.
* **Cache** (`still/cache.ts`): the key is clip, phase, view, body colour,
  tinted muscles with the accent, and pixel size (a 40 px CSS size bucket ×
  the dpr rounded to 1 / 1.5 / 2). Rings, arcs, levels and arrows are SVG, so
  they never cost a render. Entries are reference-counted; an LRU (32 images
  / 24 MB) evicts only unreferenced, finished ones.
* **Equipment in front of the figure**: a still cannot be orbited, so the
  viewer's 22% fade is not used. A GPU probe (`FrontProbe`) finds every mesh
  that covers the near half of the figure from more than 25 cm in front of it.
  Those meshes are drawn as a thin outline of their silhouette with a faint
  fill (`GhostPass`). The outline is depth-tested against the figure and the
  solid equipment, so only the part in front of them (or on open background)
  is stroked; a part behind the body never is.
* **What stays solid** (`still/held.ts`, pure, unit-tested with the real
  props in node):
  * Cables and rope strands are never outlined.
  * Held units: a unit is held when the SURFACE of any of its meshes lies
    within 3.5 cm (`HELD`) of a grip or palm point, or of the prop anchor a
    hand's point contact is tied to. Surface, not vertices: a dumbbell handle
    is a rod with vertices only at its ends. A unit is what was built as one
    part: a dumbbell with its heads, a bar with its sleeves (its plates are a
    separate `userData.occluder` part and can still be outlined), a machine's
    lever with its handles, a cable attachment (`userData.attachment`: the
    rope with its knobs, a handle). Each other mesh of a tower, rack or leg
    press is its own unit, so the rope stays solid and the tower can be
    outlined.
  * Resting meshes: a mesh within 3 cm (`CONTACT_SLACK`, beyond the contact's
    tolerance) of the landmark of one of the clip's `surface` contacts (seat,
    back pad, arm pad, foot platform) stays solid, unless it covers at least
    6% (`REST_COVER`) of the figure's near half on its own (the leg-press
    platform seen from the feet). The leg-press plates are a part of their
    own.
* **Overlay** (`still/overlay.ts`, pure, unit-tested):
  * `highlight`: joint / landmark names get a ring, dashed when the body hides
    the point. Muscle ids are tinted and never get a ring, even `chest` (use
    the `sternum` landmark for a ring).
  * `angle`: the interior angle measured in 3D at an ANGLE_JOINT, rounded to
    5°, drawn as the projected arc with its two rays.
  * `level`: a horizontal line at the shoulder-joint centres, the hip joints,
    or the mean pulley anchor of the clip's cable props, at the depth of the
    figure. A clip with no pulley draws no `pulley` line.
  * `arrow`: a direction in the lifter's own frame. Up / down are world
    vertical. Forward is the heading (the chest normal when lying). In / out
    run along the body's left–right axis.
    * An `in` arrow takes at most 40% of the room before the midline. With too
      little room it is drawn outside the joint, pointing at it.
    * An `out` arrow from a joint that has crossed the midline (crossed hands)
      crosses it too. When it would run into another arrow, it starts past
      that arrow's joint, so the pair leaves the hands outward (← ●● →).
    * An arrow that points almost along the view becomes a depth marker (⊙
      toward the viewer, ⊗ away).
* **Labels** (`still/labels.ts`): angle and level labels are placed by a small
  collision pass, clear of rings, arrows, markers, arcs, other labels and the
  figure's projected bones. Arrows paint above rings.
* **Accessibility**: the still is one `role="img"`, named by the cue text and
  described by what the overlay shows (`still/describe.ts`). Numbers are
  bidi-isolated. Body parts carry the lifter's own side on the limb ("back of
  the left thigh", "גב ירך שמאל"); the Hebrew part names are construct forms,
  so the side word follows the noun.
