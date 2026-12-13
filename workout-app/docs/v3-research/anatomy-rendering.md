# v3 research: anatomy rendering (muscle layer, fibre direction, regional work map)

Area (a) of the v3 request, rendering side only. The regional-work *data* (which part of which
muscle works how much in each exercise) comes from the sibling research; this document says how the
3D viewer should draw it and what shape that data must have.

- Date: 9 December 2026. Research and specification only: no app code, data or tests were changed.
- Code studied: `src/demo3d` on branch `claude/workout-tracking-app-ls1czg` (Spotter v2, three 0.187.0,
  @react-three/fiber 9.8.2).
- Every platform or licence fact below is marked **[verified]** (I checked it myself, in this repo or
  on the primary page) or **[reported]** (seen in search results or a secondary source, primary page not
  reachable from this session). Section 9 lists what is date-sensitive and what could not be checked.

---

## Recommendation (short)

**Build a rig-native "muscle sheet" layer, baked onto the existing skinned mannequin, and do not ship
third-party anatomy meshes.**

1. **Each muscle is defined procedurally** by its origin, insertion and (optional) wrap points, written
   in the rig's own segment frames, plus its architecture (parallel, fan, uni-/bi-/multipennate) and
   its named sub-regions (for example the clavicular, sternocostal and abdominal parts of pectoralis
   major).
2. **At build time each skin vertex gets muscle coordinates (u, v)**: u runs across the muscle (origin
   line), v runs along the fibres from origin (0) to insertion (1). Nothing new is skinned: the
   mannequin stays **one SkinnedMesh, one draw call**, and the 44 clips deform exactly as they do today.
3. **The fragment shader draws the anatomy from (u, v)**: fibre lines along the true fibre direction
   (iso-lines of a per-architecture pattern, anti-aliased, fading out when they get too fine), tendons
   and aponeuroses in a pale tone, grooves at muscle borders, and the **regional work map** read from a
   tiny intensity texture (per muscle, an 8 × 4 grid in (u, v), linearly filtered).
4. **Per frame, the CPU measures each muscle's length** from the solved pose (origin → wrap points →
   insertion). That drives a small, volume-motivated belly bulge and gives a *computed*, honest
   mechanical signal (shortening/lengthening, stretched position) that is kept separate from the
   *cited* activation data.
5. **BodyParts3D (now CC BY 4.0 [reported]) and Gray's 1918 plates (public domain in the US) are used
   only as authoring references** for attachment points, outlines and fibre directions. Z-Anatomy
   (CC BY-SA 4.0 [verified]) is a reference viewer only.
6. **Separate lofted volumetric muscle meshes are deferred**: only as an optional later "showcase" for
   2 to 3 muscles if the owner finds the surface layer too flat after the prototype.

Why: it is the only option that adds **zero deformation risk to the 44 clips, ~0 MB to the APK, no
extra draw calls and a few shader instructions**, while still showing true fibre direction and
sub-muscle intensity. Estimated effort: **prototype (4 muscle groups) 7 to 11 dev-days; full coverage of
the 22 app muscle groups (~40 anatomical muscles) about 17 to 26 dev-days in total.** The two
alternatives cost about 30 to 45 dev-days (separate procedural meshes) and 35 to 60 dev-days (open
assets), and still need the same fibre and region work.

---

## 1. What exists today (from the code)

### 1.1 How clips drive the rig

`clip.frame(t)` (pure function of normalised time) returns a `PoseSpec` (pelvis placement, spine and
neck angles, scapula elevation/protraction, arm and leg specs as grip / reach / FK / planted / free)
and an `effort` 0..1 envelope → `solvePose()` (FK spine in two joints, analytic two-bone IK for the
limbs, forearm twist, hand frames, a small automatic scapulohumeral offset) → `SolvedPose.frames`
(one rigid frame per segment) → `boneFrames()` → 29 `THREE.Bone` matrices set directly
(`MannequinView.setPose`) → GPU linear blend skinning (LBS) of one geometry. `ClipScene` does this in
`useFrame`, with no React re-renders; `effort` feeds the muscle glow (`uEffort`). Files:
`clips/types.ts`, `clips/evaluate.ts`, `rig/pose.ts`, `rig/body.ts`, `rig/mannequin-view.ts`,
`scene/ClipScene.tsx`.

### 1.2 The mesh and its current muscle highlighting

Measured in this session by building the geometry in a scratch Vitest run **[verified]**:

| Quantity | Value |
| --- | --- |
| Vertices | 39,455 |
| Triangles | 75,864 (includes the two collapsed spare hand shapes per side) |
| Bones | 29 |
| Draw calls for the figure | 1 (`SkinnedMesh`, `MeshStandardMaterial` + `onBeforeCompile`) |
| Vertex + index data | ~4.1 MB (`position, normal, color, skinIndex, skinWeight, aMusIdx, aMusW`) |
| Geometry build time | 349 ms in Node/jsdom on this container (not measured on a phone) |

Muscles today (`rig/body.ts`): ~55 hand-placed surface **patches** (centre as height + angle on the
torso or limb, half-width, half-height, tilt, relief amplitude). Each patch both sculpts the surface
(displacement along the normal) and writes soft per-vertex weights for one of the 22 app `MuscleId`s
(top 4 per vertex in `aMusIdx` / `aMusW`). The shader reads `uniform float uPrim[22]` and
`uSec[22]`, tints primary/secondary muscles, adds an effort-driven glow and a rim light. Highlights
fade in `tick()`. Two regional ids already exist for the chest (`chest`, `upper-chest`).

The **still engine** (`still/engine.ts`, cue diagrams) renders the same `MannequinView` offscreen, so
anything added to `MannequinView` also appears in the stills.

### 1.3 Rig limits that matter for anatomy

- **No scapular rotation.** The `Girdle` frame is the thorax orientation translated to the shoulder
  socket (elevation, protraction and a small rhythm offset above ~80° of arm elevation). Upward
  rotation and tilt of the scapula are not modelled, so trapezius, serratus anterior, rhomboids and pec
  minor cannot have honest lines of action or lengths without an extra frame (section 6.4).
- Spine in two joints (lumbar, thorax); no clavicle; no rib-cage motion.
- Bind pose: standing, arms 10° abducted. Limbs are single continuous lathes blended across the elbow
  and knee; the forearm twist is spread over four bones.

### 1.4 Size and loading today

Local `dist/` (built 9 Dec 2026) **[verified]**: whole web build 4.1 MB; three.js chunk 945 KB
(246 KB gzipped); `DemoCanvas` chunk 263 KB (85 KB gzipped). The 3D code is lazy-loaded.

### 1.5 One scaling problem to fix regardless of the option

The per-muscle `uniform float` arrays do not scale. Many GLSL implementations pad each array element
of a `float` array to a full vec4 slot, and WebGL2 only guarantees 256 vertex and 224 fragment
uniform vectors [reported: webgl2fundamentals, Cesium docs]. Two arrays of ~80 regions × 2 sides
would approach that floor. Any option should move per-region values to a **data texture** (fragment
side) and pack per-muscle per-frame values into `vec4` arrays (vertex side).

---

## 2. The request as renderer requirements

| # | Requirement | Source |
| --- | --- | --- |
| R1 | Recognisable anatomical muscles with borders, tendons and aponeuroses | owner: "anatomical muscle layer" |
| R2 | Visible fibre direction, correct for fan and pennate muscles | owner: "fiber direction" |
| R3 | Regional intensity inside a muscle (e.g. upper vs lower chest) | owner: "regional work-intensity map" |
| R4 | Works in all 44 clips with no new deformation artefacts | v2 quality bar, 44 clips |
| R5 | Offline, small APK, smooth in the Android WebView | sideloaded Capacitor APK |
| R6 | Biomechanically honest: no invented precision, evidence shown | owner: "maximal biomechanical accuracy" |
| R7 | Same look in the cue stills; Hebrew-first labels with English | v2 still engine, RTL app |

---

## 3. Options evaluated

### 3.1 Option 1: procedural per-muscle meshes lofted between landmarks

**What it is.** For each muscle, a separate mesh lofted from its origin line to its insertion (through
wrap points), with a cross-section profile (thick belly, thin tendons). Fibre direction comes "free"
from the loft parameter (the loft's long axis is the fibre for parallel muscles), drawn as stripes on
flow-line UVs or as an anisotropic highlight; regions are vertex colours or mask channels. Two
deformation sub-variants:

- **1a, LBS**: bake bone weights onto the muscle meshes like the skin.
- **1b, line-of-action re-lofting on the GPU**: each muscle's centre curve is rebuilt every frame from
  its current origin, wrap and insertion points (a small float texture, ~4 points × ~120 bands); the
  vertex shader places each vertex on the curve and scales the cross-section by
  sqrt(rest length / current length) (constant volume). This is how musculoskeletal models represent
  fan muscles: pectoralis major, deltoid and latissimus are split into 3 bands each in the Holzbaur
  upper-limb model [reported], and lines of action differ between sub-regions in cadaver work
  [reported].

**Visual quality.** The best at close range: real depth, layered superficial and deep muscles, a real
contraction bulge (1b). But an écorché only looks right with **bones visible between the muscles**
(clavicle, sternum, iliac crest, patella, the subcutaneous tibia, olecranon) and with muscles that
**fill the body envelope**; otherwise holes show "nothing" inside. Hiding the clay skin changes the
silhouette between modes; a translucent skin adds a second pass, sorting problems and overdraw.

**Deformation in the 44 clips.** 1a inherits LBS problems exactly where it matters (shoulder fans in
pull-up, pulldown, overhead press, hanging leg raise, overhead triceps extension). 1b follows lines of
action correctly but its straight or spline bands can cut into the rib cage and into each other, so it
needs analytic wrap surfaces (a thorax ellipsoid, as OpenSim models use) and an interpenetration test
per clip. Either way, a new geometry layer must pass a fresh visual QA of 44 clips × 3+ views.

**APK and offline.** Small: definitions in TypeScript, meshes built at runtime (or ~0.5 to 2 MB if
precomputed and quantised). Fully offline.

**Mobile GPU.** About 40 muscles × 2 sides × 800 to 1,500 triangles = +64k to +120k triangles, so
~140k to 200k in total (2 to 2.5× today's vertex work). One merged skinned mesh keeps it to +1 draw call
(+2 with a translucent skin). Probably fine on the owner's phone, marginal on low-tier devices
(`detectQuality()` already treats ≤4 cores or ≤4 GB as 'low').

**Effort.** 30 to 45 dev-days, most of it in authoring 40 shapes, the bone/landmark layer and
per-clip QA; fibre and region work is the same as in the recommended option.

### 3.2 Option 2: open-licence anatomy assets

| Asset | Licence | What it is | Fit for us |
| --- | --- | --- | --- |
| **BodyParts3D** (DBCLS) | **CC BY 4.0** per the DBCLS licence page, updated 2025-02-27 [reported]; older releases and the OBJ file comments say **CC BY-SA 2.1 Japan** [reported] | OBJ surface meshes of an adult male, segmented from the TARO 2 mm full-body MRI voxel set (NICT); 95 % and 99 % polygon-reduced sets; FMA-keyed parts, including the clavicular, sternocostal and abdominal parts of pectoralis major [reported] | Excellent **reference**. As runtime geometry: MRI-derived (2 mm voxels), a different body from ours, static, no fibre information |
| **Z-Anatomy** | **CC BY-SA 4.0** for its code and content; some bundled third-party models are **CC BY-NC-SA 4.0 / CC BY-NC 4.0** (inner ear, kidney; not muscles) [verified, GitHub README] | Blender application template derived from BodyParts3D, cleaned and labelled (definitions from Wikipedia). One forum report puts the file at ~197 to 261 MB; activity status is disputed [reported] | Good reference viewer. As runtime geometry: same issues as BodyParts3D plus share-alike on anything adapted |
| **MyoSim / MyoSuite** | **Apache 2.0** [verified, GitHub README] | MuJoCo musculoskeletal models (MyoArm 63, MyoLeg 80, MyoTorso 210, MyoFullBody 416 muscles), built with MyoConverter from OpenSim models [reported] | Muscle **paths** (attachment and wrap sites), not surfaces. A possible numeric source for attachment points and lengths |
| **OpenSim models** (Holzbaur 2005 upper limb, Rajagopal 2016 full body) | Not confirmed: SimTK pages unreachable from this session | Hill-type muscle paths with via points and wrap surfaces | Same as MyoSim; check licences before copying numbers |
| **SKEL** (Keller et al. 2023) | Non-commercial scientific research only [reported] | Biomechanical skeleton fitted to SMPL; no muscles | Excluded (licence, no muscles) |
| Commercial models (e.g. CGTrader anatomy kits) | Royalty-free store licences, vary per item | Artist-made écorchés | Not evaluated in depth: unknown accuracy, redistribution limits; no reason to pay given option 3 |

**Licences and share-alike for a privately sideloaded app.** Creative Commons obligations (attribution,
and for BY-SA, licensing adapted material under BY-SA) are triggered when you **Share**, which CC 4.0
defines as providing the material *to the public* [reported, CC legal code]. Building an APK for the
owner's own phone is not obviously "to the public"; but this repo's CI builds the APK on GitHub and the
Vite config is set up for GitHub Pages, so if the repository or a Pages build is public, the files are
being shared. Then: BodyParts3D (CC BY 4.0) needs an attribution line and a licence link; Z-Anatomy
(BY-SA 4.0) additionally requires our modified meshes to be BY-SA. Creative Commons treats a
collection (an unmodified SA work placed alongside unrelated material) as not an adaptation, so the
app's code would not have to become BY-SA, while the retargeted meshes themselves would [reported, CC
wiki; CC does not give legal advice]. Licences are therefore **not the deciding factor**; quality and
fit are. Avoid the NC parts of Z-Anatomy entirely.

**Mesh quality.** Real anatomical shapes, but segmented from 2 mm MRI voxels: stair-stepped, noisy
surfaces at full resolution and shape loss at the strongest reductions [reported: the DBCLS README
warns that the 1 % set may not preserve shape]. Expect manual remeshing per muscle.

**Retargeting and skinning to our rig.** The hardest part. The anatomy is a different body
(proportions and posture) from our 178 cm Winter/Drillis–Contini mannequin, so every muscle must be
non-rigidly registered to our surface, then given bone weights (heat or geodesic weights), then fixed
in 44 clips. Anatomical muscle meshes are known to collapse under LBS across joints (no dual-quaternion
skinning in three.js core [verified, three 0.187 source]). If the skin is kept, the anatomy will poke
through or float under our stylised clay surface; if it is hidden, the figure changes shape between modes.

**APK and offline.** Not measured (the DBCLS host was unreachable). Estimate: 80 superficial muscles
at 1k to 2k triangles each → 100k to 160k triangles → roughly 3 to 15 MB as glTF before compression.
A meshopt decoder costs 29 KB of JS and a Draco decoder 286 KB of WASM [verified, local
`node_modules/three/examples/jsm/libs`]. Loading from the APK works offline, but large GLBs in mobile
WebViews have crashed in third-party reports (45 MB on iOS, ~20 MB with Babylon) [reported].

**Mobile GPU.** Same or heavier than option 1 (more triangles, irregular meshes).

**Effort.** 35 to 60 dev-days (Blender pipeline, registration, weights, clip QA, attribution), and the
fibre directions and regions still have to be authored on top.

### 3.3 Option 3 (recommended): rig-native muscle sheets baked onto the existing skin

**What it is.** The muscle *definitions* of option 1 (origin, wrap and insertion points in segment
frames; architecture; sub-regions), but used to **parameterise the existing skin** instead of
generating new geometry. Each skin vertex that lies over a muscle gets the muscle's (u, v) coordinates.
The fragment shader turns (u, v) into fibre lines, tendon zones, borders and the heat map. Relief comes
from the same definitions (a belly thickness profile baked along the normal, replacing today's
hand-placed patches), and an optional bulge comes from the per-frame muscle length. Details in
section 4.

**Visual quality.** An "anatomical atlas painted and carved into the mannequin" look: crisp per-pixel
fibre lines (resolution independent of vertex density), true fan convergence (pec, lats, traps) and
feather patterns (rectus femoris, deltoid), clear sub-region heat. It lacks a real cut-away and real
layering: deep muscles are shown as dashed outlines on the surface above them, clearly labelled
"deep" (section 4.6).

**Deformation in the 44 clips.** No new risk: the layer is the same vertices, the same weights, the
same bones. Stripes stretch with the skin exactly as the clay does today. The optional bulge is a few
millimetres along the normal, applied in the bind space, and must still pass the existing contact
validation (hands on handles, back on pads).

**APK and offline.** Muscle definitions in TypeScript, about 20 to 40 KB minified (estimate); the bake
runs at runtime in the lazy 3D chunk (estimate +100 to 250 ms on a phone on top of today's build; can
move to a build-time binary of ~0.3 to 0.4 MB if measured too slow). No new runtime assets.

**Mobile GPU.** Same 75,864 triangles and 1 draw call. Per vertex: +24 to 32 bytes of attributes
(~+1 MB of GPU memory). Per fragment: 1 to 2 texture fetches and roughly 30 to 40 ALU operations for
two muscles' stripes, border and heat, which is small next to the PBR lighting already paid. Stripe
maths needs `highp` in the fragment shader (u × 40 at `mediump` wobbles); three.js requests `highp`
by default and OpenGL ES 3.0 requires `highp` float support in fragment shaders, but check on the
device.

**Effort.** Prototype 7 to 11 dev-days, full 17 to 26 dev-days (section 7.4).

### 3.4 Side-by-side

| Criterion | 1 Procedural meshes | 2 Open assets | **3 Sheets on the skin** |
| --- | --- | --- | --- |
| Look, far (phone, figure ~300 px tall) | Very good | Good after remeshing | **Very good** (stripes fade to tone cleanly) |
| Look, close-up | **Best** (real depth) | Good to very good | Good (flat layering, deep muscles as outlines) |
| Fibre direction | Authored (loft axis + patterns) | None in the data: authored anyway | **Authored, per-pixel, fan and pennate** |
| Sub-muscle regions | Vertex masks | FMA parts for some muscles | **(u, v) grid, data-driven, no rebake** |
| New deformation risk in 44 clips | High (1a) / medium (1b) | Highest | **None** (bulge optional) |
| APK growth | ~0 to 2 MB | ~3 to 15 MB (est.) | **~0** |
| GPU cost | +64k to 120k tris, +1 to 2 calls | +100k to 160k tris, +1 to 2 calls | **+0 tris, +0 calls, small shader cost** |
| Licence work | None | Attribution; BY-SA for Z-Anatomy | **None** (reference use only) |
| Effort | 30 to 45 dev-days | 35 to 60 dev-days | **17 to 26 dev-days** |
| Upgrade path | n/a | n/a | The same definitions can later loft option-1 meshes for a showcase |

Other ideas considered and rejected: a full **texture-painted atlas** (needs UVs on every loft and
texture seams at the torso/arm boundary, which (u, v) on vertices avoids); **anisotropic sheen as the
main fibre cue** (MeshPhysicalMaterial has `anisotropy` / `anisotropyRotation` in three 0.187
[verified], but the effect is subtle at phone size and the physical material is costlier; keep it as an
optional 'high'-tier extra, with fibre tangents as the `tangent` attribute); **BatchedMesh** for
per-muscle meshes (no skinning support in three 0.187 [verified, source has no skinning code]);
**WebGPU** (Android WebView shipping was planned for WebView 146 in the blink-dev intent of January
2026 [reported]; the app is WebGL2-based and nothing here needs WebGPU).

---

## 4. Recommended design in detail

### 4.1 Muscle definition (data model sketch)

```ts
type SegmentId = /* rig/pose.ts */ 'pelvis' | 'lumbar' | 'thorax' | 'lGirdle' | 'lUpperArm' | /* … */ string

/** A polyline of attachment points in one segment's local frame (bind pose), ordered along u. */
interface Attachment { seg: SegmentId; pts: [number, number, number][] }

type Architecture =
  | { type: 'parallel' | 'fusiform' | 'fan' }
  | { type: 'unipennate'; pennationDeg: number }
  | { type: 'bipennate'; pennationDeg: number; raphe: number }          // u of the central tendon
  | { type: 'multipennate'; pennationDeg: number; raphes: number[] }    // u of internal tendons

interface MuscleDef {
  id: string                       // 'pec-major'
  side: 'l' | 'r'                  // definitions are authored once and mirrored
  layer: 'superficial' | 'deep'
  origin: Attachment               // u = 0 → 1 along this line
  insertion: Attachment            // same u direction
  via?: Attachment[]               // wrap points (e.g. over the rib cage, behind the greater trochanter)
  architecture: Architecture
  tendon: { proximal: number; distal: number }   // fraction of v that is tendon / aponeurosis
  belly: { thickness: number; peakV: number }     // relief profile (metres, where along v it peaks)
  regions: { id: RegionId; u: [number, number]; v?: [number, number] }[]   // named sub-regions
  appMuscle: MuscleId | MuscleId[] // mapping to the v2 22-id list (back-compat, weekly volume)
  crosses: JointId[]               // joints it spans → length and moment-arm checks
  fibreLines: number               // illustrative line count (not a fascicle count)
  bulge?: number                   // 0 = none; scales the length-driven belly bulge
  refs: string[]                   // where the placement was checked (plate, BodyParts3D part, paper)
}
```

The attachment points live in the same segment frames that `landmarks.ts` and the validator already
use, so origins move with the pose for free.

### 4.2 Bind-time bake: (u, v) per vertex

1. Transform every `Attachment` to bind-world with `REST_FRAMES`.
2. For a given u, the **fibre path** `F_u(v)` is a centripetal Catmull-Rom curve through
   `origin(u) → via_k(u) → insertion(u)`, parameterised by arc length (v ∈ [0, 1]). Points are then
   **projected onto the skin** (nearest surface point along the local normal), so the sheet lies on
   the body surface and works across the separate torso and arm/leg lofts (no shared topology needed).
3. For each skin vertex near the sheet (bounding-box culled), find the (u, v) of the closest sheet
   point: coarse grid (e.g. 33 × 65) then 2 to 3 Gauss-Newton steps. Accept if the distance is under a
   tolerance and the vertex normal faces the same way as the sheet normal (so the front muscle never
   paints the back).
4. Keep the **two** strongest muscles per vertex with soft weights near borders:
   `aMusId: vec2`, `aMusW: vec2`, `aMusUV: vec4 (u0, v0, u1, v1)`.
5. Bake the **relief**: displacement along the normal from `belly.thickness × profile(u, v)`, with a
   slight groove at borders. This replaces today's hand-placed muscle patches (keep the bony-landmark
   patches).
6. Optional refinement where a part is one connected mesh: smooth u and v with a few iterations of a
   cotangent-Laplacian solve inside the muscle outline. This is the surface version of Choi and
   Blemker's finding that muscle fascicle arrangements are well represented by a Laplacian (rotation-
   and divergence-free) vector field between the attachment areas [reported, PLoS ONE 2013].

Validation hooks write per-muscle statistics (vertex count, area, u/v coverage) for the tests in 6.3.

### 4.3 Fibre direction in the shader

Fibres are iso-lines of a pattern function `s(u, v)` drawn as anti-aliased lines:

| Architecture | Pattern `s(u, v)` | Examples |
| --- | --- | --- |
| parallel, fusiform, fan | `u` | rectus abdominis, biceps, sartorius; pec major, lats, trapezius (convergence comes from the geometry) |
| unipennate | `u + k·v`, `k = tan(α)·L/W` | vastus lateralis, semimembranosus |
| bipennate | `|u − c| + k·v` | rectus femoris |
| multipennate | triangle wave over the raphes `c_i`, `+ k·v` | middle deltoid |

`L` and `W` are the sheet's bind-pose length and width (computed at bake time); α comes from
architecture tables (for example Ward et al. 2009 for the lower limb, 27 muscles from 21 cadaver limbs
[reported]). Line drawing follows the usual derivative-based method (`fwidth` of `s·N` sets the line
width and the fade), as in Golus's "best darn grid shader" write-up [reported]: when lines would be
closer than ~3 px, they fade into the average tone instead of aliasing. Tendon zones (`v < tendon.proximal`
or `v > 1 − tendon.distal`) use a pale, glossier tone with finer lines. Borders: a thin groove where
`u` approaches 0 or 1, or where the two muscle weights are equal.

Colour in **anatomy mode** is a muscle red-brown with lighter tendons (not the clay); in **work mode**
the anatomy is desaturated and the heat ramp goes on top (4.4). An optional fibre sheen for the 'high'
tier: a fibre tangent attribute (the on-surface derivative of the sheet along v) feeding
MeshPhysicalMaterial anisotropy, measured before it is enabled.

### 4.4 Regional work map

- **Intensity atlas texture**: one 8 (u) × 4 (v) tile per muscle per side, ~80 tiles → an 80 × 32
  RGBA8 `DataTexture`: R = work level (0..1), G = evidence grade, B = stabiliser flag, A = deep flag.
  Sampled with LINEAR filtering in (u, v), so sub-regions meet with soft, coarse borders (the data is
  never that precise). Switching exercise rewrites ~10 KB; no shader change, no rebake.
- **Rasterising the data**: each `RegionalWorkMap` entry (section 5) paints its region's (u, v) box in
  its muscle's tile. A muscle without regional evidence gets one uniform value (no invented gradient).
- **Colour**: a single-hue sequential ramp from the muscle tone to the accent (`--accent`, default
  `#FF6A2B`), 4 visible steps for the 4 levels; lightness carries the order, so it survives colour-blind
  simulation. No rainbow.
- **Uncertainty**: regions with weak or contested evidence get a screen-space diagonal hatch (distinct
  from the fibre lines) and a lighter tint; the legend says "relative effort in this exercise, not EMG".
- **Timing**: today's single `effort` envelope becomes per-muscle: glow while *that* muscle is
  shortening under load (computed, 4.5), softer while lengthening, none when its work level is 0.
  Labelled "illustrative timing" in the legend.
- **Back-compat**: the v2 `MuscleHighlight { primary, secondary }` is mapped onto the atlas (primary =
  level 3 on all of a group's regions, secondary = level 1.5), so the exercise page, focus mode and cue
  stills keep working before the data exists.

### 4.5 Per-frame mechanics (CPU)

For each defined muscle, every frame: transform its origin, via and insertion points (one point per
end is enough, at the middle u) with the current `SolvedPose.frames`, take the polyline length `L`,
store `L / L_rest` and `dL/dt` in a packed `vec4` uniform array (80 muscles → 20 vec4). Cost: a few
hundred multiply-adds per frame. Uses:

- **Bulge** (vertex shader, before skinning): `normal × belly(u, v) × bulge × clamp(sqrt(L_rest / L) − 1, −0.1, 0.25)`,
  only for muscles flagged `bulge` (biceps, triceps, deltoid, quadriceps, calves). Constant-volume
  motivation; documented as an approximation.
- **Honest signals** (6.2): whether a biarticular muscle is at long or short length in the clip's
  bottom position; whether each "primary" muscle shortens during the clip's concentric phase.
- **Dev overlay**: lines of action (origin → via → insertion polylines) and a length read-out in the
  dev harness only, as `LineSegments` (+1 draw call, dev only).

### 4.6 Deep muscles

Brachialis (partly visible laterally), vastus intermedius, biceps femoris short head, soleus (visible
at the sides of the shank), rhomboids, iliopsoas, internal oblique, pec minor, rotator cuff: their sheets
are projected to the skin like the others but drawn **only as a dashed outline with a faint fill when
highlighted**, under a "deep" label, never as if they were on the surface. If the owner wants real
cut-aways later, these are the first candidates for option-1 meshes.

### 4.7 Modes and API

`DemoCanvas` and `PoseStill` get one new prop, for example `anatomy?: 'clay' | 'muscles' | 'work'`
(default `'clay'`, today's look), and the work map arrives as data (`workMap?: RegionalWorkMap`) next to
the existing `highlight`. The still cache key must include the mode. Hebrew and English region labels
come from the atlas (section 5.1) through the existing i18n.

### 4.8 Performance budget and how to measure it

| Budget | Target | How |
| --- | --- | --- |
| Draw calls for the figure | unchanged (1) | `renderer.info.render.calls` in the dev harness |
| Frame time while playing | ≤ +1.5 ms vs clay at DPR 1.6, steady frame rate on the owner's phone | Chrome remote debugging of the WebView, performance panel |
| Shader compile | ≤ 150 ms on the phone | time to first frame after switching mode |
| Bake | ≤ 200 ms on the phone, or move to a build-time binary | `performance.now()` around the bake, logged in dev |
| GPU memory | ≤ +1.5 MB | attribute sizes |
| Lazy 3D chunk | ≤ +40 KB gzipped | `npm run build` sizes |
| Uniforms | stay well under 256 vertex / 224 fragment vectors | data texture for regions, packed vec4 for muscle state |

### 4.9 Size and offline

Nothing to download, nothing in `public/`, nothing new in the APK beyond code. Offline by
construction. If the bake is precomputed later: one quantised binary (u, v as `Uint16`, ids as `Uint8`)
of ~0.3 to 0.4 MB (estimate), imported as an asset in the lazy chunk.

---

## 5. Data the renderer needs per exercise (contract with the regional-work research)

### 5.1 Region atlas v0 (single source of region ids)

The sibling research should use these ids (or tell us its own so we align before building). `u`
ranges are the authoring proposal; they are checked against references in P1/P2.

| Region id | Anatomical part | v2 `MuscleId` | Layer | Architecture | Sub-region in (u, v) |
| --- | --- | --- | --- | --- | --- |
| `pec-major.clavicular` | Pectoralis major, clavicular part | upper-chest | sup. | fan | u 0 to 0.3 (u from cranial to caudal edge) |
| `pec-major.sternocostal` | sternocostal part | chest | sup. | fan | u 0.3 to 0.85 |
| `pec-major.abdominal` | abdominal part | chest | sup. | fan | u 0.85 to 1 |
| `serratus-anterior` | Serratus anterior | (none in v2) | sup. | fan | whole |
| `deltoid.anterior` | Deltoid, anterior part | front-delts | sup. | parallel | whole |
| `deltoid.lateral` | Deltoid, middle part | side-delts | sup. | multipennate | whole |
| `deltoid.posterior` | Deltoid, posterior part | rear-delts | sup. | parallel | whole |
| `biceps.long` / `biceps.short` | Biceps brachii heads | biceps | sup. | fusiform | per head |
| `brachialis` | Brachialis | brachialis | deep (lateral strip visible) | parallel | whole |
| `brachioradialis` | Brachioradialis | forearms | sup. | fusiform | whole |
| `forearm.flexors` / `forearm.extensors` | Forearm flexor / extensor groups | forearms | sup. | pennate (group) | whole |
| `triceps.long` / `triceps.lateral` / `triceps.medial` | Triceps heads | triceps | sup. / sup. / mostly deep | pennate | per head |
| `lats.upper` / `lats.middle` / `lats.lower` | Latissimus dorsi, thoracic to iliac fibres | lats | sup. | fan | u thirds along the origin line |
| `teres-major` | Teres major | lats | sup. | parallel | whole |
| `trapezius.upper` / `.middle` / `.lower` | Trapezius parts | traps | sup. | fan | u ranges along the origin line |
| `rhomboids` | Rhomboid major and minor | upper-back | deep | parallel | whole |
| `infraspinatus` / `teres-minor` | Rotator cuff, posterior | upper-back | sup. | pennate | whole |
| `erector-spinae.thoracic` / `.lumbar` | Erector spinae | lower-back | sup. (under fascia) | parallel | v ranges |
| `rectus-abdominis.upper` / `.lower` | Rectus abdominis | abs | sup. | parallel (tendinous intersections) | v ranges |
| `external-oblique` / `internal-oblique` | Obliques | obliques | sup. / deep | parallel | whole |
| `gluteus-maximus.upper` / `.lower` | Gluteus maximus | glutes | sup. | parallel | u halves |
| `gluteus-medius`, `tensor-fasciae-latae` | Hip abductors | abductors | sup. | fan / parallel | whole |
| `iliopsoas`, `sartorius` | Hip flexors | hip-flexors | deep / sup. | parallel | whole |
| `rectus-femoris` | Rectus femoris | quads (+ hip-flexors) | sup. | bipennate | v thirds (proximal / mid / distal) |
| `vastus-lateralis` / `vastus-medialis` / `vastus-intermedius` | Vasti | quads | sup. / sup. / deep | unipennate | v thirds |
| `biceps-femoris.long` / `.short` | Biceps femoris | hamstrings | sup. / deep | pennate | v thirds |
| `semitendinosus` / `semimembranosus` | Medial hamstrings | hamstrings | sup. | fusiform / unipennate | v thirds |
| `adductor-magnus` / `adductor-longus` / `gracilis` | Adductors | adductors | sup. (partly) | various | whole |
| `gastrocnemius.medial` / `.lateral`, `soleus` | Triceps surae | calves | sup. / sup. / partly deep | pennate | whole |

### 5.2 The per-exercise work map

```ts
type RegionId = string   // from the atlas above; a contract test rejects unknown ids

type WorkLevel = 0 | 1 | 2 | 3            // none / low / moderate / high, RELATIVE within this exercise
type Evidence = 'A' | 'B' | 'C' | 'D'     // A: several direct studies agree; B: one direct study or mixed;
                                           // C: mechanics-based inference (moment arm, length); D: expert opinion only
type Basis = 'emg' | 'mfmri' | 'hypertrophy' | 'moment-arm' | 'length' | 'expert'

interface RegionalWorkMap {
  exerciseId: string               // ExerciseDef.id (its `animation` names the clip)
  variant?: string                 // must describe the set-up the CLIP shows (e.g. 'incline-30', 'grip-1.5x-biacromial')
  regions: {
    region: RegionId
    side?: 'l' | 'r' | 'both'      // default 'both'; one-arm row, Bulgarian split squat
    work: WorkLevel
    evidence: Evidence
    contested?: boolean            // studies disagree → hatched
    basis: Basis[]
    phase?: 'concentric' | 'eccentric' | 'isometric' | 'stretched' | 'all'
    sources: string[]              // DOI or URL; required when the level differs within one muscle
    note?: { he: string; en: string }
  }[]
  stabilisers?: RegionId[]         // drawn as outline only
}
```

Rules the renderer relies on:

1. **Ordinal, not percent.** Four levels, relative inside the exercise. The literature rarely supports
   more (for example, a 45° incline shifted EMG activity toward the clavicular head in a high-density
   EMG study and in an acute one-session study of 13 men [reported]; competitive lifters showed no head
   difference across flat, incline and decline in another study [reported]; and clavicular and
   sternocostal growth were similar after 12 weeks of pec-deck training in 15 untrained men
   [reported]). Such a muscle gets `contested: true`.
2. **Uniform unless sourced.** A muscle with no regional source gets one level for all its regions.
3. **Variant must match the clip.** If the data describes a different set-up from what the clip shows
   (grip, bench angle, stance), the renderer shows the group-level highlight instead.
4. **Derived v2 fields.** `primary` = regions at level 3, `secondary` = levels 1 to 2, mapped through
   `appMuscle`; weekly-volume counting and the v2 highlight stay unchanged.

---

## 6. Keeping it biomechanically honest

### 6.1 Three kinds of claims, shown differently

| Claim | Confidence | Where it comes from | How it is shown |
| --- | --- | --- | --- |
| **Anatomy**: where a muscle is, its attachments, its fibre direction | High | Atlases (Gray's plates, BodyParts3D), architecture tables | Anatomy mode, always on in work mode |
| **Mechanics**: muscle length and shortening in this clip, which joints it crosses | Medium (rig is simplified) | **Computed** from the rig each frame (4.5) | Timing of the glow; dev overlay; checks in 6.3 |
| **Physiology**: how much each region works | Variable | **Cited** in the work map, with evidence grade | Heat levels, hatching for contested or weak evidence, legend and sources list |

Computed and cited values are never blended into one number. A good example of why the split helps:
growth differences in the literature often follow **muscle length** (seated vs prone leg curl gave
more growth in the biarticular hamstrings, +14 % vs +9 % whole-hamstrings volume [reported, Maeo
2021]; overhead vs neutral-arm elbow extension gave ~1.5× more triceps long-head growth [reported,
Maeo 2023]). The rig can *compute* that the triceps long head and the biarticular hamstrings are long
in those clips; the work map then *cites* the growth result. The viewer can show both, side by side,
without pretending the rig measures activation.

### 6.2 What is computed, and its limits

- Muscle-tendon length from origin, via and insertion points: approximate (polyline wraps, no wrap
  surfaces in v3). Good enough for sign and rough magnitude; not for force or moment-arm numbers shown
  to the user.
- Shortening velocity sign from frame to frame: reliable for muscles whose attachments are on rigid
  segments the rig models well (elbow, knee, hip, ankle; shoulder flexion/extension).
- **Not honest without rig work**: trapezius, serratus anterior, rhomboids and pec minor lengths (no
  scapular rotation, see 6.4). For these, show cited work levels only and no length-based timing.

### 6.3 Automated checks (in the style of the existing `validate.test.ts` and coverage tests)

1. Atlas coverage: every v2 `MuscleId` maps to at least one region; every region has a `MuscleDef`.
2. Bake sanity: each muscle covers at least N skin vertices on each side; u and v within [0, 1]; no NaN;
   left and right mirror within tolerance.
3. Fibre direction: for 8 or more check points per muscle, the on-surface fibre direction is within
   ±15° of a reference direction recorded from the anatomical references (fixture file), and fan
   muscles converge toward their insertion.
4. Data contract: every `RegionalWorkMap` region id exists; non-uniform levels inside one muscle have at
   least one source; every exercise with a clip has a map or falls back to its v2 highlight.
5. Mechanics consistency: in each clip, every region at level 3 whose muscle crosses the moving joint
   shortens during that clip's concentric phase, unless it is marked `isometric` or as a stabiliser.
   A failure flags either the data or the definitions for review (it does not auto-correct either).
6. Regression: the existing contact and validation tests pass with the bulge on.

### 6.4 Rig improvement for the shoulder (muscle layer only)

Add a **scapula frame used only by the muscle layer** (not by skinning, so no clip changes): upward
rotation from humeral elevation, plus the existing protraction and elevation inputs. The classic
description is a 2:1 glenohumeral to scapulothoracic ratio (Inman 1944), but 3D bone-pin studies show
the rhythm is variable and nonlinear (e.g. 2.34:1 over the whole arc, ranging widely by increment)
[reported]. Use a published curve (for example McClure et al. 2001, bone-pin 3D kinematics [reported])
and label scapular muscle lengths as approximate. Moving the skinning girdle onto this frame is a
separate, later decision because it changes the skin in every overhead clip.

### 6.5 Visual references and labelling

- Authoring references: Gray's Anatomy (1918 US edition; public domain in the US, possibly not
  elsewhere, per Wikimedia Commons [reported]) and BodyParts3D renders (CC BY 4.0 [reported]; credit
  it in the about screen if any outline is traced from it).
- In-app wording: "Relative effort in this exercise (not EMG)", "Deep muscle, shown on the surface",
  evidence badge per region (Strong / Moderate / Limited / Contested), sources list under the viewer.
- Never show sub-region borders sharper than the data; never animate fake EMG flicker.

---

## 7. Prototype plan

### 7.1 P0: infrastructure (2 to 3 dev-days)

`MuscleDef` types and mirroring; sheet evaluation and bake (4.2); `aMusId / aMusW / aMusUV` attributes;
data texture for region intensities (and moving today's `uPrim/uSec` into it); packed per-muscle state
uniforms; the three modes; dev-harness toggles and a lines-of-action overlay; still-engine cache key.

### 7.2 P1: first muscle groups (5 to 8 dev-days)

| Group | Why it goes first | Clips that exercise it |
| --- | --- | --- |
| **Pectoralis major** (3 parts) | Fan fibres; crosses the torso/arm seam; the owner's own upper vs lower chest example | flat, incline, decline barbell bench; DB bench; incline DB; cable crossover; pec deck; push-up; dip |
| **Deltoid** (3 parts) | Multipennate middle head; the hardest overhead deformation | standing and seated overhead press, lateral raises, face pull, reverse fly |
| **Triceps** (3 heads) | Biarticular long head: length changes with shoulder angle (honesty test) | pushdown, overhead cable extension, skull crusher, dip, bench |
| **Quadriceps** (RF, VL, VM; VI as deep outline) | Bipennate RF, unipennate vasti; the leg lathe | back squat, leg press, leg extension, Bulgarian split squat |

### 7.3 P1 acceptance criteria

1. **Coverage**: the four groups are baked on both sides; outlines match the reference within ~1 cm at
   the bind pose; u and v valid on all covered vertices.
2. **Fibre direction**: the check-point test (6.3 #3) passes; the pec fan converges to the humeral
   insertion; the middle-deltoid multipennate and rectus femoris feather patterns are visible at the
   three-quarter close-up.
3. **Continuity**: fibre lines continuous across the torso/arm boundary (offset under one line width at
   the default zoom) in the bind pose and at the bottom of the bench press.
4. **Deformation**: contact sheets of all 44 clips × front / side / three-quarter in `muscles` mode show
   no artefact that clay mode does not already have; bulge ≤ 6 mm; existing contact tests pass.
5. **Work map**: flat vs incline bench differ only as the cited data says (with `contested` hatching if
   the studies disagree); legend, evidence badges and labels in Hebrew and English; the 4 levels remain
   distinguishable in a deuteranopia simulation.
6. **Performance** (4.8): no extra draw call; ≤ +1.5 ms frame time at DPR 1.6 on the owner's phone;
   bake ≤ 200 ms; compile ≤ 150 ms.
7. **Size**: lazy 3D chunk ≤ +40 KB gzipped; no new runtime assets.
8. **Honesty**: the computed triceps long-head length is longer in the overhead extension clip than in
   the pushdown clip; the rectus femoris concentric ΔL / L_rest in the leg-extension clip is at least
   about 2× the back squat's, and |ΔL / L_rest| through the squat stays under about 5 % (the hip and knee
   changes cancel); the mechanics-consistency check (6.3 #5) runs on the P1 clips and every failure is
   explained. *(Corrected 9 Dec 2026 after review: an earlier version compared lengths "at equal knee
   angle" with the sign reversed. At an equal knee angle, rectus femoris length depends only on hip
   flexion, which shortens it; the leg-extension seat reclines 15° (about 75° of hip flexion) while the
   squat's bottom is well past 90°, so a correct rig gives a longer rectus femoris in the leg
   extension. V3-SPEC §8.7 #8 carries the same fix.)*
9. **Stills**: a cue still renders in each mode and is cached separately.
10. **Owner review**: one screen-recorded walk-through on the phone; go / no-go on (a) the visual style,
    (b) whether a volumetric showcase (P3) is wanted.

### 7.4 Effort

| Phase | Scope | Dev-days (estimate) |
| --- | --- | --- |
| P0 | Infrastructure, modes, data texture, dev overlay | 2 to 3 |
| P1 | Pec major, deltoid, triceps, quadriceps; tests; QA of 44 clips | 5 to 8 |
| P2 | Remaining ~25 muscles (lats, traps, rhomboids, rotator cuff, biceps, brachialis, forearms, abs, obliques, serratus, erectors, glutes, abductors, hip flexors, hamstrings, adductors, calves) | 8 to 12 |
| P2b | Muscle-layer scapula frame (6.4) | 2 to 3 |
| **Total recommended scope** | | **17 to 26** |
| P3 (optional) | Volumetric lofted showcase for 2 to 3 muscles (option 1b) | 5 to 10 |

---

## 8. Risks and open questions

**Risks**

1. *"Painted mannequin" look.* A surface layer may read as a texture rather than anatomy. Mitigation:
   relief from the belly profile, border grooves, a muscle colour palette; P1 owner go / no-go; P3 as a
   fallback for the showcase muscles.
2. *The mannequin is stylised.* The superellipse torso and lathe limbs are not anatomically exact, so
   authored outlines are approximations; reference overlays keep them recognisable.
3. *Shoulder honesty.* No scapular rotation in the rig: scapular muscles get cited levels only until
   P2b.
4. *Id mismatch with the regional-work data.* The atlas in 5.1 is the single source; a contract test
   rejects unknown ids.
5. *Shader precision and limits on some Android GPUs.* `highp` for stripe maths; data texture instead
   of large uniform arrays; test on the owner's phone and one low-tier device early in P0.
6. *Over-reading the heat map.* Users may read a colour as a measured fact. Mitigation: ordinal
   levels, evidence hatching, "not EMG" legend, sources under the viewer.
7. *Licence drift.* BodyParts3D changed from BY-SA 2.1 JP to BY 4.0 (reported 2025); re-check before
   any file derived from it is committed to a public repo.

**Questions for the owner**

1. Is the GitHub repository (or any web build of the app) public? It decides whether credits for
   reference material are legally required.
2. Which phone model is the target? Needed for the performance acceptance test.
3. Illustrative style (atlas-like colours and fibre lines) or realistic (wet red muscle with sheen)?
4. Should the anatomy view be a toggle next to the clay view (Clay / Muscles / Work map), or replace it?
5. Are deep muscles as dashed outlines on the surface acceptable, or is a real cut-away a must?
6. Are four relative levels with evidence badges acceptable instead of percentages?

---

## 9. Verification log and date sensitivity

**Verified in this session**

- All code facts in section 1; mesh counts and build time from a scratch Vitest run against
  `rig/body.ts` (9 Dec 2026); bundle sizes from the local `dist/`.
- three 0.187.0 (local `node_modules`): `MeshPhysicalMaterial` has `anisotropy` / `anisotropyRotation`;
  `BatchedMesh` contains no skinning code; no dual-quaternion skinning in core; skinning uses a bone
  texture; `meshopt_decoder.module.js` is 29,256 bytes; `draco_decoder.wasm` is 285,747 bytes.
- Z-Anatomy licence and third-party NC components (GitHub README of Z-Anatomy/Models-of-human-anatomy).
- MyoSim: Apache 2.0 and the model/muscle counts (GitHub README of MyoHub/myo_sim).

**Reported, not verified by me** (the primary hosts `dbarchive.biosciencedbc.jp` and `simtk.org` do
not resolve from this session; allow them in the session's network settings to re-check)

- BodyParts3D's current CC BY 4.0 licence and the 2025-02-27 update (seen in a third-party
  ATTRIBUTION file and search summaries of the DBCLS page); its TARO MRI origin, OBJ formats, reduction
  levels and FMA part ids.
- OpenSim model licences (Holzbaur 2005, Rajagopal 2016): unknown.
- Creative Commons "Share" definition and collection-vs-adaptation guidance (search summaries of the
  legal code and CC wiki).
- WebGL2 uniform minimums; WebGPU in Android WebView (planned for WebView 146, January 2026 intent);
  large-GLB crash reports.
- All study results quoted (abstract-level).

**Date-sensitive (December 2026)**: dataset licences (BodyParts3D changed once already), Android
WebView GPU features (monthly releases), three.js features (the app pins 0.187.0), MyoSim releases,
Z-Anatomy project activity.

---

## 10. Sources

Code (this repo): `workout-app/src/demo3d/rig/body.ts`, `rig/mannequin-view.ts`, `rig/pose.ts`,
`rig/landmarks.ts`, `rig/proportions.ts`, `clips/types.ts`, `clips/evaluate.ts`,
`clips/barbell-bench-press.ts`, `scene/ClipScene.tsx`, `scene/Stage.tsx`, `still/engine.ts`,
`DemoCanvas.tsx`, `CLIPS.md`, `src/core/types.ts`, `docs/DECISIONS.md` (D13: procedural mannequin,
no third-party models).

Licences and datasets

- DBCLS, BodyParts3D licence page (unreachable from this session): https://dbarchive.biosciencedbc.jp/en/bodyparts3d/lic.html
- BodyParts3D README (latest): https://dbarchive.biosciencedbc.jp/data/bodyparts3d/LATEST/README_e.html
- Third-party attribution citing the CC BY 4.0 change: https://raw.githubusercontent.com/ashemag/human-atlas/master/public/ATTRIBUTION.md
- BodyParts3D compound parts list (pectoralis major parts): https://dbarchive.biosciencedbc.jp/data/bodyparts3d/20100816/compound_parts.txt
- Mitsuhashi et al., BodyParts3D, Nucleic Acids Res 2009: https://pmc.ncbi.nlm.nih.gov/articles/PMC2686534
- Anatomography (Wikipedia): https://en.wikipedia.org/wiki/Anatomography
- Z-Anatomy models and licences: https://github.com/Z-Anatomy/Models-of-human-anatomy
- Z-Anatomy Blender template: https://github.com/Z-Anatomy/The-blend
- Z-Anatomy file size and status discussion: https://discourse.slicer.org/t/open-source-human-anatomy-atlas/17734
- CG Channel on Z-Anatomy: https://www.cgchannel.com/2022/05/check-out-amazing-free-3d-anatomy-reference-z-anatomy/2/
- MyoSim models (Apache 2.0): https://github.com/MyoHub/myo_sim and https://pypi.org/project/myo-sim/
- MyoConverter (OpenSim → MuJoCo): https://myoconverter.readthedocs.io/en/latest/
- Rajagopal full-body model: https://simtk.org/home/full_body and https://pmc.ncbi.nlm.nih.gov/articles/PMC5507211
- Holzbaur upper-extremity model: https://simtk.org/home/up-ext-model
- SKEL licence: https://skel.is.tue.mpg.de/
- Creative Commons BY-SA 4.0 legal code: https://creativecommons.org/licenses/by-sa/4.0/legalcode
- CC BY 4.0 legal code: https://creativecommons.org/licenses/by/4.0/legalcode
- CC ShareAlike interpretation: https://wiki.creativecommons.org/wiki/ShareAlike_interpretation
- CC 4.0 treatment of adaptations: https://wiki.creativecommons.org/wiki/4.0/Adaptations
- CC remixing guide (collections vs adaptations): https://certificates.creativecommons.org/cccerteducomments/chapter/4-4-remixing-cc-licensed-work/
- Gray's plates on Wikimedia (public-domain notes): https://www.wikipedia.com/wiki/File:Pectoralis_major.png
- Commercial anatomy kit example: https://www.cgtrader.com/3d-models/character/human-anatomy/male-human-anatomy-3d-model-kit

Rendering and platform

- three.js MeshPhysicalMaterial (anisotropy): https://threejs.org/docs/pages/MeshPhysicalMaterial.html
- three.js BatchedMesh: https://threejs.org/docs/pages/BatchedMesh.html
- three.js SkinnedMesh: https://threejs.org/docs/pages/SkinnedMesh.html
- KHR_materials_anisotropy: https://wallabyway.github.io/Khronos-glTF-repo-GHPages-test/extensions/2.0/Khronos/KHR_materials_anisotropy
- WebGL2 limits: https://webgl2fundamentals.org/webgl/lessons/webgl-cross-platform-issues.html
- Cesium context limits (ES 3.0 minimums): https://app.unpkg.com/@cesium/engine@26.1.0/files/Source/Renderer/ContextLimits.js
- WebGPU compatibility mode intent (WebView milestone): https://groups.google.com/a/chromium.org/g/blink-dev/c/N3RlLGCOTJ4
- Anti-aliased line shading (Golus): https://bgolus.medium.com/the-best-darn-grid-shader-yet-727f9278b9d8 and https://gist.github.com/bgolus/d49651f52b1dcf82f70421ba922ed064
- Evan Wallace, anti-aliased grid shader: https://madebyevan.com/shaders/grid
- Large GLB in mobile WebViews: https://discourse.threejs.org/t/ios-webview-crash-when-45mb-glb-loaded/61515 and https://forum.babylonjs.com/t/loading-large-files-on-mobile-causes-error/41842
- Capacitor file handling (no base64 for large files): https://capawesome.io/docs/blog/capacitor-file-handling-guide/
- Mobile WebGL budgets (secondary): https://www.style3d.com/blog/?p=17748

Anatomy, architecture and biomechanics

- Choi & Blemker 2013, fascicle arrangements as a Laplacian vector field: https://pmc.ncbi.nlm.nih.gov/articles/PMC3808403
- Saito, Zhou & Kavan 2015, Computational bodybuilding: https://users.cs.utah.edu/~ladislav/saito15computational/saito15computational.html
- Ward et al. 2009, lower-extremity muscle architecture: https://pmc.ncbi.nlm.nih.gov/articles/PMC2650051
- Upper-limb models that split pectoralis major, deltoid and latissimus into three segments each (Holzbaur 2005; Garner & Pandy 2001 parameter table), and a cadaver study of sub-region lines of action; abstract level, exact paper-to-URL mapping not checked: https://pmc.ncbi.nlm.nih.gov/articles/PMC2940839/figure/F1, https://pmc.ncbi.nlm.nih.gov/articles/PMC3358406, https://pmc.ncbi.nlm.nih.gov/articles/PMC2740966
- McClure et al. 2001, 3D scapular kinematics: https://pages.uoregon.edu/biomech/obl/articles/2001_mcclure_jses2001.pdf
- Scapulohumeral rhythm variability: https://pmc.ncbi.nlm.nih.gov/articles/PMC3377910
- Pectoralis major regional EMG, flat vs 45° incline (high-density EMG): https://pubmed.ncbi.nlm.nih.gov/34644424/
- Acute (one-session) regional EMG and cross-sectional-area response, 45° incline vs flat press, 13 men: https://pubmed.ncbi.nlm.nih.gov/36334406/
- Pec EMG in competitive lifters, flat / incline / decline: https://air.unimi.it/retrieve/dfa8b99f-2b6e-748b-e053-3a05fe0a3a96/EJSS_Bench%20Press%20EMG_Coratella%202019_.pdf
- Pec-deck training, 12 weeks, 15 untrained men, similar clavicular and sternocostal growth: https://pubmed.ncbi.nlm.nih.gov/40266636/
- Maeo et al. 2021, seated vs prone leg curl: https://pubmed.ncbi.nlm.nih.gov/33009197/ and https://pmc.ncbi.nlm.nih.gov/articles/PMC7969179
- Maeo et al. 2023, triceps overhead vs neutral arm: https://pubmed.ncbi.nlm.nih.gov/35819335/
