# v3 research: regional work map for the 44 library exercises

Area (a) of the v3 request, **data side**: which muscles and which *regions* of each muscle work in
each library exercise, how hard relative to each other (0–3), and how good the evidence is. The
rendering side (muscle sheets, fibre direction in the shader, how the map is drawn) is in the
sibling file `anatomy-rendering.md`; this file uses that file's region-id atlas (§5.1 there) and
proposes four additions.

*Research and specification only. No app code, data or tests were changed. Prepared 2026-12-09.*

---

## 0. Recommendation (short)

1. **Ship the map as data, one entry per exercise and set-up, using the region atlas from
   `anatomy-rendering.md` §5.1** plus four additions (supraspinatus, quadratus lumborum, gluteus
   minimus, tibialis anterior; adductor brevis and pectineus fold into adductor longus).
   Each region rolls up to one of today's 22 `MuscleId`s, so history, weekly volume and the v2
   highlight keep working with no migration (§3, §4).
2. **Levels are ordinal and relative within the exercise** (3 = the target that limits the set,
   2 = major synergist, 1 = minor synergist or isometric stabiliser). Derive the v2 fields from the
   map: `primary` = muscles with any region at 3, `secondary` = muscles at 2. Keep level 1 out of
   weekly volume, so the fractional set rule stays 1 / 0.5 / 0 (this differs from the sibling
   file's "secondary = levels 1–2"; see §4.3).
3. **Only a handful of regional claims are well supported**, and those are the ones worth making
   visible in v3:
   - knee extension trains the **rectus femoris**; squats and leg presses train the **vasti, gluteus
     maximus and adductor magnus**, not the rectus femoris or the hamstrings (strong);
   - incline pressing shifts work to the **clavicular pec**, flat pressing to the **sternocostal pec**
     (moderate);
   - overhead triceps work grows **all three heads more**, most of all the **long head** (moderate);
   - incline curls favour the **proximal** elbow flexors, preacher curls the **distal** (moderate);
   - seated leg curls favour the **biarticular hamstrings**; knee-flexion work favours the
     **semitendinosus**, hip-hinge work the **biceps femoris long head and semimembranosus** (moderate);
   - knee-straight calf raises train the **gastrocnemius**, barely the soleus (moderate);
   - hip abduction trains the **gluteus medius/minimus and upper gluteus maximus**; hip extension the
     **lower gluteus maximus** (moderate).
4. **Everything else in the table is a first pass** from EMG, anatomy and moment-arm reasoning.
   Lat upper vs lower, upper vs lower abs, brachioradialis bias of the hammer curl, decline/dip/
   crossover "lower chest", rear-delt and trap splits, and all level-1 entries are weak or
   reasoning-only (§8). Store them with their grade; let the renderer draw weak/reasoning splits
   flat or hatched, as the sibling file proposes.
5. **The map depends on the set-up.** Each entry assumes the set-up in the exercise's own `setup`
   text (and therefore the clip). Technique variants that change the map are listed in §6; they
   should be separate map entries keyed by `variant`.

Verification limits, stated once: PubMed and PMC could not be fetched from this sandbox (DNS
blocked), so **no full text was opened**. Every source marked **[V]** was confirmed at the level of
a search-engine abstract or index record on 2026-12-09; **[V2]** means only a secondary summary
(blog, review) was seen; **[R]** means carried from the owner's earlier program-review dossiers or
recalled, not re-checked this session. Numbers come from abstracts unless marked otherwise.

---

## 1. What exists today (from the code)

- `src/core/types.ts` defines 22 `MuscleId`s (`chest`, `upper-chest`, `front-delts`, `side-delts`,
  `rear-delts`, `triceps`, `biceps`, `brachialis`, `forearms`, `lats`, `upper-back`, `traps`,
  `lower-back`, `abs`, `obliques`, `glutes`, `abductors`, `adductors`, `quads`, `hamstrings`,
  `calves`, `hip-flexors`).
- Each library exercise in `src/data/exercises.generated.ts` has `primary` and `secondary` lists of
  those ids; `src/data/library.ts` merges them with `exerciseMeta.ts`. There is no regional data.
- `src/demo3d/rig/body.ts` sculpts and tints the mannequin with surface "patches" per `MuscleId`.
  `traps` patches cover the whole trapezius (neck to mid-back); `upper-back` patches sit over the
  rhomboid and infraspinatus area. Only the chest has two regions (`chest`, `upper-chest`).
- There are 44 library exercises, each with a 3D clip (`src/demo3d/clips`). 24 are in the owner's
  A/B program (`tier: 'program'`), 20 are staples.

### 1.1 The 44 exercises

| # | id | English | Hebrew | Group | Tier |
|---|---|---|---|---|---|
| 1 | `barbell-bench-press` | Barbell Bench Press | לחיצת חזה במוט על ספסל שטוח | chest | program |
| 2 | `decline-barbell-bench-press` | Decline Barbell Bench Press | לחיצת חזה במוט בשיפוע שלילי | chest | program |
| 3 | `incline-barbell-bench-press` | Incline Barbell Bench Press | לחיצת חזה במוט בשיפוע חיובי | chest | program |
| 4 | `pec-deck` | Pec Deck (Machine Fly) | מכונת פרפר | chest | program |
| 5 | `rope-triceps-pushdown` | Rope Triceps Pushdown | פשיטת מרפקים בפולי עליון עם חבל | arms | program |
| 6 | `overhead-cable-triceps-extension` | Overhead Cable Triceps Extension | פשיטת מרפקים מעל הראש בפולי עם חבל | arms | program |
| 7 | `cable-lateral-raise-bilateral` | Bilateral Cable Lateral Raise | הרחקת כתפיים לצדדים בשני פולים תחתונים | shoulders | program |
| 8 | `face-pull` | Face Pull | פייס פול בפולי עם חבל | shoulders | program |
| 9 | `cable-reverse-fly` | Cable Reverse Fly | פרפר הפוך בפולי | shoulders | program |
| 10 | `ab-crunch-machine` | Ab Crunch Machine | כפיפות בטן במכונה | core | program |
| 11 | `pull-up` | Pull-Up | מתח | back | program |
| 12 | `seated-cable-row` | Seated Cable Row (V-Handle) | חתירה בישיבה בפולי תחתון (משולש) | back | program |
| 13 | `seated-dumbbell-curl` | Seated Incline Dumbbell Curl (65°) | כפיפת מרפקים בישיבה בשיפוע קל (65°) | arms | program |
| 14 | `seated-hammer-curl` | Seated Incline Hammer Curl (65°) | כפיפת פטישים בישיבה בשיפוע קל (65°) | arms | program |
| 15 | `preacher-curl-machine` | Machine Preacher Curl | כפיפת מרפקים במכונת ספסל כומר | arms | program |
| 16 | `leg-press` | Leg Press (45-Degree Sled) | לחיצת רגליים 45° | legs | program |
| 17 | `leg-press-calf-raise` | Leg Press Calf Raise | תאומים במכונת לחיצת רגליים | legs | program |
| 18 | `leg-extension` | Leg Extension | פשיטת ברכיים במכונה | legs | program |
| 19 | `seated-leg-curl` | Seated Leg Curl | כפיפת ברכיים בישיבה | legs | program |
| 20 | `lying-leg-curl` | Lying Leg Curl | כפיפת ברכיים בשכיבה | legs | program |
| 21 | `hip-abduction-machine` | Hip Abduction Machine | מרחיקים במכונה | legs | program |
| 22 | `hip-adduction-machine` | Hip Adduction Machine | מקרבים במכונה | legs | program |
| 23 | `back-extension-45` | 45-Degree Back Extension | פשיטת גב בספסל 45° | back | program |
| 24 | `side-back-extension` | Side Back Extension (45-Degree Bench) | כפיפה צידית בספסל 45° | core | program |
| 25 | `barbell-back-squat` | Barbell Back Squat | סקוואט עם מוט | legs | staple |
| 26 | `conventional-deadlift` | Conventional Deadlift | דדליפט | back | staple |
| 27 | `romanian-deadlift` | Romanian Deadlift | דדליפט רומני | legs | staple |
| 28 | `standing-overhead-press` | Standing Overhead Press | לחיצת כתפיים בעמידה | shoulders | staple |
| 29 | `seated-dumbbell-shoulder-press` | Seated Dumbbell Shoulder Press | לחיצת כתפיים בישיבה עם משקולות יד | shoulders | staple |
| 30 | `incline-dumbbell-press` | Incline Dumbbell Press | לחיצת חזה בשיפוע חיובי עם משקולות יד | chest | staple |
| 31 | `dumbbell-bench-press` | Dumbbell Bench Press | לחיצת חזה עם משקולות יד | chest | staple |
| 32 | `lat-pulldown` | Lat Pulldown | פולי עליון | back | staple |
| 33 | `barbell-bent-over-row` | Barbell Bent-Over Row | חתירה במוט | back | staple |
| 34 | `one-arm-dumbbell-row` | One-Arm Dumbbell Row | חתירה ביד אחת עם משקולת יד | back | staple |
| 35 | `parallel-bar-dip` | Parallel Bar Dip | מקבילים | chest | staple |
| 36 | `push-up` | Push-Up | שכיבות סמיכה | chest | staple |
| 37 | `bulgarian-split-squat` | Bulgarian Split Squat | סקוואט בולגרי | legs | staple |
| 38 | `barbell-hip-thrust` | Barbell Hip Thrust | היפ תראסט | legs | staple |
| 39 | `plank` | Plank | פלאנק | core | staple |
| 40 | `cable-crossover` | Cable Crossover (High-to-Low) | קרוסאובר מלמעלה למטה | chest | staple |
| 41 | `dumbbell-lateral-raise` | Dumbbell Lateral Raise | הרחקת כתפיים עם משקולות יד | shoulders | staple |
| 42 | `barbell-curl` | Barbell Curl | כפיפת מרפקים עם מוט | arms | staple |
| 43 | `hanging-leg-raise` | Hanging Leg Raise | הרמות רגליים בתלייה | core | staple |
| 44 | `lying-ez-bar-skull-crusher` | Lying EZ-Bar Skull Crusher | פשיטת מרפקים בשכיבה עם מוט EZ | arms | staple |

---

## 2. Method

### 2.1 What a level means

Levels are **ordinal and relative within one exercise**, done as a hard set with the set-up in the
exercise's own `setup` text:

| Level | Meaning | Volume credit (fractional rule) |
|---|---|---|
| **3** | Target: a prime mover that does most of the work or limits the set | 1 set |
| **2** | Major synergist: works dynamically and substantially, but is not what ends the set | 0.5 set |
| **1** | Minor synergist, or an isometric stabiliser (marked *iso*) | 0 |
| 0 | Negligible (omitted from the table) | 0 |

The credit column is the fractional counting method that fit hypertrophy best in Pelland et al.
(2026) and that the owner's earlier muscle-map audit already uses [R].

Levels are **not** %MVIC. EMG amplitude cannot be compared between muscles or electrode sites
without strong assumptions (Vigotsky et al. 2018 [R]), and higher EMG did not predict more growth
in the one trial that tested it on the glutes (Plotkin et al. 2023 [V]). EMG is used here to order
regions *within* a muscle or to confirm a role, never as a growth measure.

### 2.2 What informs a level, strongest first

1. Longitudinal **regional hypertrophy** trials (MRI or ultrasound at several sites).
2. **Acute regional activation** with high-density EMG, muscle-functional MRI (T2) or acute
   ultrasound thickness change.
3. **Surface EMG** comparisons between exercises.
4. **Mechanics**: fibre direction relative to the line of resistance, moment arm, and muscle length
   at the point where the resistance profile peaks (a muscle that crosses two joints can be
   lengthened at one while it works at the other: rectus femoris, biceps long head, triceps long
   head, biarticular hamstrings, gastrocnemius).

### 2.3 Evidence grade per row

The grade is for the row's **headline regional claim** (the thing that makes the row different
from a plain "primary/secondary" list). Most level-1 entries are reasoning-only whatever the row
grade says.

| Grade | Rule | Sibling contract (`anatomy-rendering.md` §5.2) |
|---|---|---|
| **Strong** | ≥ 2 longitudinal trials agree on the regional claim | `A` |
| **Moderate** | 1 longitudinal regional trial, or consistent acute/EMG data from ≥ 2 studies plus clear mechanics | `B` |
| **Weak** | 1 EMG study, conflicting studies, or extrapolated from a similar exercise | `B` + `contested`, or `C` if extrapolated |
| **Reasoning only** | Anatomy, moment arm or muscle length; no direct data found | `C` |

---

## 3. Region catalogue

The ids are the sibling file's atlas (§5.1 there) so both halves of area (a) share one list. The
short **code** is only used to keep the big table readable. Fibre direction is given in the
anatomical position (standing, palms forward), origin → insertion, and is meant as authoring
guidance for the fibre layer; the sibling file owns how it is encoded.

| Code | Region id | Rolls up to (`MuscleId`) | Fibre direction / architecture | Note |
|---|---|---|---|---|
| PecC | `pec-major.clavicular` | upper-chest | Medial clavicle → lateral lip of bicipital groove (anterior lamina, inserts lowest). Fibres run **down and out**. | |
| PecS | `pec-major.sternocostal` | chest | Sternum, costal cartilages 1–6 → humerus. Fibres run **roughly horizontal**, converging laterally. | |
| PecA | `pec-major.abdominal` | chest | External-oblique aponeurosis / rectus sheath, ribs 5–6 → humerus (posterior lamina, twists to insert highest). Fibres run **up and out**. | |
| Serr | `serratus-anterior` | none (3D only) | Ribs 1–8/9 → medial border of scapula; wraps backward around the rib cage. | |
| DeltA | `deltoid.anterior` | front-delts | Lateral clavicle → deltoid tuberosity; **down, back and out**. | |
| DeltL | `deltoid.lateral` | side-delts | Acromion → deltoid tuberosity; **vertical, multipennate**. | |
| DeltP | `deltoid.posterior` | rear-delts | Scapular spine → deltoid tuberosity; **down, forward and out**. | |
| Supra | `supraspinatus` | none (3D only) | Supraspinous fossa → greater tubercle; lateral under the acromion. Deep. | **new** |
| Infra | `infraspinatus` + `teres-minor` | upper-back | Infraspinous fossa / lateral border → greater tubercle; **up and out**. | |
| TMaj | `teres-major` | lats | Inferior angle of scapula → medial lip of bicipital groove; **up and out**. | |
| LatU | `lats.upper` | lats | T7–T12 spines → floor of bicipital groove; **nearly horizontal**, slightly rising. | |
| LatM | `lats.middle` | lats | Thoracolumbar fascia (lumbar) → humerus; **obliquely up and out**. | |
| LatL | `lats.lower` | lats | Iliac crest, ribs 9/10–12 → humerus; **nearly vertical**. Tendon twists, lower fibres insert highest. | |
| TrapU | `trapezius.upper` | traps | Occiput, nuchal ligament → lateral clavicle; **down and out**. | |
| TrapM | `trapezius.middle` | traps | C7–T3 spines → acromion and scapular spine; **horizontal**. | |
| TrapL | `trapezius.lower` | traps | T4–T12 spines → root of scapular spine; **up and out**. | |
| Rhom | `rhomboids` | upper-back | C7–T5 spines → medial border of scapula; **down and out**. Deep to trapezius. | |
| ErT | `erector-spinae.thoracic` | lower-back | Vertical columns either side of the spine, thoracic part. | |
| ErL | `erector-spinae.lumbar` | lower-back | Vertical columns, lumbar part; the visible lumbar bulges. | |
| QL | `quadratus-lumborum` | lower-back | Iliac crest → rib 12 and L1–L4; vertical-oblique, deep. | **new** |
| BicL | `biceps.long` | biceps | Supraglenoid tubercle (through the groove, **crosses the shoulder**) → radial tuberosity; fusiform, lateral head. | |
| BicS | `biceps.short` | biceps | Coracoid → radial tuberosity; fusiform, medial head. | |
| Brach | `brachialis` | brachialis | Distal anterior humerus → ulnar tuberosity; parallel, under the biceps, visible at its sides. | |
| BR | `brachioradialis` | forearms | Lateral supracondylar ridge → radial styloid; along the lateral forearm. | |
| FFlex | `forearm.flexors` | forearms | Medial epicondyle → wrist and fingers; volar forearm. | |
| FExt | `forearm.extensors` | forearms | Lateral epicondyle → wrist and fingers; dorsal forearm. | |
| TriLong | `triceps.long` | triceps | Infraglenoid tubercle (**crosses the shoulder**) → olecranon; pennate, medial-posterior. | |
| TriLat | `triceps.lateral` | triceps | Posterior humerus above the radial groove → olecranon; the lateral "horseshoe". | |
| TriMed | `triceps.medial` | triceps | Posterior humerus below the radial groove → olecranon; mostly deep, visible just above the elbow. | |
| RAu | `rectus-abdominis.upper` | abs | Vertical, segments above the umbilicus (between tendinous intersections). | |
| RAl | `rectus-abdominis.lower` | abs | Vertical, segment below the umbilicus to the pubis. | |
| EO | `external-oblique` | obliques | Outer ribs 5–12 → linea alba, iliac crest; **down and in** ("hands in pockets"). | |
| IO | `internal-oblique` | obliques | Iliac crest, thoracolumbar fascia → ribs 10–12, linea alba; **up and in**, deep to EO. | |
| Ilio | `iliopsoas` | hip-flexors | T12–L5 and iliac fossa → lesser trochanter; deep, visible only at the groin. | |
| Sart | `sartorius` | hip-flexors | ASIS → medial tibia; the long strap crossing the thigh. | |
| TFL | `tensor-fasciae-latae` | abductors | ASIS → iliotibial tract; down and slightly back. | |
| GMed | `gluteus-medius` | abductors | Outer ilium → greater trochanter; fan converging down. | |
| GMin | `gluteus-minimus` | abductors | Deep to GMed, same function. | **new** |
| GMaxU | `gluteus-maximus.upper` | glutes | Posterior ilium, upper sacrum → iliotibial tract; **down and out**; abducts as well as extends. | |
| GMaxL | `gluteus-maximus.lower` | glutes | Lower sacrum, coccyx, sacrotuberous ligament → gluteal tuberosity; **steeply down and out**; extends, rotates out, adducts. | |
| AddMag | `adductor-magnus` | adductors | Ischiopubic ramus and ischial tuberosity → linea aspera and adductor tubercle. Adductor part oblique; ischiocondylar part vertical and a **hip extensor**. | |
| AddL | `adductor-longus` (+ brevis, pectineus) | adductors | Pubis → linea aspera; **down and out**. | brevis and pectineus folded in |
| Grac | `gracilis` | adductors | Pubis → medial tibia; long, thin, crosses the knee. | |
| RF | `rectus-femoris` | quads | AIIS (**crosses the hip**) → patella; bipennate, central. | |
| VL | `vastus-lateralis` | quads | Greater trochanter, lateral linea aspera → patella; unipennate. | |
| VM | `vastus-medialis` | quads | Medial linea aspera → patella; distal fibres (VMO) nearly horizontal. | |
| VI | `vastus-intermedius` | quads | Anterior femur → patella; deep. | |
| BFlh | `biceps-femoris.long` | hamstrings | Ischial tuberosity (**crosses the hip**) → fibular head; down and out. | |
| BFsh | `biceps-femoris.short` | hamstrings | Lateral linea aspera → fibular head; deep, distal-lateral, knee only. | |
| ST | `semitendinosus` | hamstrings | Ischial tuberosity → pes anserinus; superficial, fusiform with a tendinous inscription. | |
| SM | `semimembranosus` | hamstrings | Ischial tuberosity → posteromedial tibia; deep to ST, bulk distal. | |
| GasM | `gastrocnemius.medial` | calves | Medial femoral condyle (**crosses the knee**) → Achilles; larger, lower head. | |
| GasL | `gastrocnemius.lateral` | calves | Lateral femoral condyle → Achilles. | |
| Sol | `soleus` | calves | Posterior tibia and fibula → Achilles; multipennate, visible both sides low. | |
| TA | `tibialis-anterior` | none (3D only) | Lateral tibia → first metatarsal; for the stretching module and plantarflexion stretch. | **new** |

**Table shorthands** (used only below): Vasti = VL, VM, VI · Ham(all) = BFlh, BFsh, ST, SM ·
Tri(all) = TriLong, TriLat, TriMed · Bic = BicL, BicS · Gas = GasM, GasL · RA = RAu, RAl ·
Lat(all) = LatU, LatM, LatL.

**Mapping note.** The sibling atlas maps every trapezius part to `traps` and the rhomboids and
posterior cuff to `upper-back`. That matches today's mesh patches (§1), so it is kept here. The
owner's earlier audit used "upper back / traps" as one bucket [R]; if the app ever needs mid/lower
trapezius volume separately, add a `MuscleId`, do not remap.

---

## 4. TypeScript proposal

Aligned with the sibling contract (`anatomy-rendering.md` §5.2). The changes are an optional
`along` split, `mode` and `peakAt`, typed source keys, and a stricter `secondary` rule.

```ts
// src/data/anatomy/regions.ts (proposal)
import type { LocalizedText, MuscleId } from '@/core/types'

export interface RegionDef {
  id: string                      // atlas id, e.g. 'pec-major.clavicular'
  code: string                    // 'PecC' (docs and dev overlay only)
  muscle: MuscleId | null         // roll-up for volume and v2 highlight; null = shown in 3D only
  depth: 'surface' | 'deep'
  name: LocalizedText
}
export const REGIONS = [/* the 55 rows of §3 */] as const satisfies readonly RegionDef[]
export type RegionId = (typeof REGIONS)[number]['id']

// src/data/anatomy/workMap.ts (proposal)
export type WorkLevel = 0 | 1 | 2 | 3            // ordinal, relative within the exercise (§2.1)
export type Evidence = 'A' | 'B' | 'C' | 'D'      // §2.3 mapping: strong A, moderate B, weak B+contested/C, reasoning C
export type Basis = 'hypertrophy' | 'acute-imaging' | 'hd-emg' | 'emg' | 'moment-arm' | 'length' | 'expert'

export interface RegionWork {
  region: RegionId
  work: Exclude<WorkLevel, 0>
  /** Split along the muscle (proximal = near the origin). Only when a source supports it;
   *  otherwise the renderer paints the region uniformly at `work`. Rule: max(along) === work. */
  along?: { proximal: WorkLevel; middle?: WorkLevel; distal: WorkLevel }
  /** 'isometric' = holds position (bracing, grip, spinal hold). Level-1 isometric regions may be
   *  drawn as outline-only stabilisers. */
  mode?: 'dynamic' | 'isometric'
  /** Where the external resistance profile peaks for this region (stretch emphasis). */
  peakAt?: 'lengthened' | 'mid' | 'shortened'
  evidence: Evidence
  contested?: boolean
  basis: Basis[]
  sources: SourceKey[]            // keys of §10; [] only when basis is mechanics-only
  side?: 'l' | 'r' | 'both'       // default 'both' (one-arm row, split squat)
  note?: LocalizedText
}

export interface RegionalWorkMap {
  exerciseId: string              // ExerciseDef.id
  variant: string                 // the set-up the clip shows, e.g. 'incline-30'; §6 lists other variants
  evidence: Evidence              // grade of the row's headline regional claim
  regions: RegionWork[]
}

export type SourceKey = keyof typeof SOURCES
export const SOURCES = {
  maeo2023: { cite: 'Maeo et al. 2023, Eur J Sport Sci 23(7):1240–1250', url: 'https://pubmed.ncbi.nlm.nih.gov/35819335/', checked: 'abstract' },
  // … one entry per row of §10; checked: 'abstract' | 'secondary' | 'recalled'
} as const
```

### 4.1 Two worked entries

```ts
export const LEG_EXTENSION: RegionalWorkMap = {
  exerciseId: 'leg-extension',
  variant: 'upright-seat',
  evidence: 'A',
  regions: [
    { region: 'rectus-femoris', work: 3, peakAt: 'lengthened', evidence: 'A', basis: ['hypertrophy'],
      sources: ['maeoKeLp', 'zabaletaKorta2021', 'ejap2026SquatLe', 'larsen2025Le'] },
    { region: 'vastus-lateralis', work: 3, evidence: 'B', basis: ['hypertrophy'], sources: ['larsen2025Le'] },
    { region: 'vastus-medialis', work: 3, evidence: 'C', basis: ['moment-arm'], sources: [] },
    { region: 'vastus-intermedius', work: 3, evidence: 'C', basis: ['moment-arm'], sources: [] },
  ],
}

export const SEATED_INCLINE_CURL: RegionalWorkMap = {
  exerciseId: 'seated-dumbbell-curl',
  variant: 'backrest-65',
  evidence: 'B',
  regions: [
    { region: 'biceps.long', work: 3, along: { proximal: 3, distal: 2 }, peakAt: 'mid',
      evidence: 'B', basis: ['hypertrophy', 'length'], sources: ['kassiano2025'] },
    { region: 'biceps.short', work: 2, along: { proximal: 2, distal: 1 }, evidence: 'C',
      basis: ['length'], sources: ['kassiano2025'],
      note: { en: 'Head split is reasoning only; Kassiano measured all elbow flexors together.', he: '…' } },
    { region: 'brachialis', work: 2, evidence: 'C', basis: ['moment-arm'], sources: [] },
    { region: 'brachioradialis', work: 1, evidence: 'C', basis: ['emg'], sources: ['kleiber2015'] },
    { region: 'forearm.flexors', work: 1, mode: 'isometric', evidence: 'C', basis: ['expert'], sources: [] },
  ],
}
```

### 4.2 Derived values

```ts
const muscleOf = (r: RegionId) => REGIONS.find((d) => d.id === r)!.muscle

/** Highest level any region of a v2 muscle reaches in this exercise. */
export const muscleWork = (map: RegionalWorkMap, m: MuscleId): WorkLevel =>
  Math.max(0, ...map.regions.filter((w) => muscleOf(w.region) === m).map((w) => w.work)) as WorkLevel

export const derivedPrimary = (map: RegionalWorkMap) => MUSCLES.filter((m) => muscleWork(map, m) === 3)
export const derivedSecondary = (map: RegionalWorkMap) => MUSCLES.filter((m) => muscleWork(map, m) === 2)
export const fractionalCredit = (w: WorkLevel) => (w === 3 ? 1 : w === 2 ? 0.5 : 0)
```

### 4.3 Points to settle with the rendering side

1. **Secondary = level 2 only.** The sibling contract derives `secondary` from levels 1–2. That
   would give 0.5 set to every isometric stabiliser (abs in a pull-up, erectors in a row) and
   change weekly volume. This file proposes level 2 only.
2. **Splits that are reasoning-only** (lats, biceps heads, upper/lower abs, decline/dip/crossover
   lower pec): keep them in the data with `evidence: 'C'`, and let the sibling's rule 2 ("uniform
   unless sourced") flatten them by default. A dev or "show reasoning" toggle can reveal them.
3. **Contract tests** worth adding when this is built: every `LIBRARY` id has exactly one map whose
   `variant` matches its clip; every region id exists; every `sources` key exists; a muscle whose
   regions differ in level has at least one source on the differing region; derived `primary`
   is non-empty.

---

## 5. First-pass map, all 44 exercises

Read each row as: the set-up in the app's `setup` text, done as a hard set. Columns **3 / 2 / 1**
list regions by level (codes from §3; *iso* = isometric). **Bias** gives the within-muscle split
(`along`), where the resistance peaks (`peakAt`) and the key reason. Source keys are in §10.

### 5.1 Chest

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 1 | `barbell-bench-press` (flat, grip ~1.5× shoulder, elbows 45–70°) | PecS | PecC, PecA, DeltA, TriLat, TriMed | TriLong, Serr | Sternocostal-dominant; middle and lower pec EMG highest at 0° of bench angle, upper pec peaks at 30°. Long head works short (shoulder not flexed). Peak: lengthened (bar on chest). | **Moderate** (EMG + HD-EMG + acute ultrasound + 1 training trial) | ridao2020, cabral2022, jek2022, chaves2020 |
| 2 | `decline-barbell-bench-press` (~15° head-down) | PecS, PecA | TriLat, TriMed | PecC, DeltA, TriLong | Lowest fibres favoured by fibre direction; less anterior delt and a shorter ROM than flat. Peak: lengthened. | **Weak** (EMG only, mixed: decline > incline for lower pec in one study; no angle difference in elite lifters; no growth trial) | glass1997, saeterbakken2017, coratella2020bp |
| 3 | `incline-barbell-bench-press` (30°) | PecC | PecS, DeltA, TriLat, TriMed | PecA, TriLong, Serr | Clavicular. Anterior delt rises with angle; above ~45° it becomes a front-delt press. Best angle is unsettled: 30° in one study, 43° in another. Peak: lengthened. | **Moderate** (EMG, HD-EMG, acute ultrasound, 1 training trial in untrained men) | ridao2020, cabral2022, jek2022, chaves2020, lancs2020s |
| 4 | `pec-deck` (handles mid-chest, upper arms ~parallel to floor) | PecS | PecC, DeltA | PecA | Both heads grew about equally in a 12-week pec-deck trial (clavicular ~17–18 %, sternocostal ~21 %, untrained). Sternal emphasis is fibre-direction reasoning. Peak: lengthened if the cam keeps load at the open position. | **Moderate** (that both heads grow); sternal > clavicular is reasoning | pecdeck2025 |
| 30 | `incline-dumbbell-press` (30°) | PecC | PecS, DeltA, TriLat, TriMed | PecA, TriLong, Serr | As #3; dumbbells allow a deeper stretch. Peak: lengthened. | **Moderate** (by analogy to #3) | ridao2020, chaves2020 |
| 31 | `dumbbell-bench-press` (flat) | PecS | PecC, PecA, DeltA, TriLat, TriMed | TriLong, Serr | As #1. Peak: lengthened. | **Moderate** (by analogy to #1) | ridao2020, cabral2022 |
| 35 | `parallel-bar-dip` (torso ~20–30° forward) | PecS, PecA, TriLat, TriMed | TriLong, DeltA | PecC, TrapL (iso), LatL (iso) | Lower pec by fibre direction (arm pushed down from extension); deep shoulder extension stretches pec and anterior delt; long head is short because the shoulder is extended. Peak: lengthened (bottom). | **Reasoning only** for the regions (dip EMG exists but no regional pec data) | mckenzie2022 |
| 36 | `push-up` | PecS | PecC, DeltA, TriLat, TriMed, Serr | PecA, TriLong, RA (iso), EO (iso) | Behaves like a bench press at a lower load; serratus from the protraction at the top. Peak: lengthened. | **Moderate** (push-up ≈ bench press for EMG, strength and growth); regions by analogy | calatayud2015, kikuchi2017 |
| 40 | `cable-crossover` (high-to-low, hands to lower abdomen) | PecS, PecA | | PecC, DeltA, LatL | Line of pull matches the lower sternocostal and abdominal fibres (up-and-out fibres pulled down-and-in). Peak: lengthened (arms up and out). | **Reasoning only** (no peer-reviewed regional EMG found) | none |

### 5.2 Shoulders

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 7 | `cable-lateral-raise-bilateral` (low pulleys crossed, scapular plane, to ~90°) | DeltL | TrapU, Supra | DeltA, DeltP, Serr | Lateral delt; posterior delt also active in lateral raises (24 % MVIC in one study). Cable keeps more load at the bottom than a dumbbell, but growth matched the dumbbell in trained lifters (proximal and distal). Peak: flatter, more load low. | **Moderate** (2 EMG studies + 1 hypertrophy trial in trained lifters) | campos2020, coratella2020lr, larsen2025lr |
| 41 | `dumbbell-lateral-raise` | DeltL | TrapU, Supra | DeltA, DeltP, Serr | As #7; resistance peaks at the top. Peak: shortened. | **Moderate** | campos2020, coratella2020lr, larsen2025lr |
| 28 | `standing-overhead-press` | DeltA | DeltL, Tri(all), TrapU, Serr | PecC, DeltP, TrapL, RA (iso), EO (iso), ErL (iso) | Anterior delt highest (33 % MVIC vs ≤ 20 % in bench, fly, raise); middle delt nearly as active as in the lateral raise (28 % vs 30 %). Long head lengthened at lockout. Peak: lengthened (bar at chin). | **Moderate** (EMG) | campos2020, saeterbakkenFimland2013 |
| 29 | `seated-dumbbell-shoulder-press` (back 75–90°) | DeltA | DeltL, TriLat, TriMed, TrapU, Serr | TriLong, PecC, DeltP, TrapL | Dumbbells raise anterior-delt EMG (~11 % vs barbell seated), seated lowers middle delt vs standing (~15 %), barbell raises triceps (~39 % standing). | **Moderate** (EMG) | saeterbakkenFimland2013, campos2020 |
| 8 | `face-pull` (pulley at eye level, elbows high, finish in external rotation) | DeltP, TrapM | Rhom, TrapL, Infra, TrapU | DeltL, LatU, Bic, Brach, BR | Horizontal abduction plus external rotation: posterior delt and posterior cuff; scapular retraction. Peak: shortened (end of pull). | **Weak** (no face-pull EMG found; inferred from prone horizontal abduction with external rotation and band pull-aparts) | reinold2004, pullapart2022 |
| 9 | `cable-reverse-fly` (pulleys above shoulder, crossed, near-straight arms) | DeltP | TrapM, Rhom, Infra | DeltL, TrapL, TrapU | Crossed start lengthens the posterior delt; neutral grip raised posterior-delt and infraspinatus EMG in one machine study. Peak: lengthened. | **Weak** (EMG only) | franke2015, schoenfeld2013rf |

### 5.3 Arms

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 5 | `rope-triceps-pushdown` (arms at sides) | TriLat, TriMed | TriLong | Lat(all) (iso), DeltP (iso), FFlex (iso) | Long head at short length. Note: in the neutral-arm condition of the MRI trial the long head still grew more in % than the other two heads (+19.6 % vs +10.5 %), so this row may under-credit it. Peak: mid. | **Moderate** (1 MRI trial, 1 small null trial) | maeo2023, stasinaki2018 |
| 6 | `overhead-cable-triceps-extension` | TriLong, TriLat, TriMed | | Lat(all) (iso), Serr (iso) | Overhead beat neutral for every head: whole +19.9 % vs +13.9 %, long head +28.5 % vs +19.6 %, lateral+medial +14.6 % vs +10.5 % (MRI, 12 weeks, 21 untrained adults). Long head lengthened by shoulder flexion. Peak: lengthened. | **Moderate** (same trial; null result in a 6-week study) | maeo2023, stasinaki2018 |
| 44 | `lying-ez-bar-skull-crusher` (upper arms tilted 10–20° back) | TriLong, TriLat, TriMed | | Lat(all) (iso), FFlex (iso) | Shoulder ~100–110° flexed: long head length between the pushdown and the overhead extension. Peak: lengthened. | **Weak** (extrapolated from the MRI trial) | maeo2023 |
| 13 | `seated-dumbbell-curl` (incline backrest 65°, supinated) | BicL | BicS, Brach | BR, FFlex (iso) | **Along: proximal 3, distal 2** (incline curls grew proximal elbow flexors more than preacher curls). Long head lengthened by ~25° shoulder extension (a 45° bench gives more). Peak: mid (forearm horizontal). | **Moderate** for proximal bias; head split reasoning | kassiano2025, oliveira2009, bicepsheads1993 |
| 14 | `seated-hammer-curl` (same bench, neutral) | Brach, BR | Bic | FExt (iso), FFlex (iso) | Biceps EMG lower in neutral than supinated. The usual "hammer = brachioradialis" claim rests on moment arm: one EMG study found brachioradialis share changed only in **pronation**, not between neutral and supinated. | **Weak** (EMG mixed; no growth trial) | kleiber2015, coratella2023bc |
| 15 | `preacher-curl-machine` | BicS, Brach | BicL | BR | **Along: proximal 2, distal 3** (preacher grew distal elbow flexors more; training the stretched first half of the preacher ROM grew the distal biceps more). Long head slackened by shoulder flexion. Peak: lengthened (cam-dependent). | **Moderate** (2 training trials agree on distal) | kassiano2025, pedrosa2023 |
| 42 | `barbell-curl` | BicL, BicS | Brach | BR, FFlex (iso), DeltA (iso) | Even along the muscle; activation pattern similar to an incline curl. Peak: mid. | **Moderate** (EMG; curls reliably grow the biceps); regions reasoning | oliveira2009 |

### 5.4 Back

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 11 | `pull-up` (overhand ~1.2–1.5×, dead hang) | Lat(all), TMaj | TrapL, TrapM, Rhom, Infra, DeltP, PecA, Bic, Brach, BR, FFlex (iso) | PecS, ErL (iso), EO (iso) | Lat highest (117–130 % MVIC), biceps 78–96 %, infraspinatus 71–79 %, lower trap 45–56 %, pec major 44–57 %. Pull-up > chin-up for lower trap; chin-up > pull-up for biceps and pec. All three lat thirds work; no data separates them. Peak: lengthened (dead hang). | **Moderate** (EMG); lat thirds reasoning | youdas2010, doma2013 |
| 32 | `lat-pulldown` (overhand ~1.2–1.5×, slight lean) | Lat(all), TMaj | TrapL, TrapM, Rhom, Infra, DeltP, Bic, Brach, BR | PecA, FFlex (iso) | Kinematics and EMG close to a chin-up; seven grip/trunk variants gave no lat EMG difference. Peak: lengthened (arms overhead). | **Moderate** (EMG); lat thirds reasoning | doma2013, buonsenso2025, nct07360236 |
| 12 | `seated-cable-row` (V-handle, elbows close) | LatM, LatL, TrapM, Rhom | LatU, TMaj, DeltP, TrapL, Brach, BR | TrapU, Bic, ErL, FFlex (iso) | Narrow grip gave more lat EMG (ES 1.08); wide grip more upper and middle trap and lateral delt (HD-EMG, 14 trained men). Elbows to the lower ribs align with the steeper lat fibres. Peak: lengthened (protracted reach). | **Moderate** (HD-EMG); lat thirds reasoning | padovan2025 |
| 33 | `barbell-bent-over-row` (torso 30–45° above horizontal, elbows ~45°) | LatU, LatM, TrapM, Rhom | LatL, TMaj, DeltP, TrapL, TrapU, Brach, BR, ErL (iso), ErT (iso) | Bic, GMaxL (iso), BFlh (iso), SM (iso), FFlex (iso) | Elbows flared to ~45° align with the flatter upper lat fibres and the middle trap. Peak: shortened (moment arm grows as the bar rises). | **Weak** (no specific study verified; reasoning plus the row HD-EMG) | padovan2025 |
| 34 | `one-arm-dumbbell-row` (neutral grip, elbow to hip) | LatM, LatL | LatU, TMaj, TrapM, Rhom, DeltP, Brach, BR | TrapL, Bic, EO (iso), IO (iso), FFlex (iso) | Pulling toward the hip (extension past neutral) aligns with the near-vertical lower lat fibres. Peak: shortened; stretch at the bottom with the scapula dropped. | **Reasoning only** | none |
| 23 | `back-extension-45` (pad below hip crease, neutral spine) | GMaxL, BFlh, SM | ST, GMaxU, AddMag, ErL (iso), ErT (iso) | QL (iso) | Hip hinge. A 10-week MRI trial of the loaded 45° hip extension grew the biceps femoris long head (and semimembranosus) more than the Nordic curl, semitendinosus similarly; 45° hip extension was the only biceps-femoris-dominant exercise in an HD-EMG comparison. Peak: mid (torso horizontal). | **Moderate** (1 MRI trial + HD-EMG) | bourne2017, hegyi2019, jssm2021 |
| 26 | `conventional-deadlift` | GMaxL, AddMag, ErL, ErT | Vasti, BFlh, ST, SM, GMaxU, TrapU (iso), TrapM (iso), Lat(all) (iso), FFlex (iso) | RF, Rhom, RA (iso), EO (iso), IO (iso) | Hip and spinal extension dominate; hamstrings change length little. EMG studies disagree on erectors vs biceps femoris dominance; adductor magnus by mechanics (hip extensor in deep flexion). Peak: lengthened (off the floor). | **Weak** (inconsistent EMG; no regional growth trial) | deadliftreview2020, lee2018 |

### 5.5 Legs and hips

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 16 | `leg-press` (45° sled, mid-platform, knees ≥ 90°) | Vasti | GMaxL, AddMag | RF, GMaxU, AddL, BFlh, ST, SM, Sol (iso) | In a within-person MRI comparison the leg press grew the vasti like knee extension but the rectus femoris barely (+1.1 %, n.s., vs +13.2 % for knee extension), and also grew the gluteus maximus and adductor magnus (that part seen only in a secondary summary). Peak: lengthened (bottom). | **Moderate** (1 MRI trial + squat analogy) | maeoKeLp, kubo2019 |
| 17 | `leg-press-calf-raise` (knees nearly straight, toes straight) | GasM, GasL | Sol | | Knee-straight: lateral gastroc +12.4 % vs +1.7 % seated, medial +9.2 % vs +0.6 %, soleus similar (MRI, 12 weeks). Stretched-half partials on this exact machine grew the medial gastroc +15.2 % vs +7.3 % full ROM. Peak: lengthened (pause in the stretch). | **Moderate** (2 trials, one MRI) | kinoshita2023, kassiano2023calf, nunes2020 |
| 18 | `leg-extension` | RF, Vasti | | | Only common exercise that grows the rectus femoris. **Along (reclined seat, ~40° hip flexion): RF proximal 3, distal 3**; upright still trains RF but less. Peak: lengthened at the bottom (knee flexed), cam-dependent. | **Strong** (4 training trials) | maeoKeLp, zabaletaKorta2021, ejap2026SquatLe, larsen2025Le |
| 19 | `seated-leg-curl` | ST, SM, BFsh | BFlh | Gas | Hip flexed lengthens the biarticular hamstrings: whole hamstrings ~+14 % seated vs ~+9 % prone; biarticular heads grew more, short head did not differ. **Along: ST proximal 3, distal 2** (lower distal ST activity in leg curls). Peak: lengthened. | **Moderate** (1 MRI trial + HD-EMG) | maeo2021, hegyi2019 |
| 20 | `lying-leg-curl` | ST, BFsh | SM, BFlh | Gas | Hip extended: biarticular hamstrings shorter, so less biarticular growth than seated. **Along: ST proximal 3, distal 2.** Peak: mid to shortened. | **Moderate** (same trial as comparator) | maeo2021, hegyi2019 |
| 21 | `hip-abduction-machine` (seated) | GMed, GMaxU | GMin | GMaxL, TFL | Abduction grew gluteus medius+minimus and **proximal (upper) gluteus maximus**; hip extension grew the lower part more (MRI, 10 weeks, cable). Upper GMax EMG > lower in abduction tasks. More hip flexion lowers TFL (preprint). Peak: shortened (legs apart). | **Moderate** (1 MRI trial on a standing cable version + EMG); seated machine is an extrapolation | attarieh2026, selkowitz2016, hipflexabd2025 |
| 22 | `hip-adduction-machine` | AddL | AddMag, Grac | GMaxL | Adductor longus/brevis/pectineus and the adductor part of the magnus. Peak: lengthened (wide start). | **Reasoning only** (no machine trial found) | none |
| 25 | `barbell-back-squat` (to parallel) | Vasti, GMaxL | GMaxU, AddMag, ErL (iso), ErT (iso) | RF, BFlh, ST, SM, AddL, Sol, RA (iso), EO (iso), IO (iso) | Squats grew vasti, glutes and adductors; rectus femoris and hamstrings little or not at all. **Along: VL distal ≥ proximal** (one trial; another found only central VL growth). Deeper than parallel → AddMag and GMaxL more (§6). Peak: lengthened (bottom). | **Strong** (5 training trials agree on vasti/glutes/adductors vs RF/hamstrings) | kubo2019, plotkin2023, kojic2022, ejap2026SquatLe, zabaletaKorta2021 |
| 37 | `bulgarian-split-squat` (front shin vertical, ~85 % on front leg) | Vasti, GMaxL | GMaxU, GMed, AddMag | RF, BFlh, ST, SM, GMin, AddL, Sol, EO (iso), IO (iso) | Front leg like a squat plus frontal-plane control (GMed 55 % MVIC, BF peak 76 % MVIC in the rear-foot-elevated version). Rear leg: RF and iliopsoas are **stretched**, not loaded (relevant to the stretching module). Peak: lengthened. | **Weak** (small EMG study; growth extrapolated from squats) | rfess2019 |
| 38 | `barbell-hip-thrust` | GMaxL, GMaxU | BFlh | ST, SM, Vasti, AddMag, GMed, ErL (iso) | Higher upper and lower GMax and BF EMG than the squat (lower GMax ~87 % vs ~45 %); VL EMG similar. Yet 9 weeks gave similar glute growth to squats, and less quad and adductor growth. Peak: shortened (top). | **Moderate** (EMG + 1 MRI trial) | contreras2015, plotkin2023 |
| 27 | `romanian-deadlift` | SM, BFlh, GMaxL | ST, AddMag, GMaxU, ErL (iso), ErT (iso), FFlex (iso) | TrapU (iso), Lat(all) (iso) | Hip-hinge hamstring work: stiff-leg deadlift grew the semimembranosus more, the Nordic the semitendinosus (3D ultrasound RCT); hip extension favours BFlh and SM over the Nordic. EMG on ST vs BF in RDLs is mixed. Peak: lengthened (bottom stretch). | **Moderate** (2 training trials + mixed EMG) | morin2025, bourne2017, deadliftreview2020, coratella2022rdl |

### 5.6 Core

| # | Exercise | 3 | 2 | 1 | Bias, along, peak | Evidence | Sources |
|---|---|---|---|---|---|---|---|
| 10 | `ab-crunch-machine` | RAu | RAl, EO | IO, Ilio, RF | Ribcage-to-pelvis curl: acute ultrasound showed the most RA thickening in a crunch and suggested recruitment nearest the moving segment. But a 9-week trial (thesis) found no regional RA growth difference between "upper" and "lower" exercises, and old EMG found no quadrant specificity. Peak: machine-dependent. | **Weak** | gomirato2023, lessa2024, ra1993 |
| 43 | `hanging-leg-raise` (straight legs to ≥ parallel, pelvis curled) | Ilio, RAl | RAu, EO, IO, RF, FFlex (iso) | TFL, Lat(all) (iso) | Hip flexors move the legs; RA curls the pelvis. Hanging knee-up (with straps) was among the highest exercises for upper and lower RA, EO and IO. Straight legs raise RF demand (lever). | **Weak** (EMG of a similar exercise) | escamilla2006 |
| 39 | `plank` | RAu, RAl | EO | IO, DeltA (iso), Serr (iso), RF (iso), GMaxL (iso) | Isometric anti-extension; RA up to ~41 % MVIC on the floor. All entries isometric. | **Weak** (EMG) | plank2017 |
| 24 | `side-back-extension` (45° bench, sideways) | EO, IO, QL | ErL | RA | Loaded lateral flexion of the top side. No study of this exercise; side-bridge work shows QL and obliques carry lateral loads. Peak: mid. | **Reasoning only** | kavcic2004 |

**Row grade count:** strong 2, moderate 26, weak 11, reasoning only 5.

---

## 6. Technique variants that change the map

Each is a separate `RegionalWorkMap` entry with its own `variant`; only the differences are listed.

| Exercise | Variant | Change vs §5 | Evidence |
|---|---|---|---|
| `leg-extension` | Seat reclined (~40° hip flexion) | RF `along` proximal 3, distal 3 (both regions grew more than at 90°); VL unchanged | Moderate (larsen2025Le) |
| `barbell-back-squat` | Below parallel (full) | AddMag 3, GMaxL 3 more firmly | Moderate (kubo2019: full > half for glutes and adductors) |
| `barbell-back-squat` | Half squat (~90° knee) | GMaxL 2, AddMag 1 | Moderate (kubo2019) |
| `leg-press-calf-raise` | Toes out / toes in | Toes out: GasM 3, GasL 2. Toes in: GasL 3, GasM 2 | Weak (nunes2020; direction recalled, not re-checked) |
| `back-extension-45` | Spine-dominant (pad at the hips, round and unround) | ErL 3, ErT 3; GMaxL, BFlh, SM drop to 1 | Reasoning only |
| `seated-cable-row` | Wide grip, elbows flared | TrapM 3, TrapU 2, DeltL 1, LatL 2 | Moderate (padovan2025) |
| `pull-up` | Chin-up (supinated) | Bic 3, PecS 2, TrapL 1 | Moderate (youdas2010) |
| `incline-barbell-bench-press` / `incline-dumbbell-press` | 45° bench | DeltA 3; PecC stays 3 | Weak (ridao2020 vs lancs2020s disagree on 30° vs 43°) |
| `parallel-bar-dip` | Upright torso | PecS 2, PecA 2; triceps unchanged | Reasoning only |
| `hip-abduction-machine` | Torso hinged ~30° forward | TFL 0; GMaxU stays 3 | Weak (hipflexabd2025, preprint) |
| `seated-dumbbell-curl` | Backrest ~45° | BicL `along` proximal 3, distal 1–2 (longer at the bottom) | Reasoning only |

---

## 7. Where the map disagrees with today's `primary` / `secondary`

If `primary`/`secondary` are derived from the map (§4.2), these lists change. Weekly volume would
change with them, so the switch should be a deliberate step with a note to the owner.

| Exercise | Today | From the map | Why |
|---|---|---|---|
| `leg-press` | primary quads + **glutes** | glutes secondary (GMaxL 2) | Glute growth from the leg press is real but secondary to the vasti (maeoKeLp); at very deep ROM it could be 3 |
| `barbell-back-squat` | secondary **hamstrings**, abs | hamstrings 1, abs 1 (not counted) | Squats did not grow the hamstrings (kubo2019) |
| `conventional-deadlift` | primary **hamstrings** | hamstrings 2 | Hamstrings change length little; EMG mixed |
| `back-extension-45` | primary **lower-back** | erectors 2 (isometric) | True for the owner's hip-hinge set-up; 3 only in the spine-dominant variant (§6) |
| `hip-abduction-machine` | secondary glutes | **glutes primary** (GMaxU 3) | Abduction grew the upper gluteus maximus (attarieh2026) |
| `decline-barbell-bench-press` | secondary front-delts | front delts 1 | Less anterior delt in decline (coratella2020bp) |
| `cable-lateral-raise-bilateral`, `dumbbell-lateral-raise` | secondary front-delts | front delts 1 | Anterior delt EMG in the lateral raise no higher than in the bench press (campos2020) |
| `barbell-hip-thrust` | secondary quads, adductors | both 1 | Hip thrust grew quads and adductors less than squats (plotkin2023) |
| `bulgarian-split-squat` | secondary hamstrings | hamstrings 1 | By analogy to squats |
| `seated-leg-curl`, `lying-leg-curl` | secondary calves | calves 1 | Minor knee-flexion synergist |
| `pull-up` | secondary abs | abs 1 | Isometric only |
| `seated-cable-row` | secondary lower-back | erectors 1 | Small torso movement |
| `face-pull` | secondary side-delts | side delts 1 | Isometric hold at 90° abduction |
| `ab-crunch-machine` | secondary hip-flexors | hip flexors 1 | Machine-dependent |
| `hanging-leg-raise` | secondary lats | lats 1 | Hang stabilisation |
| `lying-ez-bar-skull-crusher` | secondary forearms | forearms 1 | Grip only |
| `romanian-deadlift` | secondary upper-back | trapezius 1 (isometric) | Holding the bar, no retraction |

Everything not listed derives to the same lists as today.

---

## 8. Where the evidence is thin

1. **Latissimus thirds.** No study separating upper and lower lat work in pulldowns or rows was
   found. Evidence that the lat has functionally separate parts is old isometric EMG (1995) and a
   2014 compartment study; a 12-week MRI trial of pulldown vs row for upper vs lower lat growth is
   registered (NCT07360236, start listed as January 2026) but has not reported. Every lat split in
   §5 is fibre-direction reasoning. *Date-sensitive: re-check in 2027.*
2. **Upper vs lower abs.** Acute ultrasound suggests some segmental bias, but the only training
   study found (a 2024 master's thesis, 36 trained women) found no regional growth difference, and
   older EMG found none either. The `RAu`/`RAl` split in crunch and leg-raise rows should render flat
   by default.
3. **"Lower chest" exercises.** Decline press, dips and the high-to-low crossover have no regional
   hypertrophy data; decline EMG is mixed, and elite lifters showed no pec difference across angles.
   Fibre direction (abdominal fibres run up and out) is the main argument.
4. **Pec deck regions.** The one trial shows both heads grow about equally; the sternal > clavicular
   level is reasoning.
5. **Biceps long vs short head.** No study compared the two heads across curl types. The incline
   (proximal) vs preacher (distal) result is for the elbow flexors measured together, in young
   women, about 1 mm of thickness. The head split is muscle-length reasoning.
6. **Hammer curl and the brachioradialis.** The EMG study found the brachioradialis share changes in
   pronation, not between neutral and supinated grips; no growth trial exists.
7. **Triceps along its length.** One MRI-T2 study found elbow-extension training activated and grew
   the distal triceps less than the middle and proximal parts; the exercise used and the 2013
   follow-up were not confirmed, so no `along` split is set for the triceps.
8. **Deltoid parts beyond EMG.** No trial compares anterior, lateral and posterior growth across
   pressing and raising. Rear-delt rows (face pull, reverse fly) rest on EMG of similar movements.
9. **Trapezius and rhomboids in lifting.** EMG comes from rehabilitation exercises (shrugs, prone
   raises); no hypertrophy data for rows or face pulls.
10. **Gluteus medius/minimus on a seated machine.** The MRI trial used standing cable abduction;
    the seated machine changes hip flexion, which changes which fibres abduct. The regional result
    (upper vs lower GMax) was seen only in a secondary summary.
11. **Adductors.** Only squat-based growth data (adductors as a whole, probably dominated by the
    magnus). Nothing on the adduction machine.
12. **Erectors, QL, obliques.** No hypertrophy data for any of the 44 exercises; EMG only, and for
    the side bend not even that.
13. **Hamstrings in the deadlift family.** EMG disagrees on semitendinosus vs biceps femoris; growth
    trials exist only for the stiff-leg deadlift and the 45° hip extension.
14. **Populations.** Almost every regional trial used untrained or recreationally trained young
    adults (several only women or only men), for 8–12 weeks. Direction probably transfers to a
    trained lifter; size of effect may not.
15. **All level-1 entries** are reasoning or single EMG values.

---

## 9. Checked against the earlier research (verify, don't copy)

The starting point was the owner's program-review dossier `muscle-map.md` (2026-12-07), a volume
audit rather than a regional map, plus its siblings `exercises-a.md` and `exercises-b.md`. Results:

| Earlier claim | Finding this session | Effect here |
|---|---|---|
| Pec deck credits the clavicular head at 0.5 | Supported: a 2025 pec-deck trial grew clavicular ~17–18 % and sternocostal ~21 % [V] | PecC 2 in the pec deck |
| Leg press credits glute max and adductors at 0.5, hamstrings 0 (by analogy to squats) | Now supported directly: knee extension vs leg press MRI trial (MSSE, ahead of print) — RF +13.2 % vs +1.1 %; glute max and adductor magnus grew with the leg press [V for RF; V2 for glute/adductor] | Leg press row |
| Decline press: no consistent lower-pec advantage over flat | Consistent. Note the 2020 five-angle study tested 0–60° only, so it says nothing about decline [V] | Decline row graded weak |
| Chaves 2020: incline group largest upper-pec gain, 47 untrained men, 8 weeks | Confirmed at abstract level [V] | Incline rows |
| Maeo 2023 triceps figures | Confirmed: whole 19.9 vs 13.9 %, long head 28.5 vs 19.6 %, lateral+medial 14.6 vs 10.5 % [V]. The neutral-arm long head grew more than the other heads, which the earlier "pushdown = lateral/medial heads" framing did not show | Pushdown row note |
| Kassiano 2025 incline vs preacher | Confirmed; limitation added: biceps and brachialis were measured together [V] | Head split kept as reasoning |
| Hammer curl targets brachioradialis (no citation) | Weakened: Kleiber 2015 found the brachioradialis share changes only in pronation [V] | Hammer row graded weak |
| 45° back extension (Bourne 2017) gives "more even growth" | Refined: hip extension grew BFlh (and SM) more than the Nordic; Nordic favoured ST and BFsh; ST similar [V; SM from accepted-manuscript highlights] | Back-extension row |
| Stiff-leg deadlift vs Nordic (2025 JSCR, "URL not retained") | Confirmed: Morin et al., 3D ultrasound, whole hamstrings 7.0 vs 11.4 %, SDL → SM, Nordic → ST [V] | RDL row |
| Glute regional trial (2026 JSCR) | Confirmed as Attarieh et al., 10 weeks, MRI at proximal/middle/distal; strength numbers seen; the regional growth result still only via a secondary summary [V design, V2 result] | Hip-abduction row graded moderate with caveat |
| Larsen 2025 lateral raise Bayes factors | Confirmed: BF = 0.27 distal, 0.22 proximal, support for no difference [V] | Lateral raise rows |
| Nunes 2020 calf foot angle direction | Design confirmed; direction (toes out → medial) not re-checked [V design, R direction] | §6 variant graded weak |
| Incline angle "30° best" | Conflicting: a 20-man study found clavicular activation highest at 43° [V, venue not confirmed] | §6 variant |

---

## 10. Sources

Key → citation → URL → verification. **[V]** = confirmed via search-engine abstract or index record on
2026-12-09 (full text not opened: PubMed and PMC were unreachable from the sandbox). **[V2]** = only a
secondary summary seen. **[R]** = from the earlier dossiers or recalled; not re-checked.

**Chest**
- `ridao2020`: Rodríguez-Ridao D, et al. Effect of five bench inclinations on the EMG activity of the pectoralis major, anterior deltoid and triceps brachii during the bench press. *IJERPH* 2020;17(19):7339. https://www.mdpi.com/1660-4601/17/19/7339 [V]
- `cabral2022`: Non-uniform excitation of the pectoralis major muscle during flat and inclined bench press exercises (HD-EMG, 8 volunteers). *Scand J Med Sci Sports* 2022. https://pubmed.ncbi.nlm.nih.gov/34644424/ [V; first author Cabral per R]
- `jek2022`: Flat vs 45° incline bench press, surface EMG plus panoramic ultrasound before and after, 13 men. *J Electromyogr Kinesiol* 2022;67:102722. https://pubmed.ncbi.nlm.nih.gov/36334406/ [V; authors not confirmed; acute, not growth]
- `chaves2020`: Chaves SFN, et al. Effects of horizontal and incline bench press on neuromuscular adaptations in untrained young men. *Int J Exerc Sci* 2020;13(6):859. https://pmc.ncbi.nlm.nih.gov/articles/PMC7449336 [V]
- `lancs2020s`: Barbell incline press at 20°, 32° and 43°, 20 men; clavicular activation higher above 32°. https://knowledge.lancashire.ac.uk/id/eprint/57283/ [V; venue and year not confirmed]
- `saeterbakken2017`: Saeterbakken AH, et al. Bench press variations in competitive athletes. *J Hum Kinet* 2017. https://pmc.ncbi.nlm.nih.gov/articles/PMC5504579 [R]
- `glass1997`: Glass SC, Armstrong T. EMG activity of the pectoralis muscle during incline and decline bench presses. *J Strength Cond Res* 1997;11(3):163–167. [R, secondary only]
- `coratella2020bp`: Coratella G, et al. Bench press variations, EMG in competitive bodybuilders. *Eur J Sport Sci* 2020. https://air.unimi.it/retrieve/dfa8b99f-2b6e-748b-e053-3a05fe0a3a96/EJSS_Bench%20Press%20EMG_Coratella%202019_.pdf [V existence; decline anterior-delt finding R]
- `lauver2016`: Lauver JD, Cayot TE, Scheuermann BW. Influence of bench angle on upper extremity muscular activation during bench press exercise. *Eur J Sport Sci* 2016;16(3):309–316. https://pubmed.ncbi.nlm.nih.gov/25799093/ [V title]
- `pecdeck2025`: Pectoralis clavicular and sternocostal thicknesses increase similarly in response to one and three sets of pec deck training in untrained young men (12 weeks, ultrasound). 2025. https://pubmed.ncbi.nlm.nih.gov/40266636/ [V]
- `calatayud2015`: Calatayud J, et al. Bench press and push-up at comparable levels of muscle activity results in similar strength gains. *J Strength Cond Res* 2015. https://pubmed.ncbi.nlm.nih.gov/24983847/ [V]
- `kikuchi2017`: Kikuchi N, Nakazato K. Low-load bench press and push-up induce similar muscle hypertrophy and strength gain. *J Exerc Sci Fit* 2017. https://pubmed.ncbi.nlm.nih.gov/29541130/ [V; journal R]
- `mckenzie2022`: McKenzie A, et al. Bench, bar, and ring dips: do kinematics and muscle activity differ? 2022. https://www.ncbi.nlm.nih.gov/pmc/articles/PMC9603242/ [V]

**Shoulders and upper back**
- `campos2020`: Campos et al. Different shoulder exercises affect the activation of deltoid portions in resistance-trained individuals. *J Hum Kinet* 2020;75:5–14. https://pmc.ncbi.nlm.nih.gov/articles/PMC7706677 [V]
- `coratella2020lr`: Coratella G, et al. An electromyographic analysis of lateral raise variations and frontal raise in competitive bodybuilders. *IJERPH* 2020;17(17):6015. https://www.mdpi.com/1660-4601/17/17/6015 [V]
- `larsen2025lr`: Larsen S, et al. Dumbbell versus cable lateral raises for lateral deltoid hypertrophy: an experimental study. *Front Physiol* 2025;16:1611468. https://www.frontiersin.org/journals/physiology/articles/10.3389/fphys.2025.1611468/full [V]
- `saeterbakkenFimland2013`: Saeterbakken AH, Fimland MS. Effects of body position and loading modality on muscle activity and strength in shoulder presses. *J Strength Cond Res* 2013. https://pubmed.ncbi.nlm.nih.gov/23096062/ [V]
- `reinold2004`: Reinold MM, et al. EMG of the rotator cuff and deltoid during common shoulder external-rotation exercises. *J Orthop Sports Phys Ther* 2004 (prone horizontal abduction at 100° with full external rotation: posterior delt 88 % MVIC). https://pubmed.ncbi.nlm.nih.gov/15296366/ [V finding; authors R]
- `pullapart2022`: Band pull-apart exercise: effects of movement direction and hand position on shoulder muscle activity. *Int J Sports Phys Ther* 2022. https://pubmed.ncbi.nlm.nih.gov/35391860/ [V]
- `franke2015`: Franke RA, et al. Posterior deltoid EMG in reverse pec deck vs rows and pulldowns. *J Sports Med Phys Fitness* 2015. https://pubmed.ncbi.nlm.nih.gov/24947920/ [R]
- `schoenfeld2013rf`: Schoenfeld BJ, et al. Effect of hand position on EMG activity of the posterior shoulder musculature during a horizontal abduction exercise. *J Strength Cond Res* 2013. https://scholars.nova.edu/en/publications/effect-of-hand-position-on-emg-activity-of-the-posterior-shoulder/ [R]
- `ekstrom2003`: Ekstrom RA, Donatelli RA, Soderberg GL. Surface EMG analysis of exercises for the trapezius and serratus anterior. *J Orthop Sports Phys Ther* 2003. https://pubmed.ncbi.nlm.nih.gov/12774999/ [V] (background for the trapezius parts)

**Back**
- `youdas2010`: Youdas JW, et al. Surface EMG activation patterns during pull-up, chin-up or Perfect-Pullup rotational exercise. *J Strength Cond Res* 2010. https://pubmed.ncbi.nlm.nih.gov/21068680/ [V]
- `doma2013`: Doma K, et al. Kinematic and electromyographic comparisons between chin-ups and lat-pull down exercises. *Sports Biomech* 2013. https://pubmed.ncbi.nlm.nih.gov/24245055/ [V title]
- `buonsenso2025`: Buonsenso A, et al. EMG of back muscles during lat pulldown: grip and forearm orientation (seven variants). *J Funct Morphol Kinesiol* 2025;10(3):345. https://www.mdpi.com/2411-5142/10/3/345 [V, partial: title-to-DOI link inferred by the search]
- `latcompart2014`: EMG assessment of isometric and dynamic activation characteristics of the latissimus dorsi. 2014. https://pubmed.ncbi.nlm.nih.gov/24735642/ [V]
- `latfunct1995`: Functional differentiation within latissimus dorsi. https://pubmed.ncbi.nlm.nih.gov/7498076/ [V title and gist]
- `nct07360236`: Determining the effect of shoulder flexion angle on latissimus dorsi (and forearm flexor) hypertrophy: lat pulldown vs lat row, one arm each, 12 weeks, MRI at 25/50/75 % of muscle length. https://clinicaltrials.gov/study/NCT07360236 (seen via https://www.syfrah.com/trial/NCT07360236) [V registry mirror; no results]
- `padovan2025`: Padovan et al. High-density surface EMG of prime movers in the narrow vs wide grip seated row. *J Hum Kinet* 2025. https://johk.pl/?p=9499 [V]
- `bourne2017`: Bourne MN, et al. Impact of the Nordic hamstring and hip extension exercises on hamstring architecture and morphology. *Br J Sports Med* 2017;51(5):469–477. https://pubmed.ncbi.nlm.nih.gov/27660368/ [V]
- `jssm2021`: 45° Roman-chair back extension vs Romanian deadlift vs back-extension machine, EMG, 15 trained women, *J Sports Sci Med* 2021. [R; authors not identified]
- `deadliftreview2020`: Electromyographic activity in deadlift exercise and its variants: a systematic review. *PLoS One* 2020. https://pubmed.ncbi.nlm.nih.gov/32107499/ [V]
- `lee2018`: Lee S, et al. An electromyographic and kinetic comparison of conventional and Romanian deadlifts. *J Exerc Sci Fit* 2018. https://pubmed.ncbi.nlm.nih.gov/30662500/ [V]
- `coratella2022rdl`: Coratella G, et al. An EMG analysis of Romanian, step-Romanian and stiff-leg deadlift. 2022. https://www.ncbi.nlm.nih.gov/pmc/articles/PMC8835508/ [V]

**Arms**
- `maeo2023`: Maeo S, et al. Triceps brachii hypertrophy is substantially greater after elbow extension training performed in the overhead versus neutral arm position. *Eur J Sport Sci* 2023;23(7):1240–1250. https://pubmed.ncbi.nlm.nih.gov/35819335/ [V]
- `stasinaki2018`: Stasinaki AN, et al. Triceps pushdown vs overhead extension in novice women. *J Funct Morphol Kinesiol* 2018;3(2):28. https://www.mdpi.com/2411-5142/3/2/28 [R]
- `wakahara2012`: Wakahara T, et al. Association between regional differences in muscle activation in one session of resistance exercise and in muscle hypertrophy after resistance training. *Eur J Appl Physiol* 2012. https://link.springer.com/doi/10.1007/s00421-011-2121-y [V gist]
- `kassiano2025`: Kassiano W, et al. Distinct muscle growth and strength adaptations after preacher and incline biceps curls. *Int J Sports Med* 2025;46(5):334–343. https://pubmed.ncbi.nlm.nih.gov/39809454/ [V]
- `pedrosa2023`: Pedrosa GF, et al. Training in the initial range of motion promotes greater muscle adaptations than at final in the arm curl. *Sports* 2023;11(2):39. https://pubmed.ncbi.nlm.nih.gov/36828324/ [V]
- `zabaletaKorta2023`: Zabaleta-Korta A, et al. Regional hypertrophy: the effect of exercises at long and short muscle lengths in recreationally trained women. *J Hum Kinet* 2023;87:259–270. https://pubmed.ncbi.nlm.nih.gov/37559762/ [V existence; results not seen, so not used for levels]
- `oliveira2009`: Oliveira LF, et al. Effect of the shoulder position on the biceps brachii EMG in different dumbbell curls. *J Sports Sci Med* 2009;8:24–29. https://jssm.org/jssm-08-24.xml-abst [V]
- `bicepsheads1993`: Further evidence of functional differentiation within biceps brachii. 1993. https://pubmed.ncbi.nlm.nih.gov/8404567/ [V gist: longer biceps → more long-head activation, in a supination task]
- `kleiber2015`: Kleiber T, Kunz L, Disselhorst-Klug C. Muscular coordination of biceps brachii and brachioradialis in elbow flexion with respect to hand position. *Front Physiol* 2015;6:215. https://www.frontiersin.org/articles/10.3389/fphys.2015.00215/full [V]
- `coratella2023bc`: Coratella G, Tornatore G, Longo S, et al. Biceps brachii and brachioradialis excitation in biceps curl exercise: different handgrips, different synergy. *Sports* 2023;11(3):64. doi:10.3390/sports11030064. (Listed as "Marcolin 2023" until 3.2: the authors were wrong.)
- `gentil2015`, `mannarino2021`: elbow-flexor growth from pulling vs curling (context for the level-2 elbow flexors in pulls). [R; see the earlier muscle-map.md refs 19 and 24]

**Legs and hips**
- `maeoKeLp`: Maeo S, et al. Hypertrophic effects of single- versus multi-joint exercise: a direct comparison between knee extension and leg press. *Med Sci Sports Exerc*, ahead of print (doi 10.1249/MSS.0000000000003957). https://www.fisiologiadelejercicio.com/wp-content/uploads/2026/02/hypertrophic_effects_of_single__versus_multi_joint.1002-1.pdf [V title and RF numbers from the PDF excerpt; glute max and adductor magnus result V2 via https://biolayne.com/reps/issue-51/leg-press-or-knee-extension-for-quad-growth/]
- `larsen2025Le`: Larsen S, et al. The effects of hip flexion angle on quadriceps femoris muscle hypertrophy in the leg extension exercise. *J Sports Sci* 2025;43(2). https://pubmed.ncbi.nlm.nih.gov/39699974/ [V]
- `zabaletaKorta2021`: Zabaleta-Korta A, et al. Regional hypertrophy: the effect of exercise type (Smith-machine squat vs leg extension) on rectus femoris and vastus lateralis. 2021. https://www.pubmed.ncbi.nlm.nih.gov/34743671/ [V; participant sex reported inconsistently]
- `ejap2026SquatLe`: Squat vs leg extension, 10 weeks, matched intensity, reps and ROM; leg extension → rectus femoris, squat → vastus lateralis, especially distal. *Eur J Appl Physiol* 2026. https://iris.univr.it/handle/11562/1201691 [V highlights; authors not confirmed]
- `kojic2022`: Kojić F, et al. Does back squat exercise lead to regional hypertrophy among quadriceps femoris muscles? *IJERPH* 2022;19(23):16226. https://mdpi.com/1660-4601/19/23/16226 [V]
- `kubo2019`: Kubo K, Ikebukuro T, Yata H. Effects of squat training with different depths on lower limb muscle volumes. *Eur J Appl Physiol* 2019;119:1933–1942. https://link.springer.com/doi/10.1007/s00421-019-04181-y [V; percentages from commentary, e.g. https://www.strongerbyscience.com/squats-adductors/]
- `plotkin2023`: Plotkin DL, et al. Hip thrust and back squat training elicit similar gluteus muscle hypertrophy and transfer similarly to the deadlift. *Front Physiol* 2023. https://www.frontiersin.org/journals/physiology/articles/10.3389/fphys.2023.1279170/full [V]
- `contreras2015`: Contreras B, et al. A comparison of gluteus maximus, biceps femoris, and vastus lateralis EMG activity in the back squat and barbell hip thrust exercises. *J Appl Biomech* 2015;31(6):452–458. https://pubmed.ncbi.nlm.nih.gov/26214739/ [V finding; exact title R]
- `attarieh2026`: Attarieh, Nunes, et al. Regional hypertrophy of the gluteal muscles is task-specific. *J Strength Cond Res* 2026 (PMID 42842490 per search). https://ro.ecu.edu.au/ecuworks2022-2026/9653 [V design; regional result V2 via https://brookbushinstitute.com/articles/gluteus-maximus-exercises-upper-glutes-vs-lower-glutes-systematic-review]
- `selkowitz2016`: Selkowitz DM, et al. Superior vs inferior gluteus maximus activation across 11 exercises (fine-wire EMG, 20 people). *J Orthop Sports Phys Ther* 2016. https://brookbushinstitute.com/articles/comparison-electromyographic-activity-superior-inferior-portions-gluteus-maximus-muscle-common-therapeutic-exercises [V via summary]
- `hipflexabd2025`: Not all hip abductions are equal: the 45° paradox between gluteus medius and tensor fasciae latae (seated abduction at 45/90/135° hip flexion; preprint). https://www.researchsquare.com/article/rs-8523653/latest [V; not peer reviewed]
- `rfess2019`: Muscle activation in unilateral barbell exercises (rear-foot-elevated split squat vs split squat vs single-leg squat). *J Strength Cond Res*. https://pubmed.ncbi.nlm.nih.gov/29870422/ [V]
- `maeo2021`: Maeo S, et al. Greater hamstrings muscle hypertrophy but similar damage protection after training at long versus short muscle lengths. *Med Sci Sports Exerc* 2021;53(4):825–837. https://pubmed.ncbi.nlm.nih.gov/33009197/ [V]
- `hegyi2018`: Hegyi A, et al. Region-dependent hamstrings activity in Nordic hamstring and stiff-leg deadlift (HD-EMG). https://eprints.glos.ac.uk/8881/ [V]
- `hegyi2019`: Hegyi A, et al. High-density EMG activity in various hamstring exercises (nine exercises incl. 45° hip extension, prone leg curl). https://eprints.glos.ac.uk/8862/ [V]
- `morin2025`: Morin et al. Minimal role of hamstring hypertrophy in strength transfer between Nordic hamstring and stiff-leg deadlift: a blinded randomized controlled trial. *J Strength Cond Res* 2025. https://www.epistemonikos.org/en/documents/fd467948825733462f2f9a4d03dc46a97db1f729 [V abstract; this URL is the search's best record link]
- `kinoshita2023`: Kinoshita M, et al. Triceps surae muscle hypertrophy is greater after standing versus seated calf-raise training. *Front Physiol* 2023. https://www.frontiersin.org/articles/10.3389/fphys.2023.1272106/full [V]
- `kassiano2023calf`: Kassiano W, et al. Greater gastrocnemius muscle hypertrophy after partial range of motion training performed at long muscle lengths. *J Strength Cond Res* 2023. https://pubmed.ncbi.nlm.nih.gov/37015016/ [V title; numbers R]
- `nunes2020`: Nunes JP, et al. Different foot positioning during calf training to induce portion-specific gastrocnemius muscle hypertrophy. *J Strength Cond Res* 2020;34(8):2347–2351. https://www.pubmed.gov/32735428/ [V design; direction R]

**Core**
- `escamilla2006`: Escamilla RF, et al. Electromyographic analysis of traditional and nontraditional abdominal exercises. *Phys Ther* 2006;86(5):656–671. https://pubmed.ncbi.nlm.nih.gov/16649890/ [V]
- `gomirato2023`: Gomirato & Grenier. Diagnostic ultrasound shows preferential activation of rectus abdominis segments with exercises targeting upper versus lower segments. *Int J Exerc Sci* 2023;16(1). https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10824285/ [V]
- `lessa2024`: Lessa. Regional rectus abdominis hypertrophy after 9 weeks of "supra" vs "infra-30°" exercises in 36 trained women (master's dissertation, UFMG). https://repositorio.ufmg.br//bitstreams/ab000156-31a6-433f-8329-250395b2300a/download [V; not peer reviewed]
- `ra1993`: Electromyographic analysis of four popular abdominal exercises (*J Athl Train*). https://pubmed.ncbi.nlm.nih.gov/16558218/ [V gist: no quadrant specificity]
- `plank2017`: Comparison of four plank variations, 10 muscles, %MVIC. https://pubmed.ncbi.nlm.nih.gov/28922049/ [V; floor-plank RA ~41 % MVIC from a related ultrasound paper, V2]
- `kavcic2004`: Kavcic N, Grenier S, McGill SM. Quantifying tissue loads and spine stability while performing commonly prescribed low back stabilization exercises. *Spine* 2004. [R]

**Method**
- `pelland2026`: Pelland JC, et al. The resistance training dose response: meta-regressions exploring the effects of weekly volume and frequency on muscle hypertrophy and strength gains. *Sports Med* 2026;56(2):481–505. https://link.springer.com/article/10.1007/s40279-025-02344-w [R; verified in the earlier dossier]
- `vigotsky2018`: Vigotsky AD, et al. Interpreting signal amplitudes in surface electromyography studies in sport and rehabilitation sciences. *Front Physiol* 2018;8:985. https://www.frontiersin.org/articles/10.3389/fphys.2017.00985/full [R]
