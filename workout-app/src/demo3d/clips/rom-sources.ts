/**
 * Sources for the clip range-of-motion expectations (V3-SPEC §8.8). Every
 * `RomExpect` in a clip file cites one or more ids from this table.
 *
 * `checked` says how far the cited fact was checked, as elsewhere in the repo:
 *   - `repo`     – read in this repository (the exercise's own setup text, or the spec);
 *   - `reported` – the paper and the number were found in a search result (abstract,
 *                  index page or a secondary summary), not read in the full text;
 *   - `recalled` – textbook or paper values from memory; not re-read for this audit.
 * Nothing here is marked as verified against a primary source: the full texts
 * (PMC) were not reachable from the build environment.
 */

export type RomSourceKind = 'setup-text' | 'decision' | 'norms' | 'kinematics' | 'training-study' | 'anatomy'

export interface RomSource {
  cite: string
  /** Where to read it. For `cues` the path is per clip: docs/research/cues/<clip id>.json. */
  url: string
  kind: RomSourceKind
  checked: 'repo' | 'reported' | 'recalled'
  /** What the clips use it for, with the numbers taken from it. */
  supports: string
  /** Cited only for a motion the rig cannot show (a known gap), not by a clip expectation. */
  gapOnly?: boolean
  /** Cited by a waiver's reason (`waive`, by its id in brackets), not by an expectation's range. */
  waiverOnly?: boolean
}

export const ROM_SOURCES = {
  cues: {
    cite: "The exercise's own setup text and cues (docs/research/cues/<clip id>.json)",
    url: 'workout-app/docs/research/cues/',
    kind: 'setup-text',
    checked: 'repo',
    supports:
      'Angles written in each exercise\'s setup card and cues: lean, elbow flare, fixed elbow or knee bends, end positions ("arms straight", "forearms vertical", "knees about 90°"). Each cue file cites its own coaching and research sources.',
  },
  decision29: {
    cite: 'Owner decision 29 defaults (V3-SPEC §1 "Leg-extension seat (decision 29)"; the §8.8 audit brief)',
    url: 'workout-app/docs/V3-SPEC.md',
    kind: 'decision',
    checked: 'repo',
    supports:
      'The 45° back extension is a hip hinge (spine neutral); the leg-extension seat is upright (a 10–30° recline counts as upright); calf raises use straight knees; the squat goes to parallel.',
  },
  aaos1965: {
    cite: 'American Academy of Orthopaedic Surgeons. Joint Motion: Method of Measuring and Recording. 1965',
    url: 'https://archive.org/search?query=joint+motion+method+of+measuring+and+recording',
    kind: 'norms',
    checked: 'recalled',
    supports:
      'Average adult limits: hip flexion 120°, extension 30°, abduction 45°; knee flexion 135°; ankle dorsiflexion 20°, plantar flexion 50°; shoulder flexion 180°, extension 60°, abduction 180°; elbow flexion 150°.',
  },
  roach1991: {
    cite: 'Roach KE, Miles TP. Normal hip and knee active range of motion: the relationship to age. Phys Ther 1991;71(9):656-665',
    url: 'https://doi.org/10.1093/ptj/71.9.656',
    kind: 'norms',
    checked: 'recalled',
    supports:
      'Population means (NHANES I, 25–74 y): hip flexion about 121°, hip extension about 19°, knee flexion about 132° [recalled]. Reported in the abstract [reported]: textbook values differ from these by up to 18°.',
  },
  scJoint: {
    cite: 'Sternoclavicular joint range of motion (Kenhub; GPnotebook; Physio-pedia summaries)',
    url: 'https://www.kenhub.com/en/library/anatomy/sternoclavicular-joint',
    kind: 'anatomy',
    checked: 'reported',
    supports: 'Clavicular protraction–retraction about 35° in all at the sternoclavicular joint (about ±15–20° each way), elevation about 40–45°.',
  },
  mcclure2001: {
    cite: 'McClure PW et al. Direct 3-dimensional measurement of scapular kinematics during dynamic movements in vivo. J Shoulder Elbow Surg 2001;10(3):269-277',
    url: 'https://pages.uoregon.edu/biomech/obl/articles/2001_mcclure_jses2001.pdf',
    kind: 'kinematics',
    checked: 'recalled',
    supports:
      'Scapulothoracic upward rotation of about 50° and clavicular retraction with arm elevation; used to state the gap: the rig has no scapular upward rotation, so it is not checked.',
    gapOnly: true,
  },
  winter2009: {
    cite: 'Winter DA. Biomechanics and Motor Control of Human Movement, 4th ed. Wiley 2009, ch. 4 (segment lengths as fractions of body height H, after Drillis and Contini 1966)',
    url: 'https://doi.org/10.1002/9780470549148',
    kind: 'anatomy',
    checked: 'recalled',
    supports:
      'Upper arm 0.186 H and forearm 0.146 H (33 and 26 cm at 1.78 m; the rig has 33 and 26 cm), acromion 0.818 H and hip 0.530 H. With the bar on the upper belly and the torso 45–60° from vertical, the point a forearm length straight above the bar lies only about 15–20 cm from the shoulder joint, so no upper arm of 33 cm can put the elbow there: at the touch point the forearm tilts. It is vertical only with the torso near horizontal.',
    waiverOnly: true,
  },
  glassbrook2017: {
    cite: 'Glassbrook DJ et al. A review of the biomechanical differences between the high-bar and low-bar back-squat. J Strength Cond Res 2017;31(9):2618-2634',
    url: 'https://pubmed.ncbi.nlm.nih.gov/28570490/',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'High-bar squats keep a more upright trunk and reach more knee flexion than low-bar squats at the same depth [reported]. Typical high-bar trunk lean at parallel 35–45° from vertical [recalled].',
  },
  squatDepth: {
    cite: 'Squat depth definitions: the study indexed as PMC4064719 (parallel = the inguinal crease just below the top of the patella) and the StrengthLog squat guide',
    url: 'https://pmc.ncbi.nlm.nih.gov/articles/PMC4064719/',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'Parallel = the hip crease at or just below the top of the knee, thigh about horizontal; reported knee flexion at parallel 90–120° depending on the definition, StrengthLog places a thigh-parallel squat at about 120°.',
  },
  escamilla2001: {
    cite: 'Escamilla RF. Knee biomechanics of the dynamic squat exercise. Med Sci Sports Exerc 2001;33(1):127-141',
    url: 'https://pubmed.ncbi.nlm.nih.gov/11528346/',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'Parallel squats reach about 100–125° of knee flexion depending on stance and depth definition [recalled]; leg-press work is reported about 11° deeper in knee flexion than squats [reported, secondary citation].',
  },
  escamilla2000: {
    cite: 'Escamilla RF et al. A three-dimensional biomechanical analysis of sumo and conventional style deadlifts. Med Sci Sports Exerc 2000;32(7):1265-1275',
    url: 'https://pubmed.ncbi.nlm.nih.gov/10912892/',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'Sumo lifters had a 5–10° more vertical trunk and thigh than conventional lifters at lift-off [reported]. Conventional lift-off positions: trunk about 45–60° from vertical, thigh about 60–75° from vertical, knee flexion about 60–80° [recalled].',
  },
  mckenzie2022: {
    cite: 'McKenzie A et al. Bench, bar, and ring dips: do kinematics and muscle activity differ? Int J Environ Res Public Health 2022',
    url: 'https://pmc.ncbi.nlm.nih.gov/articles/PMC9603242/',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'Peak shoulder extension in 13 trained men: bar dip 78 ± 10° (thesis), ring dip 62 ± 14°, bench dip 88 ± 9° (101% of their maximal extension test); elbow flexion greater in the bar dip than the bench dip.',
  },
  maeo2021: {
    cite: 'Maeo S et al. Greater hamstrings muscle hypertrophy but similar damage protection after training at long versus short muscle lengths. Med Sci Sports Exerc 2021;53(4):825-837',
    url: 'https://pubmed.ncbi.nlm.nih.gov/33009197/',
    kind: 'training-study',
    checked: 'reported',
    supports: 'Seated leg curl with the hip fixed at about 90° of flexion versus prone (hip about 0°) [reported].',
  },
  maeo2023: {
    cite: 'Maeo S et al. Triceps brachii hypertrophy is substantially greater after elbow extension training performed in the overhead versus neutral arm position. Eur J Sport Sci 2023',
    url: 'https://pubmed.ncbi.nlm.nih.gov/35819335/',
    kind: 'training-study',
    checked: 'reported',
    supports: 'Cable elbow extensions through 90–0° of elbow flexion, one arm overhead (shoulder about 180°) and one at the side (about 0°) [reported].',
  },
  larsen2025: {
    cite: 'Larsen S et al. Effects of hip flexion angle (90° vs 40°) on quadriceps femoris hypertrophy in the leg extension exercise. 2025 (PMID 39699974)',
    url: 'https://pubmed.ncbi.nlm.nih.gov/39699974/',
    kind: 'training-study',
    checked: 'reported',
    supports: 'Leg extension seated upright (hip flexion 90°) versus reclined (40°) with similar knee range of motion [reported].',
  },
  kassiano2023: {
    cite: 'Kassiano W et al. Greater gastrocnemius muscle hypertrophy after partial range of motion training performed at long muscle lengths. J Strength Cond Res 2023',
    url: 'https://pubmed.ncbi.nlm.nih.gov/37015016/',
    kind: 'training-study',
    checked: 'reported',
    supports: 'Calf raises on a leg-press machine, full range from −25° (dorsiflexion) to +25° (plantar flexion), 0° = foot at 90° to the tibia [reported].',
  },
  benchGrip: {
    cite: 'Bench-press grip-width and shoulder-abduction studies (e.g. Green CM, Comfort P. Strength Cond J 2007; Frontiers in Physiology 2024 grip-width model at 45°, 70° and 90° of abduction)',
    url: 'https://pubmed.ncbi.nlm.nih.gov/?term=bench+press+grip+width+shoulder+abduction',
    kind: 'kinematics',
    checked: 'reported',
    supports:
      'Grips wider than 1.5× shoulder width put the shoulder above 45° of abduction, 2× biacromial width near 90° (an at-risk position); a medium grip leaves the elbows near 90° at the chest [reported, secondary summaries].',
  },
} as const satisfies Record<string, RomSource>

export type RomSourceId = keyof typeof ROM_SOURCES
